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
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Reports;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Stage 4 of the Darling control plane — the SERVICE's self-alerts: the "is my collection actually
/// working" conditions that matter most for an unattended 24/7 headless service where nobody is
/// watching a dashboard. The FOUNDING conditions are listed below — the first three reframe a Dashboard
/// health check onto Darling's own signals; Store Disk Pressure was net-new and guards the service's OWN
/// store — and every condition added since is sectioned in the body under its own issue number. The list is
/// not a census and deliberately carries no count, because a numeral here goes stale silently every time a
/// condition is added and nothing checks it. All of them route through the SAME
/// <see cref="IAlertDeliverer"/> the shared alert engine uses (so they inherit its email/webhook delivery,
/// per-fingerprint delivery cooldown, and restart replay) and the SAME <c>config_alert_log</c> history
/// store:
/// <list type="number">
/// <item><b>Collection Stopped / collector failure</b> — the server's <c>collection_log</c> shows no
///   SUCCESS within a staleness window OR the last N runs all failed (reframes the Dashboard's
///   "Collection Stopped", <c>MainWindow.AlertEngine.cs</c> + <c>NocHealth.GetCollectionStoppedAsync</c>,
///   onto Darling's collection_log instead of msdb Agent-job state).</item>
/// <item><b>Server Unreachable / Restored</b> — fired on the connect edge in
///   <see cref="DarlingWorker"/>'s loop (online→offline and back), the headless twin of the
///   Dashboard's <c>NotifyOnConnectionLost</c>/<c>Restored</c> (<c>MainWindow.xaml.cs</c>). Uses the
///   Dashboard's exact metric names ("Server Unreachable" / "Server Restored") so the alert history
///   vocabulary and the shared <c>AlertSeverity</c> map (Critical / green RESOLVED) match cross-app.</item>
/// <item><b>Capture Down</b> — a missing/denied blocking-deadlock XE session, surfaced from the
///   <c>SESSION_MISSING</c> collection_log status the tolerant XE readers now write (reframes the
///   Dashboard's #1086 "Capture Down", <c>NocHealth.GetMissingCaptureSessionsAsync</c>).</item>
/// <item><b>Store Disk Pressure</b> — the volume hosting the Darling store is nearly full. Unlike the
///   other three (per monitored server), this is a FLEET-level condition polled once per sweep from the
///   store itself (its last recorded size, for context) and the store volume's free space: when a headless
///   service's disk fills, collection and every write stop for the WHOLE fleet, and nobody is watching. The
///   flagship-appropriate maintenance backstop the daily time-based purge otherwise lacks — deliberately
///   NOT Lite's 512MB archive-then-reset (Postgres has no single-file INSERT cliff, and a blanket reset
///   would nuke every tenant of the shared store).</item>
/// <item><b>Availability Group health</b> (#991) — four conditions over the AG collectors' latest snapshot:
///   a replica changed role ("AG Failover"), a replica lost or regained its connection to the primary
///   ("AG Replica Disconnected"/"AG Replica Reconnected"), a secondary fell behind by lag seconds or redo
///   queue ("AG Sync Fell Behind"), and data movement for a database was suspended ("AG Database Suspended").
///   VANTAGE MATTERS: <c>sys.dm_hadr_*</c> on a SECONDARY carries only that replica's own rows, so a
///   monitored secondary yields a one-row self-view of its AG rather than the whole topology (measured on a
///   clusterless AG). Nothing here assumes it can see every replica from any node — the rules simply judge
///   whatever rows arrive, keyed per ag+replica — but full AG coverage requires monitoring the primary.
///   Gated on the V35 <c>notify_ag_health</c> master switch, with the two thresholds
///   (<c>ag_lag_alert_seconds</c>, <c>ag_redo_queue_alert_kb</c>) store-backed alongside it. Keyed per AG
///   grain rather than per server, because a server hosts many replicas and databases.</item>
/// </list>
/// Each condition is EDGE-TRIGGERED (in-memory active flag + the shared alert cooldown for the polled
/// conditions; a per-server connection state machine for the connect edge) so it fires once on the
/// transition, not every sweep — exactly the Dashboard's <c>_activeXAlert</c>/<c>_lastXAlert</c> shape.
/// On recovery a "…Resumed"/"…Restored"/"…Resolved" row is written to alert history (closing the audit loop
/// the same way the engine's resolution callback now does — see <see cref="BuildResolutionRecord"/>).
/// Gated on the master <c>alerts.enabled</c> switch — plus, for the connect edge, the V20
/// <c>notify_connection_changes</c> toggle (Lite's <c>App.NotifyConnectionChanges</c> twin); the
/// collection-stopped / capture-down / disk-pressure thresholds stay sensible hardcoded defaults.
/// </summary>
internal sealed partial class DarlingSelfAlertEvaluator
{
    /* No successful collection within this window (a server that HAS collected before) reads as
       stopped — matches the Dashboard's CollectionStaleThresholdMinutes (NocHealth.cs). The frequent
       Darling collectors run every ~1 minute, so 30 minutes of no success is unambiguously dead; the
       connection-lost alert covers the fast path for an unreachable server, and the consecutive-failure
       check below covers the fast path for a server that is connected but erroring every collector.
       Derived from the shared default so the display's Offline band and this alert describe the SAME
       condition (#2794) — CollectionStoppedThresholdAgreementTests pins the agreement. */
    internal static readonly TimeSpan StaleWindow =
        TimeSpan.FromMinutes(ServerHealthThresholds.CollectionStoppedMinutesDefault);

    /* The last N logged runs all failing (no SUCCESS/SKIPPED among them) fires "Collection Stopped"
       faster than the staleness backstop when a connected server's collectors are erroring on every
       cycle. 10 spans a couple of minutes of total failure across the frequently-scheduled collectors. */
    internal const int ConsecutiveFailureThreshold = 10;

    /* Store Disk Pressure fires when the store volume drops below this percent free — a percentage so it
       scales from a small managed box to a large fleet disk; 10% is the universal DBA "act now" threshold
       for a database volume, and mirrors the shared engine's target-server low-disk percent
       (LowDiskThresholdPercent). The condition no-ops when free space is undeterminable (a remote BYO
       store), so it never false-alarms; the managed store's own volume is the case it exists to protect. */
    internal const double DiskFreeWarnPercent = 10.0;

    /* #3528: the percent's GB floor — pressure additionally requires free space BELOW this many GB, an AND
       qualifier so a big volume at a low percent (400 GB free on a 4 TB store) never pages CRITICAL. This
       was "percent-only by design (a GB floor is a trivial follow-up if an operator ever wants one)"; #3528
       is that want. The composition is PvsFloorGb's (percent triggers, the floor keeps it honest, 0 removes
       the floor), deliberately NOT the target-volume pair's OR — there the GB dimension ADDS fires, which
       would make this alert noisier, the opposite of the complaint. 50 puts the crossover at a 500 GB
       volume: below that the percent governs exactly as before; above it, 50 GB free is the line. */
    internal const double DiskFreeWarnFloorGb = 50.0;

    private readonly IAlertEngineSettings _settings;
    private readonly IAlertDeliverer _deliverer;
    private readonly IAlertHistoryStore _historyStore;
    private readonly Func<AlertMuteContext, bool> _isAlertMuted;
    private readonly Func<AlertMuteContext, string?>? _digestWindowReason;
    private readonly ILogger? _logger;
    private readonly Func<DateTime> _utcNow;

    /* The connection-change notify gate (V20), read live so a store reload takes effect on the next connect
       edge. A Func rather than a settings-interface member because NotifyConnectionChanges is a Darling-specific
       concrete DarlingAlertSettings knob, not on the shared IAlertEngineSettings (the DeliveryMode precedent);
       the Func seam also keeps the test fakes — which implement only IAlertEngineSettings — untouched. Defaults
       to always-on when unsupplied (preserving the pre-V20 behavior). */
    private readonly Func<bool> _notifyConnectionChanges;

    /// <summary>#1659 opt-in seams, read live like <see cref="_notifyConnectionChanges"/>.</summary>
    private readonly Func<bool> _notifyConnectionDownAtStartup;
    private readonly Func<int> _connectionRefireMinutes;

    /// <summary>The Availability Group alert seams (#991, V35), read live through the same by-reference
    /// settings the store reload hot-swaps — the <see cref="_notifyConnectionChanges"/> discipline. The
    /// master switch gates all four AG conditions; the two thresholds are already clamped by
    /// <see cref="DarlingAlertSettings"/>, so a hand-edited store row cannot drive a nonsense window.</summary>
    private readonly Func<bool> _notifyAgHealth;

    /// <summary>#1696 (V37) re-fire interval for "AG Replica Disconnected", read live like the other AG
    /// seams. 0 = off, the shipped default.</summary>
    private readonly Func<int> _agDisconnectRefireMinutes;
    private readonly Func<int> _agLagAlertSeconds;
    private readonly Func<long> _agRedoQueueAlertKb;

    /// <summary>When the last down alert fired per server — the re-fire clock for
    /// <see cref="ConnectionAlertPolicy"/> (#1659). Stamped on every down alert DELIVERED (not merely
    /// decided: a decision suppressed by the notify toggles must not consume the re-fire window), cleared
    /// on a delivered Restored.</summary>
    private readonly ConcurrentDictionary<string, DateTime> _lastConnectionDownAlertUtc = new();

    /* Edge state, keyed by the engine's serverKey (the server_id as an invariant string — the same
       identity the deliverer/history/watermark stores use). In-memory only, exactly like the shared
       engine's active-condition flags; the restart replay protection is the deliverer's own
       history-seeded email/webhook cooldown, not these. */
    private readonly ConcurrentDictionary<string, bool> _activeCollectionStopped = new();
    private readonly ConcurrentDictionary<string, DateTime> _lastCollectionStoppedAlert = new();
    private readonly ConcurrentDictionary<string, bool> _activeCaptureDown = new();
    private readonly ConcurrentDictionary<string, DateTime> _lastCaptureDownAlert = new();
    /* #7068: servers whose first Capture Down verdict of this process was taken (seeded from history or seen clear). */
    private readonly ConcurrentDictionary<string, bool> _captureDownSeedDone = new();
    /* #6912: the captures named by the last pass that found any down, so a recovery can say which came back. */
    private readonly ConcurrentDictionary<string, string> _lastCaptureDownList = new();
    private readonly ConcurrentDictionary<string, bool> _activeAgentDown = new();
    /* #6875: the Identity Capacity alert's standing state, the same two maps as Agent Not Running. */
    private readonly ConcurrentDictionary<string, bool> _activeIdentityCapacity = new();
    private readonly ConcurrentDictionary<string, DateTime> _lastIdentityCapacityAlert = new();
    private readonly Func<bool> _identityCapacityEnabled;
    private readonly Func<int> _identityCapacityWarningPercent;
    private readonly Func<int> _identityCapacityCriticalPercent;
    private readonly Func<string, string, string?, int, int> _resolveThreshold;
    private readonly ConcurrentDictionary<string, DateTime> _lastAgentDownAlert = new();
    /* #6874: the Agent alert setup's standing state, the same two maps as Agent Not Running. */
    private readonly ConcurrentDictionary<string, bool> _activeAgentAlertGaps = new();
    private readonly ConcurrentDictionary<string, DateTime> _lastAgentAlertGapAlert = new();
    private readonly Func<bool> _agentAlertSetupEnabled;
    /* #6873: the database protection alerts' standing state, keyed by StateRetryKey(metric, server key) so the three alerts of one server stand and clear on their own. */
    private readonly ConcurrentDictionary<string, bool> _activeDatabaseProtection = new();
    private readonly ConcurrentDictionary<string, DateTime> _lastDatabaseProtectionAlert = new();
    private readonly Func<bool> _backupOverdueEnabled;
    private readonly Func<bool> _logBackupOverdueEnabled;
    private readonly Func<bool> _checkDbOverdueEnabled;
    /// <summary>#7611: the global ages of the three overdue alerts; a database or server override replaces each through <see cref="_resolveThreshold"/>.</summary>
    private readonly Func<DatabaseProtectionGlobalThresholds> _protectionThresholds;

    /// <summary>The failed-send streaks behind <see cref="AfterSelfFire"/> (#4795): per (alert metric, key), how
    /// many sends in a row reached no channel. In memory only, like the stamps it back-dates; a restart starts
    /// every streak over, which only ever makes the first retry earlier.</summary>
    private readonly FailedSendBackoff _selfFailedSends = new();

    /// <summary>When a "Server Unreachable" that no channel delivered is due again, per server (#4795). The
    /// connection edge has nothing else that brings it back with re-fire off. Cleared when the server is seen
    /// online.</summary>
    private readonly FailedSendRetryTracker _connectionRetries = new();

    /// <summary>#5489: the same for a "Collection Stopped" alert no channel delivered.</summary>
    private readonly FailedSendRetryTracker _collectionStoppedRetries = new();

    /// <summary>The same for the availability group alerts (#4795), keyed by metric and AG grain: a disconnect
    /// that reached no channel is due again with re-fire off or on; a failover and a data-movement-suspended
    /// edge, whose "already reported" markers are put back, are due again after the same delay. Held in a tracker
    /// rather than back-dated into the re-fire stamp because the stamp means nothing with re-fire off.</summary>
    private readonly FailedSendRetryTracker _agRetries = new();

    /// <summary>Servers on which SQL Agent has been OBSERVED RUNNING at least once — the capability gate for
    /// "Agent Not Running". Memoized only once true, so the store probe behind it stops after the first
    /// positive and a server that genuinely runs Agent costs one extra read, once.</summary>
    private readonly ConcurrentDictionary<string, bool> _agentEverSeenRunning = new();
    private readonly ConcurrentDictionary<string, ConnectionState> _connectionState = new();

    /* Store Disk Pressure edge state. FLEET-level (one shared store, not per server), so it is keyed by a
       single fixed sentinel (DiskKey) rather than a serverId — never dropped by Forget (that is per-server).
       Dictionaries (not a plain bool) purely to reuse the same TryRemove-recovery + CooldownElapsed helpers
       the per-server conditions use. */
    private readonly ConcurrentDictionary<string, bool> _activeDiskPressure = new();
    private readonly ConcurrentDictionary<string, DateTime> _lastDiskPressureAlert = new();

    /// <summary>
    /// The free-percent level the last Store Disk Pressure alert reported (#2101) — the worsening
    /// watermark <see cref="LowDiskAlertGate.ShouldAlert"/> compares against, exactly the engine's
    /// <c>_lastAlertedLowDiskPercent</c> idiom. Cleared on recovery so the next breach is fresh.
    /// </summary>
    private readonly ConcurrentDictionary<string, double> _lastAlertedDiskPressurePercent = new();

    /* #2674: the tool's OWN collectors regressing in cost on a monitored server. Keyed cost:{serverId}:{collector};
       value is the server name so a resolution has it without a second read. Same active-flag + CooldownElapsed
       idiom as the per-server conditions above. Thresholds are hardcoded conservative defaults (this class's
       stated posture): a collector must have cost at least CostRegressionBaselineFloorMs/day on average over at
       least three prior days, and its latest day's cost PER RUN must exceed its run-weighted baseline per run by
       CostRegressionFactor, before it alerts — so a cheap collector, or a new one, cannot trip it.
       #2846: the comparison is per RUN, not per day. Daily totals are runs x cost-per-run, so a cadence
       recovery — more of the same work, each unit cheaper — used to read as a regression. It fired 3,259 times
       over 612 pairs in one day, 53% of them on collectors whose per-run cost had FALLEN.
       #3316: the two gates measure DIFFERENT UNITS, so the daily-total floor does not constrain the per-run
       ratio — a total-cost floor is cleared by VOLUME, so a collector averaging 3 ms per run clears
       CostRegressionBaselineFloorMs on run count alone and is then judged by a ratio on that 3 ms. Such a
       firing is TRUTHFUL (both sides are means over many runs, so this is not rounding) and useless: the
       measured case doubled 3.0 -> 6.1 ms per run over 50 runs, which costs 0.16 s a day. So a third gate
       asks what the regression COSTS — the per-run rise times the volume it is paid on — and requires
       CostRegressionAddedMsFloor of it. That is unit-consistent with the ratio, and unlike a minimum
       per-run baseline it still reports a 3 ms collector that runs often enough for the rise to matter.
       #3462: that floor is recalibrated from the fleet's own per-collector daily-cost distribution (see
       its declaration) after an 8.7 s/day card broke #3316's empty-band assumption, and the digest's
       movers read now shares it — evaluated in the reads themselves, so both delivery surfaces inherit
       one definition of material.
       #3440: the ratio is measured against the baseline's UPPER EDGE as well as its mean. A heavy
       collector's own spread exceeds CostRegressionFactor on natural variation — per-run p95/avg measured
       at 2.03x to 5.04x across index_object_stats, procedure_stats and query_store on one fleet — so
       against a mean baseline a normal upper-mode day cleared the factor by construction, and the
       CostRegressionAddedMsFloor cannot screen those because the expense that makes a collector bimodal
       makes its upper mode's excess large. The reader now also returns the p95 of the PRIOR days' per-run
       cost and requires the factor on that too. The two are an AND, so this alert can only fire on a
       subset of what it fired on before, and CostRegression.ThresholdMsPerRun is the bound the fired alert
       reports so the threshold a reader falsifies against is the one that selected the row. */
    private readonly ConcurrentDictionary<string, string> _activeCostRegression = new();
    private readonly ConcurrentDictionary<string, DateTime> _lastCostRegressionAlert = new();

    /// <summary>#2707: the <c>collect.collector_cost</c> row this key last fired on, keyed the same as
    /// <see cref="_lastCostRegressionAlert"/>. This evaluator is meant to run once per hourly store-metrics
    /// tick, but if that tick's cadence ever outpaces the cooldown — or the hourly flush itself lags a tick —
    /// re-asking <see cref="Mcp.DarlingCollectorCostReader.GetCostRegressionsAsync"/> hands back the exact
    /// same <c>latest_ms</c> computed from the exact same underlying hourly rows, and a cooldown-elapsed check
    /// alone cannot tell that answer from a genuinely new one. Mirrors #2704's
    /// <c>PoisonWaitDelta.CollectionTime</c> fix for the identical shape of bug.</summary>
    private readonly ConcurrentDictionary<string, DateTime> _lastCostRegressionDataPoint = new();
    /// <summary>
    /// #3192: the figure this condition fires on is <c>collect.collector_cost.total_sql_ms</c>, which is the
    /// driver's SQL slice — and on the enumerated path that slice contains the per-item watermark refresh and
    /// the deferred plan/text fetches, all of which touch the monitoring STORE. So a <c>query_store</c>
    /// regression here can be the store getting slower rather than the target, and the alert used to say
    /// flatly that it was "cost on the target". Appended rather than folded into the sentence above so the
    /// text stays one substitution away from being re-worded, and stated on the alert itself because that is
    /// where the reader is when the inference gets made.
    /// </summary>
    private const string CostIsNotAllTargetSide =
        "NOTE: on collectors that fetch plan XML or statement text (query_store), part of this figure is the "
        + "monitoring STORE's own probe and write rather than the monitored server - they run inside the same "
        + "per-item stopwatch. get_collection_log's sql_store_ms attributes it per run; this series carries no "
        + "phase split.";

    private const double CostRegressionFactor = 2.0;
    private const long CostRegressionBaselineFloorMs = 1000;

    /// <summary>#3316/#3462: the minimum ADDED cost per day, in ms, before a per-run regression is worth
    /// reporting on EITHER delivery surface — the page and the digest movers list both gate on it, taken
    /// from this one constant so the two cannot disagree about what material means.
    ///
    /// <para><b>The #3316 calibration this replaces claimed a band the fleet has since disproved.</b> Its
    /// 41-hour sample put real regressions at 21.8-22.6 s/day and truthful-unactionable ones at
    /// 0.16-3.6 s/day, and set 5 s in the gap claiming "more than 4x headroom on both sides". On
    /// 2026-09-15 a production server paged hourly on a 5.5x <c>database_size_stats</c> regression whose
    /// whole-day total was 8.7 seconds and whose ADDED cost — this floor's own unit — was 7.1 s/day,
    /// 1.42x the floor: truthful, unactionable, and comfortably selected — while the same day's genuine
    /// exhibits added 224 and 377 s/day. The unactionable mass reaches at least 7.1 s/day of added cost,
    /// so the empty band is (7.1, 21.8) and 5 s sits below it, not inside it.</para>
    ///
    /// <para><b>15 s/day is derived from the fleet distribution of per-collector daily cost, not from that
    /// one card (#3462).</b> Measured over 7 days on two stores — 42 and 43 servers of one production
    /// store class — the MEDIAN (server, collector) pair costs 13.7 and 13.1 s/day to exist at all, and
    /// the cheapest 17 of 39 collectors each cost under 4 s/day. A regression whose entire added footprint
    /// is less than the median collector's whole daily bill is lost in the fleet's own operating mass; at
    /// 15 s the floor sits just above both medians and inside the measured empty band — 2.1x above its
    /// noise edge and 1.45x under the smallest real catch. The headroom is honestly thinner than #3316
    /// claimed for 5 s, because the band itself is thinner than #3316 believed: both of its edges are now
    /// measured rather than extrapolated.</para>
    ///
    /// <para>Internal so <c>CollectorCostMaterialityFloorTests</c> can run the SHIPPED value against the
    /// shipped query: the 2026-09-15 exhibits and #3316's smallest catch bracket this constant, so a retune
    /// outside the measured band turns a fixture red rather than silently re-admitting the noise or
    /// dropping the catches.</para></summary>
    internal const long CostRegressionAddedMsFloor = 15000;
    private static readonly TimeSpan CostRegressionBaselineWindow = TimeSpan.FromDays(14);

    /// <summary>
    /// #3443: the fan-out that separates the one cost shape worth interrupting somebody for from the ones
    /// worth reading in the morning. A collector reaches the paging channel only when the regression is a
    /// property of the COLLECTOR rather than of a server: it was selected on at least this many servers AND
    /// on more than half the servers that collector actually ran on in the window
    /// (<see cref="CollectorCostDenominatorWindow"/>). Everything else is reported by
    /// <see cref="CollectorCostDigestMetric"/> instead, with the comparison context an alert card cannot
    /// carry.
    ///
    /// <para><b>The majority half is a comparison, not a threshold.</b> The collector's code and the
    /// monitoring store are shared across the fleet, so a deployment or store-side cause raises the cost
    /// everywhere the collector runs; one server's slow day raises it on one server. "More than half"
    /// is the weakest statement that says the rise is the common case rather than the exception, and there
    /// is no number in it to tune — 22 of 43 servers and 2 of 3 are the same rule.</para>
    ///
    /// <para><b>The floor of 2 exists because a majority of one is one.</b> A collector that ran on a single
    /// server would otherwise satisfy the majority rule on that server alone, which is exactly the shape
    /// being demoted.</para>
    ///
    /// <para><b>Measured, and the measurement is uncomfortable enough to state.</b> Over 8 days on a
    /// 43-server production store this condition produced 937 firings across 143 (collector, day)
    /// combinations; the widest fan-out any collector reached was 10 servers of 43, so NONE of the 937
    /// would have paged under this rule and all 937 would have been digest lines. That is the intended
    /// outcome rather than a coincidence — the shape this page is for is a build or a store change reaching
    /// the whole fleet (#2133/#2150), which is rare by construction — but it does mean the paging half has
    /// no live firing to validate against, and its fixtures are the only demonstration that it still
    /// fires.</para>
    /// </summary>
    private const int CostRegressionFleetWideMinServers = 2;

    /// <summary>
    /// The window the fan-out DENOMINATOR is measured over — how many servers each collector ran on. A
    /// trailing 24 hours rather than the current UTC day, because a day-aligned denominator is a partial
    /// count for the whole first hour after midnight and the majority rule would read a smaller fleet than
    /// the collector has. Named in the fired alert text, because a ratio whose denominator the reader cannot
    /// see is not falsifiable.
    ///
    /// <para>It is a DIFFERENT window from the regression read's own <c>latest_day</c> numerator, and that
    /// asymmetry is deliberate: the numerator has to stay the predicate's own grain (this evaluator does not
    /// own that predicate), and the denominator has to be a full count. For a collector that runs many times
    /// an hour the two populations are the same 43 servers either way; for a once-daily collector the
    /// denominator is the servers it ran on in the last day, which is the same set.</para>
    /// </summary>
    private static readonly TimeSpan CollectorCostDenominatorWindow = TimeSpan.FromHours(24);

    /// <summary>
    /// The metric name the collector-cost DIGEST fires under (#3443). A WEBHOOK AUTOMATION KEY like its
    /// siblings — the alert-history grids, the severity map and any downstream consumer key on it — so it is
    /// a const and must stay stable across releases.
    /// </summary>
    internal const string CollectorCostDigestMetric = "Collector Cost Digest";

    /// <summary>Fleet-level key, non-numeric so it never collides with a real server_id (the
    /// <see cref="DiskKey"/> shape).</summary>
    private const string CollectorCostDigestKey = "costdigest";

    /// <summary>
    /// How often the digest is sent. Daily, and for <see cref="StaleMuteRefire"/>'s reason rather than a new
    /// one: the shared alert cooldown is clamped to at most two hours, and the fact this reports is a day's
    /// per-run cost against a multi-day baseline, which does not change twelve times a day.
    ///
    /// <para><b>Not the same argument as #3306's, though, and the difference is the point of #3443.</b>
    /// <see cref="StaleMuteRefire"/> makes a standing fact livable by re-stating it less often on the same
    /// channel; a stale mute has one actionable step and an alert card holds it. This interval is doing
    /// something else: it is the period over which findings are COLLECTED INTO ONE DOCUMENT, because the
    /// action a cost movement invites is "look at a distribution and decide", which does not fit on a card
    /// and cannot be taken from a phone at 3am. A longer interval alone would have produced the same
    /// unactionable card less often.</para>
    ///
    /// <para><b>Gated on DELIVERED-TODAY in the store, not fired-today in memory (#3580).</b> This shipped
    /// as "in-memory, like every sibling's interval, and a restart costs one extra digest" — the failure
    /// class <see cref="StaleMuteRefire"/> and #3430's <c>RepeatDeliveryBudget</c> both accept, on the
    /// argument that an extra copy of a report is the cheapest possible failure. The v3.8.0 install night
    /// priced it: three stores restarted once each, and the channel carried SIX re-announcements among ~23
    /// overnight posts — a quarter of the channel was this document and the rollup, twice — because a fresh
    /// process has an empty <see cref="_lastCostDigest"/> and the gate was answering "has THIS PROCESS sent
    /// one today" when the reader's question is "has one been DELIVERED today". The same night showed the
    /// case the fix must keep: a pair whose delivery had FAILED (a transport fault, not a suppression) was
    /// correctly re-attempted after the restart and landed; the restart was the recovery.</para>
    ///
    /// <para>So the gate now reads a delivery stamp from <see cref="ISelfAlertDeliveryStampStore"/> (the
    /// store's existing key/value state table, no rung) and skips while <c>now - stamp</c> is inside this
    /// interval, restart or not; and the stamp is written only when the deliverer reports a disposition
    /// other than <see cref="AlertDelivery.ChannelFailed"/>. A failed delivery writes nothing, so the next
    /// tick — restart or not — retries; the in-memory dictionary remains as a same-process fast path (23 of
    /// 24 ticks still cost one lookup and no store read) but is no longer the authority. A store fault on
    /// the stamp falls back to that fast path and warns — fail-open toward delivering, the direction every
    /// store-fault posture in this evaluator already takes, because the alternative (skip on an unreadable
    /// stamp) would let a store hiccup silence a daily document, and the memory gate still bounds the
    /// fallback at one copy per process. The nothing-is-lost half of the original argument still holds:
    /// the digest is recomputed from the store every time rather than accumulated in process.</para>
    /// </summary>
    internal static readonly TimeSpan CollectorCostDigestInterval = TimeSpan.FromDays(1);

    /// <summary>How many movers the digest spells out, on <see cref="MaxListedStaleMuteRules"/>' reasoning —
    /// one bounded message, not a wall of text. Measured: 177 pairs on one 43-server store and 103 on
    /// another were eligible on the same day, so the cap is doing real work and the digest states the
    /// population it selected from rather than implying it showed everything.</summary>
    private const int MaxListedCostMovers = 20;

    /// <summary>How many collectors the digest's heaviest-first census spells out.</summary>
    private const int MaxListedCostHeaviest = 10;

    /// <summary>When the digest was last known DELIVERED — the <see cref="_lastStaleMuteAlert"/> idiom, one
    /// fixed key, but since #3580 a CACHE of the store's stamp rather than the authority: filled from the
    /// stamp on the first tick that has to ask, and from the fire itself on a delivery the deliverer did
    /// not report failed. A digest has no active flag and no resolution edge: it is a report of a
    /// measurement, not a condition that can be entered and left, so there is nothing to clear.</summary>
    private readonly ConcurrentDictionary<string, DateTime> _lastCostDigest = new();

    /// <summary>
    /// The metric name the fleet sweep's DAILY ROLLUP fires under (#3466 lane 4). A WEBHOOK AUTOMATION KEY
    /// like its siblings — the alert-history grids, the severity map's declared INFO arm and any downstream
    /// consumer key on it — so it is a const and must stay stable across releases.
    /// </summary>
    internal const string FleetSweepRollupMetric = "Fleet Sweep Rollup";

    /// <summary>Fleet-level key, non-numeric so it never collides with a real server_id (the
    /// <see cref="DiskKey"/> shape).</summary>
    private const string FleetSweepRollupKey = "sweeprollup";

    /// <summary>
    /// How often the sweep rollup is sent — and unlike every sibling interval, this one is a RULING rather
    /// than a tuning choice: the #3466 delivery contract bounds the sweep feature's channel presence at ONE
    /// post per day, a CEILING and not a default ("a daily digest channel notification is fine, but not an
    /// hourly one"). The web feed is the workhorse at full sweep cadence; report-class content any finer than
    /// daily in a paging channel trains operators to ignore the channel, which is the failure mode half the
    /// alerting issues exist to undo. The interval is also the rollup's COVERED SPAN: each post summarizes
    /// the trailing day and only the trailing day, so what a post claims to cover and how often one can
    /// arrive are the same number and cannot drift apart.
    ///
    /// <para><b>Gated on delivered-today in the store, like <see cref="CollectorCostDigestInterval"/> and
    /// for the same night's reason (#3580).</b> This shipped in-memory with "a restart costs one extra
    /// rollup" accepted as the cheapest failure; the install night's census — three restarts, six
    /// re-announcements, this document being three of them — is what that acceptance cost, and the digest's
    /// remarks carry the arc. The one-post-per-day CEILING above is a ruling, and a gate that a restart
    /// resets is a ceiling the deployment procedure breaches on every install. The rollup takes the same
    /// stamp store, the same failed-writes-nothing rule and the same fail-open fallback, under its own key.
    /// Still recomputed from the sweep store every time rather than accumulated in process, so nothing is
    /// lost in either direction.</para>
    /// </summary>
    internal static readonly TimeSpan FleetSweepRollupInterval = TimeSpan.FromDays(1);

    /// <summary>How many band transitions the rollup spells out — the <see cref="MaxListedCostMovers"/>
    /// reasoning: one bounded message. A churning fleet at hourly cadence can move bands dozens of times a
    /// day, and the web timeline is where that day is READ; the rollup states the total beside the cap so
    /// it never implies it showed everything.</summary>
    private const int MaxListedRollupTransitions = 20;

    /// <summary>How many watch-item events (per direction) the rollup spells out.</summary>
    private const int MaxListedRollupWatchEvents = 10;

    /// <summary>How many servers a would-have-paged family names before eliding — the ledger block must
    /// stay readable on the fleet-wide day it exists for.</summary>
    private const int MaxListedRollupLedgerServers = 10;

    /// <summary>When the rollup was last known DELIVERED — the <see cref="_lastCostDigest"/> idiom, one
    /// fixed key, and since #3580 the same cache-of-the-stamp role rather than the authority. A rollup is a
    /// report of a period, not a condition: no active flag, no resolution edge, nothing to clear.</summary>
    private readonly ConcurrentDictionary<string, DateTime> _lastSweepRollup = new();

    /// <summary>
    /// The metric name the ANALYSIS SINGLES DIGEST fires under (#3712) — the third daily document, beside the
    /// collector-cost digest and the fleet-sweep rollup. A WEBHOOK AUTOMATION KEY like its siblings (the
    /// alert-history grids, the severity map's declared INFO arm, the family census and any downstream
    /// consumer key on it), so it is a const and must stay stable across releases.
    /// </summary>
    internal const string AnalysisSinglesDigestMetric = "Analysis Singles Digest";

    /// <summary>
    /// The title the digest shows on every channel (#7086): "Daily Digest". The document now carries the alerts held back
    /// from paging as well as the analysis singles, so the old name undersold it. It rides <see cref="AlertOutcome.DisplayName"/>
    /// like the Daily Health Report's title, which changes what email, Slack and Teams render and nothing else: the metric name
    /// stays <see cref="AnalysisSinglesDigestMetric"/> for the generic webhook's <c>{{metric}}</c>, notification routes, mute
    /// rules and the history grids.
    /// </summary>
    internal const string AnalysisSinglesDigestTitle = "Daily Digest";

    /// <summary>Fleet-level key, non-numeric so it never collides with a real server_id (the
    /// <see cref="DiskKey"/> shape).</summary>
    private const string AnalysisSinglesDigestKey = "singlesdigest";

    /// <summary>
    /// How often the singles digest is sent. Daily, and the interval is also its COVERED SPAN, the rollup's
    /// exact reasoning: what the post claims to cover and how often one can arrive are one number. It exists
    /// because of what #3712 measured — forty-plus uncorroborated anomaly pages in seven hours on a large
    /// production fleet, interleaved with the handful that needed a human — and the action a lone-fact
    /// anomaly invites is "look at the day's singles as a distribution and decide which to promote", which is
    /// a document to read, not a card to act on at 3am. The findings themselves are live on the web and MCP
    /// surfaces the instant they fire; this is the once-a-day channel copy, and its ceiling.
    ///
    /// <para>Gated on delivered-today in the store like both siblings (#3580): the same stamp store, the same
    /// failed-writes-nothing rule, the same fail-open fallback, under its own key. Recomputed from the
    /// ledger every time rather than accumulated in process, so a restart loses nothing in either
    /// direction.</para>
    /// </summary>
    internal static readonly TimeSpan AnalysisSinglesDigestInterval = TimeSpan.FromDays(1);

    /// <summary>How many top movers the singles digest spells out, on <see cref="MaxListedCostMovers"/>'
    /// reasoning — one bounded message that states the population it selected from.</summary>
    private const int MaxListedSinglesMovers = 10;

    /// <summary>How many held-alert groups the digest lists by name before it states the remainder (#7086).</summary>
    private const int MaxListedHeldGroups = 40;

    /// <summary>How many servers a family block names before eliding, and how many singles a server line
    /// names — the ledger block's <see cref="MaxListedRollupLedgerServers"/> reasoning: readable on the
    /// fleet-wide day it exists for.</summary>
    private const int MaxListedSinglesServersPerFamily = 10;
    private const int MaxListedSinglesPerServer = 3;

    /// <summary>When the singles digest was last known DELIVERED — the <see cref="_lastCostDigest"/> idiom:
    /// one fixed key, a cache of the store's stamp rather than the authority (#3580). A digest is a report of
    /// a period, not a condition: no active flag, no resolution edge, nothing to clear.</summary>
    private readonly ConcurrentDictionary<string, DateTime> _lastSinglesDigest = new();

    /// <summary>The fixed key for the fleet-level Store Disk Pressure edge (not a real server).</summary>
    private const string DiskKey = "store";

    /// <summary>The alert metric name the fleet-level Store Disk Pressure edge fires under. A WEBHOOK
    /// AUTOMATION KEY like its siblings, and the triage map (#2768) keys on it too, so it is a const and
    /// must stay stable across releases.</summary>
    internal const string DiskPressureMetric = "Store Disk Pressure";

    /// <summary>The resolution title the Store Disk Pressure recovery edge records into
    /// <c>config_alert_log.metric_name</c>. The triage map (#2768) aliases it back to
    /// <see cref="DiskPressureMetric"/>, so it is a const for the same reason.</summary>
    internal const string DiskPressureResolvedMetric = "Store Disk Pressure Resolved";

    /// <summary>
    /// The synthetic server label every FLEET-LEVEL store self-alert fires under — each condition in this
    /// class whose subject is the store or its configuration rather than one monitored server, plus each
    /// one's resolution edge. Described rather than listed, because a list here goes stale silently every
    /// time a condition is added and nothing checks it.
    /// The monitoring store is not a SQL Server instance and is not in the monitored-server registry,
    /// so this string deliberately resolves to NOTHING: <c>DarlingServerResolver</c> cannot match it, and the
    /// deliverer's #1236 int.TryParse override no-ops on it exactly like the non-numeric <see cref="DiskKey"/>.
    ///
    /// <para>A CONST rather than twelve repeated literals since #2768: the triage endpoint has to recognise
    /// this exact label to know an alert is fleet-level and serve store reads instead of per-server ones.
    /// While it was a bare literal that page ran <c>get_server_summary</c> / <c>get_collection_health</c> /
    /// <c>get_collection_log</c> against an unresolvable server and rendered three resolver errors on every
    /// store alert. Renaming it must stay in step with <c>DarlingTriageEndpoint.IsFleetLevelStoreServer</c>,
    /// which is why both sides now read one symbol.</para>
    ///
    /// <para>Since #3500 this is the DEFAULT rather than the only spelling: an operator running several
    /// stores can set <c>peers.storeName</c> and every fleet-level self-alert fires under that label instead,
    /// through <see cref="EffectiveStoreLabel"/> and the <see cref="_storeLabel"/> field — the ONE seam every
    /// fire site reads, pinned from source by the tests, so a thirteenth family cannot quietly hardcode this
    /// constant back in. Unset stays byte-identical to before the field existed.</para>
    /// </summary>
    internal const string StoreServerLabel = "Monitor Store";

    /// <summary>
    /// Resolves the configured <c>peers.storeName</c> into the label the fleet-level self-alerts fire under
    /// (#3500): the trimmed name when one is set, else <see cref="StoreServerLabel"/>. PURE and the ONLY
    /// place the fallback decision lives, so the evaluator and any other consumer cannot answer it two ways.
    /// A storeName spelled exactly as the constant resolves TO the constant — same bytes, same fingerprints,
    /// no re-key — rather than being treated as an opt-in that changes nothing but the key shape.
    /// </summary>
    internal static string EffectiveStoreLabel(string? configuredStoreName)
    {
        var trimmed = (configuredStoreName ?? "").Trim();
        return trimmed.Length == 0 || string.Equals(trimmed, StoreServerLabel, StringComparison.Ordinal)
            ? StoreServerLabel
            : trimmed;
    }

    /// <summary>
    /// The label every fleet-level self-alert fires under — <see cref="StoreServerLabel"/> unless the
    /// operator opted into <c>peers.storeName</c> (#3500). Resolved ONCE at construction because the peers
    /// block is file-only and restart-only (unlike the hot-reloading store-backed knobs, whose seams are
    /// <c>Func</c>s for that reason): a <c>Func</c> here would claim a liveness the config cannot deliver.
    /// </summary>
    private readonly string _storeLabel;

    /// <summary>
    /// The delivery identity key for one fleet-level self-alert family (#3500): the family key itself when
    /// the label is the shipped constant, else the label prefixed on — <c>"dc1-monitor-01:store"</c>. The
    /// serverKey is what the delivery fingerprint's no-incident fallback concatenates with the metric
    /// (<c>WebhookAlertService.DerivePagerDutyDedupKey</c>: <c>{serverKey}:{metric}</c>), so WITHOUT this the
    /// opted-in label would change every card while two stores' work items kept colliding on the identical
    /// key — the exact half of #3500 that bites. The family key stays inside the qualified form because the
    /// per-object families (retention, compression, job cadence) rely on it to keep per-object cooldowns and
    /// history identities apart; only the LABEL is new. History storage is unaffected either way: every
    /// non-numeric key already collapses into the write-only server_id 0 bucket (#3456), and the cooldown
    /// seed already refuses to read it, so qualifying the key re-keys nothing but the fingerprint — which is
    /// the re-key the operator accepted by setting the field.
    /// </summary>
    private string StoreKey(string familyKey) =>
        _storeLabel == StoreServerLabel ? familyKey : _storeLabel + ":" + familyKey;

    /* Custom-alert-rule health edge state (#3304). FLEET-level like disk pressure (the rules are a fleet
       concept, not per-server), so a single fixed sentinel key. Standing condition (the AG-Sync-Fell-Behind /
       Collection-Stopped idiom): active flag + cooldown re-fire while ANY custom rule is broken or never-firing,
       one resolution when all rules are healthy again. The report itself is rebuilt each check by the
       CustomAlertEvaluator; this evaluator only decides fire/hold/resolve and renders the (already-sanitized)
       rule list. */
    private readonly ConcurrentDictionary<string, bool> _activeCustomRuleHealth = new();
    private readonly ConcurrentDictionary<string, DateTime> _lastCustomRuleHealthAlert = new();

    /// <summary>#5493: the ids of the unhealthy rules the last check saw while the alert stood, so a rule that joins
    /// the set is a new entry. A replaced snapshot, never changed in place; cleared when every rule is healthy.</summary>
    private readonly ConcurrentDictionary<string, HashSet<long>> _customRuleHealthIds = new();

    /// <summary>The fixed key for the fleet-level custom-alert-rule-health edge (not a real server); non-numeric
    /// so the deliverer's #1236 int.TryParse override no-ops on it exactly like <see cref="DiskKey"/>.</summary>
    private const string CustomRuleHealthKey = "customalerts";

    /// <summary>The alert metric name the custom-alert-rule-health self-alert fires under (#3304). A WEBHOOK
    /// AUTOMATION KEY like its siblings, so it is a const and must stay stable across releases. Classified as a
    /// count metric by <c>AlertMetricClassifier</c> (the value is the number of unhealthy rules).</summary>
    internal const string CustomRuleHealthMetric = "Custom Alert Rules Unhealthy";

    /// <summary>The resolution title recorded when every custom rule is healthy again. Carries a recognized
    /// resolution suffix ("Recovered") so the shared <c>AlertMetricClassifier.IsResolution</c> styles it green.</summary>
    internal const string CustomRuleHealthResolvedMetric = "Custom Alert Rules Recovered";

    /// <summary>
    /// #5654: the self-alert for external alerts the drain could not deliver (rows that expired, were interrupted by a
    /// stopped run, or failed every send) inside <see cref="ExternalAlertsWindow"/>. A WEBHOOK AUTOMATION KEY like its
    /// siblings, so it must stay stable across releases. The value is the number of such rows, a whole count.
    /// </summary>
    internal const string ExternalAlertsUndeliveredMetric = "External Alerts Undelivered";

    /// <summary>
    /// #6003, D8: the last fallback for an investigation request that expired with no agent on it, when its agent route has
    /// no fallback route and no human channel. One alert per request, raised once: the request's fallback mark is written
    /// before the send, so there is no later pass to send it again. No resolution row: the request is final. The alert
    /// carries the request as its incident (#6003 review), so the email and webhook cooldowns, which are per incident, do
    /// not fold a second request on the same server into the first one's window. Answers what the channels did, so the
    /// delivery pass can warn when no channel took it.
    /// </summary>
    public Task<AlertDelivery?> RaiseInvestigationUnansweredAsync(
        Guid requestId, string serverName, int serverId, string shortMessage, string detail, CancellationToken cancellationToken)
    {
        var context = new AlertContext
        {
            Incidents = AlertFingerprint.ForObjects(serverName, InvestigationIncidentType,
                [requestId.ToString("D", CultureInfo.InvariantCulture)]) is { } incident ? [incident] : null,
        };
        return FireAsync(
            serverId.ToString(CultureInfo.InvariantCulture), serverName, AlertFamily.InvestigationUnansweredMetric,
            currentValue: "1", thresholdValue: "0", detail: detail, severity: AlertSeverityLevel.Warning,
            shortMessage: shortMessage, numericCurrentValue: 1, numericThresholdValue: 0, cancellationToken, context);
    }

    /// <summary>The incident type of <see cref="RaiseInvestigationUnansweredAsync"/>'s per-request fingerprint.</summary>
    internal const string InvestigationIncidentType = "investigation_request";

    /// <summary>The span the undelivered count looks back over, and so how long the alert stands after the last give-up.</summary>
    internal static readonly TimeSpan ExternalAlertsWindow = TimeSpan.FromHours(1);

    /// <summary>The fixed key of the fleet-level external-alert delivery edge (not a real server); non-numeric like <see cref="CustomRuleHealthKey"/>.</summary>
    private const string ExternalAlertsKey = "externalalerts";

    private readonly ConcurrentDictionary<string, bool> _activeExternalAlerts = new();
    private readonly ConcurrentDictionary<string, DateTime> _lastExternalAlertsAlert = new();

    /// <summary>How many sources the undelivered alert names before eliding the rest.</summary>
    private const int MaxListedExternalSources = 20;

    /// <summary>#5654: the resolution row of <see cref="ExternalAlertsUndeliveredMetric"/>, history only.</summary>
    internal const string ExternalAlertsDeliveredAgainMetric = "External Alerts Delivered Again";

    /// <summary>How many unhealthy rules the aggregated alert lists by name before eliding the rest — a pg_*
    /// rename can break many rules at once, and the whole point is ONE bounded alert, not a wall of text.</summary>
    private const int MaxListedUnhealthyRules = 20;

    /* Stale mute-rule edge state (#3306). FLEET-level like custom-rule health (mute rules are a store-wide
       concept, not per-server), so a single fixed sentinel key, and a STANDING condition: active flag +
       cooldown re-fire while any mute rule is still suppressing without a bound, one resolution when none
       is. The rule set is handed in by the worker from the live MuteRuleService cache — this evaluator only
       decides fire/hold/resolve and renders the (sanitized) list. */
    private readonly ConcurrentDictionary<string, bool> _activeStaleMute = new();
    private readonly ConcurrentDictionary<string, DateTime> _lastStaleMuteAlert = new();

    /// <summary>The fixed key for the fleet-level stale-mute edge (not a real server); non-numeric so the
    /// deliverer's #1236 int.TryParse override no-ops on it exactly like <see cref="DiskKey"/>.</summary>
    private const string StaleMuteKey = "mutestale";

    /// <summary>The alert metric name the stale-mute self-alert fires under (#3306). A WEBHOOK AUTOMATION
    /// KEY like its siblings, so it is a const and must stay stable across releases. Classified as a count
    /// metric by <c>AlertMetricClassifier</c> (the value is the number of unbounded rules past the age).</summary>
    internal const string StaleMuteMetric = "Stale Mute Rules";

    /// <summary>The resolution title recorded when no unbounded mute rule is old enough to report any more —
    /// every one of them was deleted, disabled, or given an expiry. Carries a recognized resolution suffix
    /// ("Cleared") so the shared <c>AlertMetricClassifier.IsResolution</c> styles it green.</summary>
    internal const string StaleMuteResolvedMetric = "Stale Mute Rules Cleared";

    /// <summary>
    /// How long a mute rule with NO expiry may be in force before this reports it (#3306).
    ///
    /// <para><b>Derived from the product's own expiry options, not picked.</b> The mute dialog offers
    /// "1 hour", "24 hours", "7 days" and "Never" (<c>ViewerAppSettings.MuteRuleDefaultExpiration</c>), so
    /// the last of those is the longest BOUND an operator could have chosen. A rule that has outlived it, with no
    /// bound at all, has by the product's own standard outlasted every expiry it offered — which is a
    /// different statement from a threshold someone liked the sound of. It also sits clear of the case this
    /// must not report: a mute made deliberately this morning to stop a flood while a fix ships, whose
    /// author is still watching it.</para>
    ///
    /// <para><b>Why not read <c>MuteRuleDefaultExpiration</c> itself.</b> It is a VIEWER app setting — a
    /// per-install UI preference that prefills a dialog — and it is not in <c>config_alert_settings</c>, so
    /// the headless service does not have it and could not honor a change to it. A compile-time constant
    /// rather than a store-backed knob because a knob needs a migration rung, and it belongs in the control
    /// plane the next time one is going in anyway. The Retention Held tiers are the worked example of that
    /// step being taken (#3297, V119); this one is still outstanding.</para>
    /// </summary>
    internal static readonly TimeSpan StaleMuteAge = TimeSpan.FromDays(7);

    /// <summary>
    /// How long this condition waits before re-stating itself while a stale rule is still there — its OWN
    /// interval, and the only condition in this class that does not re-fire on the shared alert cooldown.
    ///
    /// <para><b>Because the fact changes on a scale of DAYS.</b> Every sibling re-fires on
    /// <c>IAlertEngineSettings.CooldownMinutes</c> (shipped default 5, clamped to at most 120), which is a
    /// reasonable standing reminder for an episodic condition. This one's subject is a rule's CREATION DATE
    /// measured against a seven-day bound: it is identical on every sweep and changes only when an operator
    /// edits a rule. On the shipped defaults the shared cooldown gives a history row every five minutes and
    /// a notification every fifteen, forever, about that — which is the channel flood a permanent mute rule
    /// is usually created to prevent, arriving from the thing that reports the mute.</para>
    ///
    /// <para><b>It stayed daily when the mute arrived (#3348), on reasoning that never rested on being
    /// unsuppressible.</b> The interval was first chosen while this alert could not be silenced at all, so
    /// the obvious reading is that an off switch makes the shared cooldown safe again. It does not, for two
    /// reasons independent of suppressibility. The timescale argument above is one. The other is that a
    /// five-minute cadence would make the explicit mute the only survivable configuration: the single way to
    /// quiet it would be to mute it permanently, so the cadence would manufacture exactly the blind spot the
    /// condition exists to report. Daily keeps the alert livable WITHOUT the mute, which is what leaves the
    /// mute a real choice rather than a forced one.</para>
    ///
    /// <para>Daily: unmistakable as a standing reminder, and bounded at one a day. It cannot be configured
    /// for the <see cref="StaleMuteAge"/> reason — a knob needs a migration rung this change is not taking.
    /// The alert cooldown's own ceiling is two hours, so this dominates it under every setting rather than
    /// only under the default, and there is no configuration in which the two disagree about which wins.</para>
    /// </summary>
    internal static readonly TimeSpan StaleMuteRefire = TimeSpan.FromDays(1);

    /// <summary>How many stale rules the aggregated alert lists before eliding the rest, on
    /// <see cref="MaxListedUnhealthyRules"/>' reasoning — one bounded alert, not a wall of text.</summary>
    private const int MaxListedStaleMuteRules = 20;

    /* -------- web dashboard and MCP TLS certificate expiry (#3514, #5288) -------- */

    /// <summary>The fixed fleet-level key for the web-dashboard TLS certificate expiry edge (not a real
    /// server); non-numeric so the deliverer's #1236 int.TryParse no-ops on it, like <see cref="StaleMuteKey"/>.</summary>
    private const string WebTlsCertKey = "webtlscert";

    /// <summary>The fixed fleet-level key for the MCP endpoint's TLS certificate expiry edge (#5288). Its OWN key,
    /// not <see cref="WebTlsCertKey"/>: one shared key would let a web renewal resolve an MCP alert, and a
    /// certificate both listeners serve would raise one alert instead of the two the operator needs (each
    /// listener drops to loopback-only on its own). Non-numeric for the same #1236 reason.</summary>
    private const string McpTlsCertKey = "mcptlscert";

    /// <summary>Which listener's served certificate a TLS self-alert is about (#5288). The two listeners share
    /// one body (<see cref="ApplyListenerTlsCertificateAsync"/>) and differ only in <see cref="TlsListenerDescriptor"/>.</summary>
    internal enum TlsListener
    {
        /// <summary>The web dashboard's <c>web.network.tls</c> certificate (#3514).</summary>
        Web,

        /// <summary>The MCP endpoint's <c>mcp.network.tls</c> certificate (#5288).</summary>
        Mcp,
    }

    /// <summary>What differs between the two listeners' TLS alerts: the fleet key, the metric pair, and the two
    /// nouns the rendered text uses. <paramref name="Surface"/> is the listener's name as a sentence noun
    /// ("web dashboard", "MCP server"); <paramref name="Endpoint"/> is the network-facing endpoint that falls to
    /// loopback-only ("LAN dashboard", "LAN MCP endpoint"). Everything else (the window, the daily re-state, the
    /// severities, the edge rules) is shared, so a change to one listener's alert is a change to both.</summary>
    private sealed record TlsListenerDescriptor(
        string Key, string ExpiryMetric, string RenewedMetric, string Surface, string Endpoint);

    private static readonly TlsListenerDescriptor s_webTls = new(
        WebTlsCertKey, WebTlsCertExpiryMetric, WebTlsCertRenewedMetric, "web dashboard", "LAN dashboard");

    private static readonly TlsListenerDescriptor s_mcpTls = new(
        McpTlsCertKey, McpTlsCertExpiryMetric, McpTlsCertRenewedMetric, "MCP server", "LAN MCP endpoint");

    private static TlsListenerDescriptor DescribeTlsListener(TlsListener listener) => listener switch
    {
        TlsListener.Web => s_webTls,
        TlsListener.Mcp => s_mcpTls,
        _ => throw new ArgumentOutOfRangeException(nameof(listener), listener, "Unknown TLS listener."),
    };

    /* One pair of maps for both listeners, keyed by each listener's own fleet key: the keys differ, so the two
       alerts' active flags and re-state stamps never touch. */
    private readonly ConcurrentDictionary<string, bool> _activeListenerTlsCert = new();
    private readonly ConcurrentDictionary<string, DateTime> _lastListenerTlsCertAlert = new();

    /// <summary>The metric the web-dashboard TLS certificate expiry self-alert fires under (#3514). A WEBHOOK
    /// AUTOMATION KEY like its siblings — a const, stable across releases. State-only in the numeric columns:
    /// an expiry is a DATE, an identity rather than a quantity (the <see cref="StoreUpgradeMetric"/> precedent),
    /// so the human-readable expiry rides the text and no measurement column turns negative the day it matters.</summary>
    internal const string WebTlsCertExpiryMetric = "Web TLS Certificate Expiring";

    /// <summary>The resolution title recorded when the served certificate is healthy again — renewed past the
    /// warning window, or TLS no longer configured. Carries a recognized resolution suffix ("Renewed") so
    /// <c>AlertMetricClassifier.IsResolution</c> styles it green.</summary>
    internal const string WebTlsCertRenewedMetric = "Web TLS Certificate Renewed";

    /// <summary>The metric the MCP endpoint's TLS certificate expiry self-alert fires under (#5288): the web
    /// metric's twin, with the same shape. A WEBHOOK AUTOMATION KEY, a const, stable across releases, and its
    /// OWN string so an operator's mute rule or webhook route for the web alert never silently covers (or
    /// misses) the MCP one. State-only in the numeric columns, for the <see cref="WebTlsCertExpiryMetric"/>
    /// reason: an expiry is a date, not a quantity.</summary>
    internal const string McpTlsCertExpiryMetric = "MCP TLS Certificate Expiring";

    /// <summary>The resolution title for <see cref="McpTlsCertExpiryMetric"/>, recorded when the MCP endpoint is
    /// serving a healthy certificate again or no longer serves one to watch. Carries the recognized "Renewed"
    /// resolution suffix, like <see cref="WebTlsCertRenewedMetric"/>.</summary>
    internal const string McpTlsCertRenewedMetric = "MCP TLS Certificate Renewed";

    /// <summary>How long before expiry this begins to warn — the SAME window the web host's startup log uses
    /// (<see cref="Hosting.DarlingWebTls.ExpiryWarningDays"/>), so the two surfaces agree to the day and a
    /// reader who saw the startup line sees the same threshold here. Shared by the MCP listener's alert
    /// (#5288): the MCP certificate is loaded and judged by the same <c>DarlingWebTls</c> code, so one window
    /// is the truth for both.</summary>
    internal static readonly TimeSpan WebTlsCertWarnWindow = TimeSpan.FromDays(Hosting.DarlingWebTls.ExpiryWarningDays);

    /// <summary>How long this condition waits before re-stating itself while the certificate is still inside
    /// the warning window — its OWN daily interval, for the <see cref="StaleMuteRefire"/> reason: the fact is a
    /// fixed expiry date measured against the clock, identical every sweep, so the shared 5-to-120-minute
    /// cooldown would flood the channel about a date that changes only when the operator renews. Daily
    /// dominates the cooldown's two-hour ceiling under every setting. Shared by both listeners' alerts (#5288),
    /// each re-stating on its own stamp.</summary>
    internal static readonly TimeSpan WebTlsCertRefire = TimeSpan.FromDays(1);

    /// <summary>Appended to a listener's fleet key to name the re-state stamp of its load-refusal alert (#5288),
    /// so a refusal and an in-window warning on the same listener each wait on their own daily interval. Not a
    /// fleet key itself: it never reaches a store, only the in-memory stamp map.</summary>
    private const string LoadRefusalStampSuffix = ":load";

    /// <summary>Length cap for the loader's message in a load-refusal alert's detail (#5288). A real message
    /// names the setting, the path and the cause; the cap bounds a runaway one.</summary>
    private const int MaxTlsLoadRefusalLength = 300;

    /// <summary>Length cap for one stale rule's operator-authored reason in the alert detail. Generous
    /// enough to carry a real sentence, bounded so <see cref="MaxListedStaleMuteRules"/> lines cannot grow
    /// the body without limit.</summary>
    private const int MaxStaleMuteReasonLength = 160;

    /// <summary>Length cap for one stale rule's rendered <c>MuteRule.Summary</c>. Also operator-authored in
    /// part — its pattern fields are free text — so it is sanitized and capped like the reason.</summary>
    private const int MaxStaleMuteSummaryLength = 160;

    /* Compression-job self-heal edge state (#1581). FLEET-level like disk pressure (one shared store), but
       MULTI-keyed by job_id (a store has many compression policy jobs). The state is the re-arm-once/escalate
       machine: ReArmed = detected + re-armed once this episode (a later still-stuck reading is a RE-HANG);
       Escalated = re-hung after self-heal, or the re-arm itself failed — a human signal, so the service STOPS
       re-arming and only re-fires the CRITICAL on cooldown. An entry is dropped (and a resolution row written)
       when the job stops being stuck. Keyed by the CompressionKeyPrefix + job_id so the alert serverKey never
       collides with a real server_id (an int hash) — the deliverer's #1236 int.TryParse override no-ops on it,
       exactly like the non-numeric DiskKey. */
    /* AwaitingSchedulerRetry (#3591): a -infinity row on a TimescaleDB whose scheduler recovers it by itself
       (StuckPolicyJob.SchedulerRetries) — seen once, not re-armed, not paged; a second consecutive
       sighting escalates. The other two states are #1581's. */
    /* #3816: the state is now keyed by job_id across EVERY policy family, not only compression, and each
       entry remembers which family it fired under — see PolicyJobEpisode for why the recovery edge needs
       that. One dictionary rather than one per family because a job_id is unique within a store. */
    private enum PolicyJobHealth { ReArmed, Escalated, AwaitingSchedulerRetry }
    private readonly ConcurrentDictionary<string, PolicyJobEpisode> _policyJobState = new(StringComparer.Ordinal);

    /// <summary>#7076: true once the first policy job pass of this process has run. Only that pass may seed a stuck job's escalation
    /// from the alert history: a job that was not stuck on it cleared while the service was down, so its open row is closed by
    /// <see cref="CloseEndedPolicyJobEpisodesAsync"/> and when it sticks again later it is a new episode and announces.</summary>
    private bool _policyJobFirstPassDone;

    /// <summary>#7076: the healthy policy jobs this process has already checked the alert history for an open fire row of an ended
    /// episode, so each is read once.</summary>
    private readonly HashSet<string> _policyJobEndedChecked = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, DateTime> _lastPolicyJobAlert = new(StringComparer.Ordinal);

    /// <summary>The alert metric name every compression-job self-alert fires under (first-detection + escalation
    /// re-fires share it, so the deliverer's per-metric cooldown and the recovery resolution correlate cleanly;
    /// escalation is distinguished by the message, not a second metric name).</summary>
    internal const string CompressionJobMetric = "Compression Job Stuck";

    /// <summary>Prefixes the fleet-level compression-job alert serverKey so it never parses as a server_id.</summary>
    private const string CompressionKeyPrefix = "compressjob:";

    /// <summary>
    /// #3816: the metric name a dead or hung CONTINUOUS-AGGREGATE REFRESH policy fires under.
    ///
    /// <para><b>A new name beside <see cref="CompressionJobMetric"/> rather than a widening of it.</b> A
    /// metric name is a PERSISTED IDENTITY: it is the string in every <c>config_alert_log</c> row, the string
    /// a mute rule matches, the key a notification route resolves, and the key the triage page's read map is
    /// built on. Renaming "Compression Job Stuck" to something family-neutral would orphan every existing
    /// history row and silently break every mute rule written against it on a deployed store, so the
    /// compression family keeps its exact string and its exact key prefix. And a REFRESH job's page must not
    /// arrive under a name that says compression: an operator who mutes one condition would have muted the
    /// other, and the two have different urgency, different remedies and different blast radius.</para>
    ///
    /// <para><b>One tier per name is the second reason to split.</b> This one is always Critical and
    /// <see cref="RetentionJobStuckMetric"/> is always Warning, so each name's arm in
    /// <c>AlertSeverity.ForMetric</c> is a faithful replay colour for every row it will ever style — the
    /// #3635 defect (a history row wearing the colour its NAME implies rather than the tier it fired at) is
    /// unreachable here by construction, where one mixed-tier name would have walked into it.</para>
    /// </summary>
    internal const string RefreshJobStuckMetric = "Refresh Job Stuck";

    /// <summary>#3816: the resolution title when a refresh job runs on schedule again. Carries a recognized
    /// resolution suffix ("Recovered") so <c>AlertMetricClassifier.IsResolution</c> styles it green, exactly
    /// like "Compression Job Recovered".</summary>
    internal const string RefreshJobRecoveredMetric = "Refresh Job Recovered";

    /// <summary>Prefixes the refresh-job alert serverKey so it never parses as a server_id — and so a job id
    /// that was a refresh policy on one deployment and a compression policy on another cannot inherit the
    /// other family's open alert row.</summary>
    private const string RefreshKeyPrefix = "refreshjob:";

    /// <summary>#3816: the metric name a dead or hung RETENTION policy fires under. See
    /// <see cref="RefreshJobStuckMetric"/> for why this is an addition rather than a widening, and the
    /// evaluator's family table for why this one is the Warning of the three.</summary>
    internal const string RetentionJobStuckMetric = "Retention Job Stuck";

    /// <summary>#3816: the resolution title when a retention job runs on schedule again.</summary>
    internal const string RetentionJobRecoveredMetric = "Retention Job Recovered";

    /// <summary>Prefixes the retention-job alert serverKey. Deliberately NOT
    /// <c>RetentionHoldKeyPrefix</c> ("retentionhold:"): a dead retention job and a HELD one are different
    /// conditions with different remedies — the hold is the coverage gate working and clears with a backfill,
    /// this is the scheduler having abandoned an ARMED policy — and sharing a key would let one resolve the
    /// other's alert row.</summary>
    private const string RetentionKeyPrefix = "retentionjob:";

    /// <summary>#8302: the metric name a daily rollup fires under when its newest materialized bucket has fallen more
    /// than <see cref="TimescaleSupport.DailyRollupStaleAfterSpanFor"/> behind its source's. Its own name, not
    /// <see cref="RefreshJobStuckMetric"/>: the job is not hung or crashed, so the stuck-job machine's re-arm and
    /// "re-hung" escalation do not apply, and it is a Warning where the refresh family is Critical, so one name per tier
    /// holds (#3635).</summary>
    internal const string DailyRollupStaleMetric = "Daily Rollup Stale";

    /// <summary>#8302: the resolution title when the rollup is level with its source again. Carries the recognized
    /// "Recovered" suffix so <c>AlertMetricClassifier.IsResolution</c> styles it green.</summary>
    internal const string DailyRollupRecoveredMetric = "Daily Rollup Recovered";

    /// <summary>Prefixes the stale-rollup alert serverKey: the rollup's refresh job id, under its own prefix so it never
    /// shares a row with the same job's stuck-job alert.</summary>
    private const string RollupStaleKeyPrefix = "rollupstale:";

    /// <summary>#8302: the daily rollups currently reported behind their source, by refresh job id.</summary>
    private readonly ConcurrentDictionary<string, bool> _staleRollupState = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, DateTime> _lastStaleRollupAlert = new(StringComparer.Ordinal);

    /* #3816: the total_failures arm's baselines. The DELTA is what this arm judges, and nothing in the
       product persisted a per-pass copy of these counters where the evaluator could reach it, so the
       previous pass's value is held in memory here — one long per policy job, on an hourly cadence. The
       first pass after a service start therefore establishes a BASELINE and cannot fire: a non-measurement
       neither fires nor resolves (the checkpointer arm's NoPrevious discipline). The alternative — reading
       the previous collect.store_metrics sample back out — is a second store read per hour to re-learn a
       number this process had in its hand an hour ago, and it would still be a non-measurement on the first
       pass after a restart. */
    private readonly ConcurrentDictionary<string, long> _policyJobFailureBaseline = new(StringComparer.Ordinal);

    /// <summary>Jobs whose last Policy Job Failing alert reached no channel (#4795): the retry is pending until
    /// the back-dated cooldown stamp opens, and the failure baseline is left alone until then.</summary>
    private readonly ConcurrentDictionary<string, bool> _policyJobRetryPending = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, DateTime> _lastPolicyJobFailureAlert = new(StringComparer.Ordinal);

    /// <summary>
    /// #3816: the metric name the <c>total_failures</c> arm fires under — a policy job that FAILED since the
    /// previous hourly sample and whose last run reports <c>Failed</c>.
    ///
    /// <para><b>A third name, because it is a third condition and not a tier of the other two.</b> A job that
    /// fails and retries is alive: the scheduler is running it, <c>next_start</c> is finite, and the stuck
    /// arms are correctly silent. It is also invisible everywhere else — #2136's cadence read filters to
    /// <c>last_run_status = 'Success'</c> (the check gets quieter as the job gets sicker, as the issue puts
    /// it), #2813 judges a PAUSED policy, and <c>total_failures</c> has ridden the V56 telemetry since then
    /// with nothing alerting on it. Fired at INFORMATION (no severity override, the declared INFO arm in
    /// <c>AlertSeverity.ForMetric</c> — the #3443/#3783 idiom), because the useful response is to read the
    /// PostgreSQL log, not to wake anybody: a failing job that then stops being run at all arrives as one of
    /// the two Critical/Warning names above.</para>
    /// </summary>
    internal const string PolicyJobFailingMetric = "Store Job Failing";

    /// <summary>Prefixes the failure-arm alert serverKey.</summary>
    private const string PolicyJobFailingKeyPrefix = "jobfailing:";

    /* Store Job Over Cadence edge state (#2136). FLEET-level like disk pressure, MULTI-keyed by job_id like
       the compression machine, but a STANDING condition (the AG Sync Fell Behind idiom): active flag +
       cooldown re-fire while a job's last run keeps breaching its share of the schedule interval, one
       "Store Job Cadence Recovered" resolution when a later run comes back under. */
    private readonly ConcurrentDictionary<string, bool> _activeJobOverCadence = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, DateTime> _lastJobOverCadenceAlert = new(StringComparer.Ordinal);

    /// <summary>The #2136 alert metric name — the Warning and Critical tiers share it (severity carries the
    /// tier), so the deliverer's per-metric cooldown and the recovery resolution correlate cleanly.</summary>
    internal const string JobCadenceMetric = "Store Job Over Cadence";

    /// <summary>Prefixes the fleet-level cadence alert serverKey so it never parses as a server_id.</summary>
    private const string JobCadenceKeyPrefix = "storejob:";

    /* Retention Held edge state (#2813). FLEET-level, MULTI-keyed by retention job_id, STANDING like the
       cadence condition: active flag + cooldown re-fire while the gate keeps a policy paused past its
       horizon, one "Retention Hold Cleared" resolution when it arms or comes back under. */
    private readonly ConcurrentDictionary<string, bool> _activeRetentionHold = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, DateTime> _lastRetentionHoldAlert = new(StringComparer.Ordinal);

    /// <summary>The #2813 alert metric name — Warning and Critical share it (severity carries the tier), so
    /// the deliverer's per-metric cooldown and the resolution correlate cleanly.</summary>
    internal const string RetentionHoldMetric = "Retention Held";

    /// <summary>The resolution title <see cref="RetentionHoldMetric"/> clears with. A constant (rather than
    /// the inline literal it was) because the triage endpoint's <c>ResolutionAliases</c> folds this title onto
    /// its firing metric (#3833), and a string that exists in two files with no shared symbol is how the four
    /// store families after #2768 drifted out of that fold in the first place.</summary>
    internal const string RetentionHoldClearedMetric = "Retention Hold Cleared";

    /// <summary>Prefixes the fleet-level retention-hold alert serverKey so it never parses as a server_id.</summary>
    private const string RetentionHoldKeyPrefix = "retentionhold:";

    /// <summary>
    /// #2813 WARNING tier, SHIPPED DEFAULT — how many times its own configured horizon a HELD tier must be
    /// holding before the hold has cost enough to say so.
    ///
    /// <para>#3297 moved the live value into <c>config_alert_settings.retention_hold_warn_ratio</c> (V119),
    /// so this is the seed and the unsupplied-seam fallback, not what the check reads: the decision reads
    /// <see cref="_retentionHoldWarnRatio"/>. Field-reported on #3296 — the operator received an hourly
    /// CRITICAL and found nothing in Settings matching "Retention Held" or "Monitor Store".</para>
    ///
    /// <para>Taken from <see cref="TimescaleSupport.RetentionHoldWarnRatioDefault"/> rather than restated,
    /// where the measurement that bounds it on both sides lives — including the correction that healthy
    /// chunk granularity reaches <b>1.4x</b> in production, not the ~1.25x the arithmetic predicts.</para>
    /// </summary>
    internal const double RetentionHoldWarnRatio = TimescaleSupport.RetentionHoldWarnRatioDefault;

    /// <summary>#2813 CRITICAL tier, SHIPPED DEFAULT: double the warning ratio, and store-backed since V119
    /// for its sibling's reason. The live value is <see cref="_retentionHoldCriticalRatio"/>.</summary>
    internal const double RetentionHoldCriticalRatio = TimescaleSupport.RetentionHoldCriticalRatioDefault;

    /// <summary>#3297: the Retention Held WARNING tier, read live through the same by-reference settings seam
    /// as the AG thresholds and the #2136 cadence knob (the clamp lives on <c>DarlingAlertSettings</c>).
    /// Every retention-hold decision AND every threshold this check states back to the operator goes through
    /// these two seams — a bare <see cref="RetentionHoldWarnRatio"/> in the fire path would judge on the
    /// shipped default while <c>get_alert_settings</c> reported the store's, and a bare one in the message
    /// would name a threshold the engine is not using.</summary>
    private readonly Func<double> _retentionHoldWarnRatio;

    /// <summary>#3297: the Retention Held CRITICAL tier, read live like its warning sibling.</summary>
    private readonly Func<double> _retentionHoldCriticalRatio;

    /* Raw Purge Over Horizon edge state (#4299). FLEET-level, MULTI-keyed by raw job_id, STANDING
       like Retention Held: active flag + cooldown re-fire while a raw relation stays over-horizon with a
       last-recorded outcome that is not "ran", one "Raw Purge Over Horizon Cleared" resolution when a later
       record says "ran" and the ratio is back under. A SEPARATE metric from Retention Held so its standing
       state does not collide with the generic hold's — a raw relation reads BOTH conditions' readings from
       the same RetentionHoldReading.OverHorizonRatio, but this one fires on the RECORDED REASON the trigger
       did not run, not on the armed flag alone (darling_armed=true does not suppress it: it fires WHATEVER
       the recorded verdict says). */
    private readonly ConcurrentDictionary<string, bool> _activeRawPurgeOverHorizon = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, DateTime> _lastRawPurgeOverHorizonAlert = new(StringComparer.Ordinal);

    /// <summary>The #4299 alert metric name — deliberately distinct from <see cref="RetentionHoldMetric"/>
    /// so the two conditions' standing state and cooldowns never collide.</summary>
    internal const string RawPurgeOverHorizonMetric = "Raw Purge Over Horizon";

    /// <summary>The resolution title <see cref="RawPurgeOverHorizonMetric"/> clears with.</summary>
    internal const string RawPurgeOverHorizonClearedMetric = "Raw Purge Over Horizon Cleared";

    /// <summary>Prefixes the fleet-level raw-purge-over-horizon alert serverKey so it never parses as a server_id.</summary>
    private const string RawPurgeOverHorizonKeyPrefix = "rawpurgehorizon:";

    /* Query Store Compose Hours Stuck edge state (#5867). FLEET-level, ONE key: the store has hours of the Query Store compose
       rollup whose build has failed often enough to be retried only once a day (QueryStoreComposeStamp.ComposeFailuresBeforeBackoff, or a
       statement timeout under the extended timeout). STANDING, the Raw Purge Over Horizon idiom: fire once, re-fire on the state
       cooldown while it persists, one clearing resolution when no hour is in backoff. */
    private readonly ConcurrentDictionary<string, bool> _activeComposeStuck = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, DateTime> _lastComposeStuckAlert = new(StringComparer.Ordinal);

    /// <summary>The #5867 alert metric: hours of the Query Store compose rollup in daily backoff.</summary>
    internal const string ComposeHoursStuckMetric = "Compose Rollup Hours Stuck";

    /// <summary>The resolution title <see cref="ComposeHoursStuckMetric"/> clears with.</summary>
    internal const string ComposeHoursStuckClearedMetric = "Compose Rollup Hours Built";

    /// <summary>Prefixes the fleet-level compose alert serverKey so it never parses as a server_id.</summary>
    private const string ComposeHoursStuckKeyPrefix = "composestuck:";

    private const string ComposeHoursStuckKey = "querystore";

    /* Notification Channel Failing edge state (#4750). FLEET-level, MULTI-keyed by destination
       (WebhookChannelFailureCount.Key: the channel name for the settings row's destination, the channel name and
       route id for a route's). A webhook destination counts its own failures in a row and logs the first few, but
       nothing else showed it, so a destination could fail for weeks while another one delivered every alert.
       Unlike Raw Purge Over Horizon this is an EDGE, not a standing condition: it fires once when a
       channel's count first reaches WebhookAlertService.FailingChannelThreshold, does not repeat while the
       count stays there or climbs, and writes one resolution when the count is back at 0 or when the channel
       has no destination left (turned off). The rule itself is WebhookChannelFailurePolicy, shared with Lite's
       tray notice so the two apps announce the same edges. */
    private readonly ConcurrentDictionary<string, bool> _activeNotificationChannelFailing = new(StringComparer.Ordinal);

    /// <summary>The #4750 alert metric name — a WEBHOOK AUTOMATION KEY like its siblings, so it must stay
    /// stable across releases. Its value is the channel's failure count, a whole number.</summary>
    internal const string NotificationChannelFailingMetric = "Notification Channel Failing";

    /// <summary>The resolution title <see cref="NotificationChannelFailingMetric"/> clears with. Carries the
    /// recognized "Recovered" suffix so the shared <c>AlertMetricClassifier.IsResolution</c> styles it green.</summary>
    internal const string NotificationChannelRecoveredMetric = "Notification Channel Recovered";

    /// <summary>Prefixes the fleet-level notification-channel alert serverKey so it never parses as a server_id.</summary>
    private const string NotificationChannelKeyPrefix = "notificationchannel:";

    /// <summary>
    /// Where the webhook channels' failures in a row come from (#4750): the worker wires it to the same
    /// <see cref="WebhookAlertService"/> the deliverer sends through. Counts only, never an error — see
    /// <see cref="WebhookAlertService.GetChannelFailureCounts"/> for why. Unsupplied reads as no channels, so an
    /// evaluator built without the seam (every harness that does not care) behaves as it did before.
    /// </summary>
    private readonly Func<IReadOnlyList<WebhookChannelFailureCount>> _webhookChannelFailures;

    /* -------- the store's own TOAST slack and checkpointer (#3783) -------- */

    /* Store TOAST Slack edge state (#3783). FLEET-level (the dimensions are the store's own tables), MULTI-keyed
       by dimension table name (two today: query_text_dim, query_plan_dim), STANDING like Retention Held:
       active flag + a DAILY re-fire while a dimension's TOAST file stays under-utilised past the floor, one
       "Store TOAST Slack Cleared" resolution when the reclaim lands (or the file drops under the floor). */
    private readonly ConcurrentDictionary<string, bool> _activeToastSlack = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, DateTime> _lastToastSlackAlert = new(StringComparer.Ordinal);

    /// <summary>The #3783 TOAST-slack metric name. A WEBHOOK AUTOMATION KEY like its siblings — a const, stable
    /// across releases. Fired with NO severity override, so <c>AlertSeverity.ForMetric</c>'s declared INFO arm
    /// styles it: the condition is a report about disk the operator may choose to reclaim in a maintenance
    /// window, not a condition the on-call must act on tonight, and INFO is the one tier the rendering layer
    /// has for that (the Collector Cost Digest reasoning). Classified as a percent by the value it carries.</summary>
    internal const string ToastSlackMetric = "Store TOAST Slack";

    /// <summary>The resolution title when a dimension's TOAST utilisation is back over the bar or its file is
    /// under the floor. "Cleared" so <c>AlertMetricClassifier.IsResolution</c> styles it green (the Retention
    /// Hold Cleared spelling).</summary>
    internal const string ToastSlackClearedMetric = "Store TOAST Slack Cleared";

    /// <summary>Prefixes the fleet-level TOAST-slack alert serverKey so it never parses as a server_id.</summary>
    private const string ToastSlackKeyPrefix = "toastslack:";

    /* -------- the plan content partitions' own conditions (#11516) -------- */

    /* Three STANDING conditions in the Store TOAST Slack idiom: an active flag, a daily re-fire while the condition holds, one Cleared
       resolution when it ends. FLEET-level (the partitions are the store's own tables), one key each. */
    private readonly ConcurrentDictionary<string, bool> _activePlanContent = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, DateTime> _lastPlanContentDefaultAlert = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, DateTime> _lastPlanContentExpiryAlert = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, DateTime> _lastPlanContentDanglingAlert = new(StringComparer.Ordinal);

    /// <summary>The plan content DEFAULT-partition metric name. A WEBHOOK AUTOMATION KEY, a const, stable across releases. Fires Warning
    /// when <c>collect.plan_content_default</c> still holds rows after the create-ahead step: a row there is outside every day partition,
    /// and the next create-ahead pass moves it, so rows that stay mean the step is failing or its lock waits keep timing out.</summary>
    internal const string PlanContentDefaultRowsMetric = "Store Plan Content Default Rows";

    /// <summary>The resolution title <see cref="PlanContentDefaultRowsMetric"/> clears with, once DEFAULT is empty after a create-ahead step.</summary>
    internal const string PlanContentDefaultRowsClearedMetric = "Store Plan Content Default Rows Cleared";

    /// <summary>The plan content expiry-held metric name. Fires Warning when the gated expiry kept a partition past its edge this pass
    /// because the routed stamp GC did not finish; a partition two days behind the edge expires anyway.</summary>
    internal const string PlanContentExpiryHeldMetric = "Store Plan Content Expiry Held";

    /// <summary>The resolution title <see cref="PlanContentExpiryHeldMetric"/> clears with, once a pass holds no partition.</summary>
    internal const string PlanContentExpiryHeldClearedMetric = "Store Plan Content Expiry Held Cleared";

    /// <summary>The plan content dangling-stamp metric name. Fires Info when the daily sweep deleted stamps that routed to a day with no
    /// partition and no content row (a restore from a partial backup, or an operator's DROP).</summary>
    internal const string PlanContentDanglingStampsMetric = "Store Plan Content Dangling Stamps";

    /// <summary>The resolution title <see cref="PlanContentDanglingStampsMetric"/> clears with, once a sweep finds none.</summary>
    internal const string PlanContentDanglingStampsClearedMetric = "Store Plan Content Dangling Stamps Cleared";

    /// <summary>How long a standing plan content condition waits before it re-states itself.</summary>
    internal static readonly TimeSpan PlanContentRefire = TimeSpan.FromDays(1);

    private const string PlanContentDefaultKey = "plancontent:default";
    private const string PlanContentExpiryKey = "plancontent:expiry";
    private const string PlanContentDanglingKey = "plancontent:dangling";

    /// <summary>
    /// Under this utilisation a dimension's TOAST file is SLACK (#3783): 50 %. The measured case was 40 %
    /// (154 GB holding ~61 GB of live chunks on one production store class, ~93 GB of slack left by the V54
    /// text→gz conversion plus ~755 k rows a day cycling through row-capped deletes); its near-twin on the same
    /// build sat at ~64 % and was NOT the finding. Half is the line between "a file with the ordinary breathing
    /// room a churning table keeps" and "a file more empty than full", and it is also the point at which a
    /// VACUUM FULL rebuild — which copies the LIVE data into a fresh file — costs less disk than the slack it
    /// returns, so the reclaim pays for its own working space.
    ///
    /// <para><b>Why a constant and not a <c>config_alert_settings</c> knob.</b> A knob needs a migration rung,
    /// and the rule is one un-landed rung at a time; V137 is the rung this condition rides on and it added
    /// the columns, not a threshold. The Retention Held tiers are the worked example of the knob being added
    /// later (#3297, V119) once a store had a reason to tune it; this pair follows the same road when one
    /// does. Paired with <see cref="ToastSlackFileFloorBytes"/> so a small dimension is never a finding.</para>
    /// </summary>
    internal const double ToastSlackUtilisationBarPercent = 50.0;

    /// <summary>
    /// The file-size floor under which slack is not reported however low the utilisation (#3783): 10 GiB — the
    /// issue's "10 GB", in the binary unit the tool's byte prose uses. A 2 GB dimension at 30 % is 1.4 GB of
    /// slack, which is real and not worth an ACCESS EXCLUSIVE lock on the store's plan dimension to recover;
    /// the finding this exists for was ~93 GB. Ten is well under the smallest production plan dimension seen
    /// (67 GB) and well over any store a maintenance-window reclaim would not be worth scheduling for. Not a
    /// knob, for <see cref="ToastSlackUtilisationBarPercent"/>'s reason.
    /// </summary>
    internal const long ToastSlackFileFloorBytes = 10L << 30;

    /// <summary>
    /// How long the slack condition waits before re-stating itself while a file stays slack — its OWN daily
    /// interval, the <see cref="StaleMuteRefire"/> reasoning exactly: the fact is a file's utilisation, which
    /// moves on a scale of DAYS (slack accumulates with the delete cycle and is returned only by a VACUUM FULL
    /// the operator schedules), so the shared 5-to-120-minute cooldown would say the same sentence about the
    /// same file every sweep. Daily keeps an INFO reminder livable without a mute, which is what leaves the
    /// mute a real choice; it dominates the cooldown's two-hour ceiling under every setting.
    /// </summary>
    internal static readonly TimeSpan ToastSlackRefire = TimeSpan.FromDays(1);

    /* Store Checkpointer Pressure edge state (#3783). FLEET-level (one store, one checkpointer), a single fixed
       key, STANDING like Store Job Over Cadence: active flag + shared-cooldown re-fire while each new hourly
       interval keeps breaching, one "Store Checkpointer Pressure Recovered" resolution when an interval comes
       back clean. The shared cooldown rather than a daily interval, deliberately: every breaching hour is a NEW
       hour in which a store read or write suffered inside a checkpoint sync of at least the read deadline (#9549), or a
       checkpoint was requested,
       not a restatement of a standing fact. */
    private readonly ConcurrentDictionary<string, bool> _activeCheckpointerPressure = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, DateTime> _lastCheckpointerPressureAlert = new(StringComparer.Ordinal);

    /// <summary>The #3783 checkpointer metric name. A WEBHOOK AUTOMATION KEY like its siblings. Fired with NO
    /// severity override so the declared INFO arm styles it, for <see cref="ToastSlackMetric"/>'s reason: the
    /// two levers are configuration the maintainer weighs, not a page. The value it carries is how many store
    /// operations suffered inside a checkpoint sync of at least <see cref="CheckpointSyncBarMs"/>, against a threshold of one
    /// (#9549). A fire on the requested arm
    /// alone carries the interval's average sync milliseconds PER CHECKPOINT (#4037) against
    /// <see cref="CheckpointSyncBarMs"/>, as attribution.</summary>
    internal const string CheckpointerPressureMetric = "Store Checkpointer Pressure";

    /// <summary>The resolution title when an interval reads clean again. "Recovered" for the classifier.</summary>
    internal const string CheckpointerPressureRecoveredMetric = "Store Checkpointer Pressure Recovered";

    /// <summary>The fixed key for the fleet-level checkpointer edge (not a real server); non-numeric so the
    /// deliverer's #1236 int.TryParse override no-ops on it exactly like <see cref="DiskKey"/>.</summary>
    private const string CheckpointerKey = "checkpointer";

    /// <summary>
    /// The read deadline a checkpoint sync is set against, in milliseconds: 10,000 (#3783, #4037). It is the MCP
    /// host's read deadline and the alert pass's, so a checkpoint whose sync (fsync) phase runs past it is one whose
    /// I/O stall can outlast a read that started inside it: three read kills on a production store in one day all sat
    /// inside sync phases of 25.2 s and 14.0 s.
    ///
    /// <para><b>It is attribution and the floor on the syncs that can carry harm, and breaches nothing (#9549).</b> The
    /// Store Checkpointer Pressure self-alert fires when a store read or a collector store write suffered while a sync of
    /// at least this length ran (a shorter sync cannot cut a read off by itself), or a checkpoint was requested; the
    /// text and <c>get_store_metrics</c> state the interval's average sync per checkpoint
    /// (<c>SyncMs / (timed + requested)</c>, #4037) and its longest single sync (#4823) beside this line to say why
    /// the operation suffered. A sync past it with nothing suffering inside is not a finding: on a store where
    /// PostgreSQL cannot flush early (every <c>*_flush_after</c> setting is 0 and has no effect, as on Windows) a
    /// checkpoint's whole write lands on its fsync, and long syncs are normal there. The requested arm,
    /// <c>checkpoints_requested &gt; 0</c>, has no threshold to tune: one requested checkpoint in an hour is worth a
    /// look, and it is a look, not a verdict, because a requested checkpoint comes from WAL volume reaching
    /// <c>max_wal_size</c>, a base backup, or a <c>CHECKPOINT</c> statement and the counters do not say which
    /// (#4758). Both arms are judged on an interval with no postmaster restart inside it (#3955).
    /// Not a knob, for <see cref="ToastSlackUtilisationBarPercent"/>'s reason.</para>
    /// </summary>
    internal const long CheckpointSyncBarMs = 10_000;

    /// <summary>#2136: the Warning tier's percent-of-cadence threshold, read live through the same
    /// by-reference settings seam as the AG thresholds (the clamp lives on DarlingAlertSettings).
    /// The Critical tier is FIXED at 100: a job outrunning its own cadence compounds refresh lag.</summary>
    private readonly Func<int> _storeJobCadenceWarnPercent;

    /* Availability Group edge state (#991), keyed by a COMPOSITE of serverId + the AG grain — an AG condition
       is per replica (ag + replica) or per database (ag + database + replica), not per server, so one server's
       two lagging databases must track (and recover) independently. Only the alert HISTORY is per server: every
       AG alert fires under the real server_id as its serverKey, so per-server delivery overrides (#1236), mute
       rules and history correlation keep working; the AG grain lives in the alert text. In-memory like every
       sibling condition — the restart replay protection is the deliverer's history-seeded cooldown. */
    private readonly ConcurrentDictionary<string, string> _agReplicaRole = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, string> _agReplicaConnectedState = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, bool> _activeAgSyncBehind = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, DateTime> _lastAgSyncBehindAlert = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, bool> _agDatabaseSuspended = new(StringComparer.Ordinal);

    /* #12342: distributed AG link alert state. Keyed by the LINK (DAG + member AG), no serverId, like the AG state above, so
       the authority can move between the global primary and the forwarder without re-baselining. */
    private readonly ConcurrentDictionary<string, DateTime> _lastDagDisconnectAlert = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, DateTime> _lastDagNotHealthyAlert = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, DateTime> _lastDagLagAlert = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, bool> _activeDagDisconnected = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, bool> _activeDagNotHealthy = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, bool> _activeDagLag = new(StringComparer.Ordinal);

    /// <summary>Which monitored server judges each distributed availability group (#12342), as <c>_agAuthority</c> does for an AG.</summary>
    private readonly ConcurrentDictionary<string, (int ServerId, AgVantage Vantage)> _dagAuthority =
        new(StringComparer.Ordinal);

    internal const string DagLinkDisconnectedMetric = DagAlertPolicy.LinkDisconnectedMetric;
    internal const string DagLinkNotHealthyMetric = DagAlertPolicy.LinkNotHealthyMetric;
    internal const string DagLagMetric = DagAlertPolicy.LagMetric;

    /// <summary>Which monitored server currently judges each Availability Group, and how good its view is
    /// (#1696). Every replica is visible from every node, so a fully-monitored 3-node AG previously reported
    /// one failover THREE times. One server owns each AG; a server with a strictly better vantage takes over
    /// (a secondary yielding to the primary, whose view is the only complete one). Fleet-level, so it is
    /// deliberately NOT dropped by <see cref="Forget"/> the way the per-server state is — see there.</summary>
    private readonly ConcurrentDictionary<string, (int ServerId, AgVantage Vantage)> _agAuthority =
        new(StringComparer.Ordinal);

    /// <summary>How many times each server has been forgotten (#4795); a server never forgotten has no entry and
    /// reads as 0. The store-alert sweep captures it before its first read and hands it to each of its five
    /// judgments (<see cref="GenerationOf"/>), which is how a sweep that was reading when its server was removed is
    /// told from one for the server as it is now: the first would act for a server that is gone, claiming an AG's
    /// authority or sending and stamping state for a later add of the same server to inherit.</summary>
    private readonly ConcurrentDictionary<int, int> _generations = new();

    /// <summary>When "AG Replica Disconnected" last DELIVERED per ag+replica — the #1659 re-fire clock
    /// (V37). Stamped on delivery only, so a decision suppressed by the master switch cannot consume the
    /// window; cleared on reconnect.</summary>
    private readonly ConcurrentDictionary<string, DateTime> _lastAgDisconnectAlert = new(StringComparer.Ordinal);

    /* The AG alert metric names and every pure AG decision now live in the shared
       PerformanceMonitor.Common.AgAlertPolicy, so Lite fires the SAME names off the SAME rules (#1696) — the
       ConnectionAlertPolicy discipline. This evaluator keeps only the edge STATE and the delivery; the
       aliases below just keep the fire sites readable. */
    internal const string AgFailoverMetric = AgAlertPolicy.FailoverMetric;
    internal const string AgReplicaDisconnectedMetric = AgAlertPolicy.ReplicaDisconnectedMetric;
    internal const string AgReplicaReconnectedMetric = AgAlertPolicy.ReplicaReconnectedMetric;
    internal const string AgSyncFellBehindMetric = AgAlertPolicy.SyncFellBehindMetric;
    internal const string AgDatabaseSuspendedMetric = AgAlertPolicy.DatabaseSuspendedMetric;

    /// <summary>
    /// Separates the parts of a composite AG state key. A UNIT SEPARATOR (U+001F) rather than a printable
    /// character because AG / database / replica names are SQL Server identifiers, which may contain any
    /// printable character when delimited — so a printable separator could let two different (ag, database,
    /// replica) triples collide on one key. Never logged or displayed.
    /// </summary>
    private const char AgKeySeparator = '\u001f';


    /* Whether the service has successfully connected to this server at least once THIS process-run. Arms only
       the consecutive-failure arm of collection-stopped (see JudgeCollectionStopped): that arm counts the last
       N STORED runs, which are pre-restart rows until a fresh run lands, so it waits for the first online edge
       the way the connection-lost alert does.

       The staleness arm is not gated on it. Unlike the Dashboard (whose target-side collection_log keeps
       filling regardless of the app), Darling IS the collector, so the service's own downtime makes
       collection_log stale, and a restart after >30 min of downtime would false-alarm "Collection Stopped"
       on a perfectly healthy server before its first fresh collection lands. Skipping the check until the
       server had been seen online avoided that, but it also meant a server that stays down across the
       restart never alerted at all (#4757). Staleness is instead judged from the LATER of the server's last
       success and the moment the service began watching it (_serviceStartUtc), so a healthy server is judged
       from its fresh rows and a down one fires one staleness window after the watch began. */
    private readonly ConcurrentDictionary<string, bool> _hasBeenOnline = new();

    /// <summary>
    /// When this evaluator was built, which is when the service began watching every server it holds no
    /// tombstone for (#4757). The evaluator's state is in memory by design, so a restart moves it.
    /// </summary>
    private readonly DateTime _serviceStartUtc;

    /// <summary>
    /// The moment collection-stopped began watching a server that left the monitored set and came back
    /// (#4757). <see cref="Forget"/> writes <see cref="Unstamped"/>; the next pass for that server replaces it
    /// with that pass's own time. A re-enabled server keeps its <c>server_id</c> and its old
    /// <c>collection_log</c> rows, and without this they would be judged from the service start and page at
    /// once. Absent means the service start. Nothing here is persisted.
    /// </summary>
    private readonly ConcurrentDictionary<string, DateTime> _collectionWatchStart = new();

    /// <summary>The tombstone <see cref="Forget"/> leaves in <see cref="_collectionWatchStart"/>.</summary>
    private static readonly DateTime Unstamped = DateTime.MinValue;

    public DarlingSelfAlertEvaluator(
        IAlertEngineSettings settings,
        IAlertDeliverer deliverer,
        IAlertHistoryStore historyStore,
        Func<AlertMuteContext, bool> isAlertMuted,
        ILogger? logger = null,
        Func<DateTime>? utcNow = null,
        Func<bool>? notifyConnectionChanges = null,
        Func<bool>? notifyConnectionDownAtStartup = null,
        Func<int>? connectionRefireMinutes = null,
        Func<bool>? notifyAgHealth = null,
        Func<int>? agLagAlertSeconds = null,
        Func<long>? agRedoQueueAlertKb = null,
        Func<int>? agDisconnectRefireMinutes = null,
        Func<int>? storeJobCadenceWarnPercent = null,
        Func<double>? retentionHoldWarnRatio = null,
        Func<double>? retentionHoldCriticalRatio = null,
        AlertReadFailureCounter? readFailures = null,
        string? storeName = null,
        ISelfAlertDeliveryStampStore? deliveryStamps = null,
        Func<TimeSpan, CancellationToken, Task>? retryDelay = null,
        Func<IReadOnlyList<WebhookChannelFailureCount>>? webhookChannelFailures = null,
        Func<bool>? agentAlertSetupEnabled = null,
        Func<bool>? backupOverdueEnabled = null,
        Func<bool>? logBackupOverdueEnabled = null,
        Func<bool>? checkDbOverdueEnabled = null,
        Func<DatabaseProtectionGlobalThresholds>? protectionThresholds = null,
        Func<bool>? identityCapacityEnabled = null,
        Func<int>? identityCapacityWarningPercent = null,
        Func<int>? identityCapacityCriticalPercent = null,
        Func<string, string, string?, int, int>? resolveThreshold = null,
        Func<AlertMuteContext, string?>? digestWindowReason = null,
        Func<StoreGrowthSettings>? storeGrowthSettings = null,
        Func<bool>? reportFailureEnabled = null,
        Func<int>? reportFailureLookbackMinutes = null)
    {
        _digestWindowReason = digestWindowReason;
        /* #1119: unsupplied behaves like a store at its shipped defaults: Report Failure off, a 60-minute lookback. */
        _reportFailureEnabled = reportFailureEnabled ?? (() => false);
        _reportFailureLookbackMinutes = reportFailureLookbackMinutes ?? (() => ReportFailureAlert.DefaultLookbackMinutes);
        /* #9000: unsupplied falls back to the V276 column defaults (on, 5 GB for the store, 2 GB for one object). */
        _storeGrowthSettings = storeGrowthSettings ?? (() => new StoreGrowthSettings(true, 5, 2));
        _settings = settings ?? throw new ArgumentNullException(nameof(settings));
        _deliverer = deliverer ?? throw new ArgumentNullException(nameof(deliverer));
        _historyStore = historyStore ?? throw new ArgumentNullException(nameof(historyStore));
        _isAlertMuted = isAlertMuted ?? throw new ArgumentNullException(nameof(isAlertMuted));
        _logger = logger;
        _utcNow = utcNow ?? (() => DateTime.UtcNow);
        _serviceStartUtc = _utcNow();
        _notifyConnectionChanges = notifyConnectionChanges ?? (() => true);
        _notifyConnectionDownAtStartup = notifyConnectionDownAtStartup ?? (() => false);
        _connectionRefireMinutes = connectionRefireMinutes ?? (() => 0);
        /* Unsupplied AG seams fall back to the V35 DDL defaults (master switch on, 5-minute lag, redo queue
           off) so an evaluator built without them behaves like a store at its shipped defaults. */
        _notifyAgHealth = notifyAgHealth ?? (() => true);
        /* #6874: an evaluator built without the seam behaves like a store at its shipped default: the Agent alert setup alert is off. */
        _agentAlertSetupEnabled = agentAlertSetupEnabled ?? (() => false);
        /* #6873: an evaluator built without the seams behaves like a store at its shipped default: the three database protection alerts are off. */
        _backupOverdueEnabled = backupOverdueEnabled ?? (() => false);
        _logBackupOverdueEnabled = logBackupOverdueEnabled ?? (() => false);
        _checkDbOverdueEnabled = checkDbOverdueEnabled ?? (() => false);
        _protectionThresholds = protectionThresholds ?? (() => DatabaseProtectionGlobalThresholds.Default);
        /* #6875: an evaluator built without these seams behaves like a store at its shipped defaults: the Identity Capacity alert is off, its bars are 70 and
           90 percent, and no override applies. */
        _identityCapacityEnabled = identityCapacityEnabled ?? (() => false);
        _identityCapacityWarningPercent = identityCapacityWarningPercent ?? (() => 70);
        _identityCapacityCriticalPercent = identityCapacityCriticalPercent ?? (() => 90);
        _resolveThreshold = resolveThreshold ?? ((_, _, _, global) => global);
        _agLagAlertSeconds = agLagAlertSeconds ?? (() => 300);
        _agRedoQueueAlertKb = agRedoQueueAlertKb ?? (() => 0);
        _agDisconnectRefireMinutes = agDisconnectRefireMinutes ?? (() => 0);
        /* Unsupplied falls back to the shipped default, so an evaluator built without the seam behaves
           like a store at its shipped defaults (the AG-seam discipline). Taken from the constant rather
           than restated (#3060): a literal here is a third copy of the same number that a moved refresh
           grid would leave behind, and this one would fire past the slot silently. */
        _storeJobCadenceWarnPercent =
            storeJobCadenceWarnPercent ?? (() => TimescaleSupport.RefreshSlotPercentOfHourlyCadence);
        /* #3297: unsupplied falls back to the V119 column defaults, so an evaluator built without the seams
           behaves like a store at its shipped defaults — the AG-seam discipline, and taken from the shared
           constants rather than restated for the #3060 reason the cadence fallback above gives. */
        _retentionHoldWarnRatio =
            retentionHoldWarnRatio ?? (() => TimescaleSupport.RetentionHoldWarnRatioDefault);
        _retentionHoldCriticalRatio =
            retentionHoldCriticalRatio ?? (() => TimescaleSupport.RetentionHoldCriticalRatioDefault);
        _readFailures = readFailures;
        /* #3500: unsupplied (or blank) falls back to the shipped constant, so an evaluator built without the
           seam behaves like a store that never opted in — the AG-seam discipline, and the byte-identical
           promise the opt-in stands on. */
        _storeLabel = EffectiveStoreLabel(storeName);
        /* #3580: unsupplied means the two daily documents gate on process memory alone — the pre-#3580
           behavior, and what every test harness that does not care about restarts gets. Production
           passes the store-backed stamps. */
        _deliveryStamps = deliveryStamps;
        /* #3854: the retry pause, injectable for the reason the adapter's is — a pin asserts the seam
           waited AlertPassRetryDelaySeconds as a VALUE rather than by spending two real seconds. Production
           gets Task.Delay, which is what the adapter defaults to as well. */
        _retryDelay = retryDelay ?? Task.Delay;
        /* #4750: unsupplied reads as no channels, the AG-seam discipline — an evaluator built without it
           judges no channel, byte-identical to every build before the family existed. */
        _webhookChannelFailures = webhookChannelFailures ?? (() => Array.Empty<WebhookChannelFailureCount>());
    }

    /// <summary>
    /// The pause between a retried store read's two attempts (#3854), injectable so the seam's pins cost no
    /// wall-clock time. See <see cref="DarlingAlertReadAdapter.ExecuteWithOneRetryAsync{T}(Func{CancellationToken, Task{T}}, string, string, AlertReadFailureCounter, Func{TimeSpan, CancellationToken, Task}, CancellationToken)"/>.
    /// </summary>
    private readonly Func<TimeSpan, CancellationToken, Task> _retryDelay;

    /// <summary>
    /// Runs one of this type's store reads through the alert pass's SHARED retry seam (#3854): on a command
    /// timeout and nothing else, the read is re-asked once, <see cref="DarlingAlertReadAdapter.AlertPassRetryDelaySeconds"/>
    /// later, and the retry is tallied on this evaluator's own <see cref="_readFailures"/>.
    ///
    /// <para><b>The seam is the adapter's, deliberately — one truth, not two.</b> #3848 gave the twelve reads
    /// on <see cref="DarlingAlertReadAdapter"/> a retry; the seven reads this alert pass issues outside that
    /// type — the six below and the worker's latest-CPU read — run on the SAME
    /// <see cref="DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds"/> deadline and are counted on the
    /// same <see cref="AlertReadFailureCounter"/>, so they want the same retry rather than their own. A
    /// second seam here would be a second copy of one decision, free to disagree with the first the moment
    /// either grew an arm — the argument #3848 already makes against fourteen copies inside one file,
    /// applied one scope out. So this forwards to the adapter's static overload and adds nothing but this
    /// type's counter and pause.</para>
    ///
    /// <para><b>What the shared discrimination deliberately excludes</b>, and why these reads want exactly
    /// that: <see cref="DarlingAlertReadAdapter.IsCommandTimeout"/> is true for a
    /// <see cref="TimeoutException"/> anywhere in the chain and for NOTHING else. It is false for a
    /// <see cref="Npgsql.PostgresException"/> at every level — the store's own <c>statement_timeout</c> at
    /// SQLSTATE <c>57014</c> is the backend ANSWERING, and an identical second attempt buys an identical
    /// answer — false for a cancellation through the pass token, because a retry that outlives an orderly
    /// stop while holding a fleet-sweep permit is guaranteed useless, and false for a reset socket or a torn
    /// stream, which are connection faults rather than a read taking too long and which this pass's count
    /// should keep saying out loud. The population the retry is FOR is this store's own write bands: a
    /// Collection Signals or Agent Status read that crosses ten seconds inside a checkpoint fsync tail or a
    /// compression band, which used to skip one cycle unretried.</para>
    ///
    /// <para>Every read below is a thin non-async forwarder over a private <c>…CoreAsync</c> sibling holding
    /// its body verbatim, the shape <c>EveryStoreReadOnTheEvaluator_GoesOutThroughTheSeam</c> derives from
    /// source — so an eighth read written in the old shape reds on the day it is written rather than
    /// shipping unretried and silently blind.</para>
    /// </summary>
    /// <param name="serverId">
    /// The server whose bucket a retry lands in, keyed exactly as <see cref="Key(int)"/> spells it for this
    /// type's failure counts, so one read cannot carry two spellings across the two figures.
    /// </param>
    private Task<T> ReadWithOneRetryAsync<T>(
        Func<CancellationToken, Task<T>> read, int serverId, string readName, CancellationToken passToken)
        => DarlingAlertReadAdapter.ExecuteWithOneRetryAsync(
            read, Key(serverId), readName, _readFailures, _retryDelay, passToken);

    /// <summary>
    /// Where the two daily documents' DELIVERED-TODAY stamps live across restarts (#3580), or null when the
    /// process-memory gate is the only gate. See <see cref="CollectorCostDigestInterval"/> for the arc.
    /// </summary>
    private readonly ISelfAlertDeliveryStampStore? _deliveryStamps;

    /// <summary>
    /// Where a SWALLOWED self-alert store read is counted (#3013), or null when nothing is counting.
    /// Only the conditions that READ the store here increment it; the fleet-scoped conditions are handed
    /// their evidence as parameters, so their reads are counted at their own sites in
    /// <c>DarlingWorker</c> — see the exemption notes at each catch.
    /// </summary>
    private readonly AlertReadFailureCounter? _readFailures;

    private enum ConnectionState
    {
        /* Never yet observed — the baseline. Unknown→online/offline never fires (mirrors the
           Dashboard's "skip the first check" so a server that is simply down at startup does not
           page; only a transition FROM a known state does). */
        Unknown,
        Online,
        Offline
    }

    /* ---------------- store-polled self-alerts (collection-stopped + capture-down) ---------------- */

    /// <summary>
    /// Evaluates the store-polled self-alerts for one server from its <c>collection_log</c>. Gated on the
    /// master alerts switch (mirrors the engine's early return). Collection-stopped runs for EVERY server
    /// whether or not it is currently connected (an unreachable server has stopped collecting — that is
    /// exactly the case to catch); capture-down runs only for a connected server (its XE collectors only
    /// run then). Failure-isolated per condition so a bad store read never breaks the loop.
    /// </summary>
    /// <param name="captureSessions">#8528: what the service's own ensure of the capture sessions found on this server, judged beside
    /// the store's newest rows by <see cref="ApplyCaptureDownAsync"/>. Null is an empty report.</param>
    /// <param name="captureSessionsAfterRead">#8528: the same report, taken again once the capture read has returned. The first
    /// is taken before this pass's reads, and a run can set a hold and write its row while they are in flight; a capture that
    /// either report holds is held (<see cref="HeldByEither"/>). Null takes the first report alone.</param>
    public async Task EvaluateStoreAlertsAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, bool connected, CancellationToken cancellationToken,
        CollectorTargetEngine engine = CollectorTargetEngine.SqlServer,
        CaptureSessionEnsureReport? captureSessions = null,
        Func<CaptureSessionEnsureReport>? captureSessionsAfterRead = null)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        /* #3013: this server's second alert pass of the sweep, counted after the master-switch return so a
           pass that never looked at the store is not in the denominator. */
        _readFailures?.RecordPass(Key(serverId));

        /* #4795: the server's generation, read before the first await and handed to all five judgments below
           (collection stopped, capture down, agent not running and the two AG evaluations). A removal lands on
           another thread while a read is pending, and a judgment that resumed after it would act for a server
           that is gone: the AG pair would claim the group's authority, which no surviving node with the same
           view could then take back, and the other three would send for it and leave the standing-alert flags
           and cooldown stamps Forget just dropped, for a later add of the same server to inherit (its
           server_id is a hash of its storage name, so it comes back under the same id). */
        var generation = GenerationOf(serverId);

        /* Collection-stopped is judged on every pass, whether or not the service has seen this server online
           this run (#4757): JudgeCollectionStopped measures staleness from the later of the last success and
           the moment the service began watching, so pre-restart / pre-re-add rows cannot false-alarm before
           the first fresh collection lands, and a server that stays down across a restart still fires. */
        var collectionReadClock = Stopwatch.StartNew();
        try
        {
            /* #2107: store-backed window/threshold (clamped on read); the constants remain
               only as the shipped defaults. */
            var (lastSuccess, recentRuns, recentSuccess) =
                await ReadCollectionSignalsAsync(postgres, serverId, _settings.CollectionFailureThreshold, cancellationToken);
            collectionReadClock.Restart();
            bool stopped = JudgeCollectionStopped(serverId, lastSuccess, recentRuns, recentSuccess, out var reason);
            await ApplyCollectionStoppedAsync(serverId, serverName, stopped, reason, cancellationToken, sweepGeneration: generation);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "[{Server}] Collection-health self-alert failed after {ElapsedMs} ms: {Message}", serverName, collectionReadClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(Key(serverId), CollectionSignalsReadName, collectionReadClock.ElapsedMilliseconds);
        }

        if (!connected)
        {
            return;
        }

        var captureReadClock = Stopwatch.StartNew();
        try
        {
            /* #6042: the three capture-down collectors are SQL Server Extended Events collectors that a
               PostgreSQL target never writes, so the read can only ever answer "none" - and it probes every
               collection_log chunk to say so. Apply the empty answer (which reads no store) instead. */
            var missing = engine == CollectorTargetEngine.PostgreSql
                ? (IReadOnlyList<string>)Array.Empty<string>()
                : await (CaptureDownReadOverride ?? ReadMissingCaptureSessionsAsync)(postgres, serverId, cancellationToken);
            captureReadClock.Restart();
            /* #6912: a capture whose collector does not run on this server's engine writes no new row, so its last
               SESSION_MISSING row stays the newest forever. Drop those. The engine facts are read only when the
               read named a capture, so the common empty answer costs nothing. */
            IReadOnlyList<string> notRunOnEngine = Array.Empty<string>();
            if (missing.Count > 0)
            {
                /* A failed engine read makes no claim, as DarlingGatedCollectorRows.ReadEngineGateAsync and
                   FleetEngineGatedCollectors.ReadAsync do: the unknown edition gates nothing, so the pre-#6912 answer
                   stands. Letting it reach the catch below would silence Capture Down for the pass, in the very store
                   episode where the alert matters. The adapter has already recorded the failure. */
                (int EngineEdition, string? EngineKind, AwsRdsKind AwsRdsKind) facts;
                try
                {
                    facts = await ReadCaptureDownEngineFactsAsync(postgres, serverId, cancellationToken);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    _logger?.LogWarning("[{Server}] Capture-down engine facts read failed, so no capture is dropped as not run on the engine: {Message}", serverName, ex.Message);
                    facts = (CollectorEngineCapability.UnknownEngineEdition, null, AwsRdsKind.None);
                }

                (missing, notRunOnEngine) = SplitCapturesByEngine(serverName, missing, facts.EngineEdition, facts.EngineKind, facts.AwsRdsKind);
            }

            captureReadClock.Restart();
            captureSessions = HeldByEither(captureSessions, captureSessionsAfterRead?.Invoke());
            await ApplyCaptureDownAsync(serverId, serverName, missing, notRunOnEngine, cancellationToken, sweepGeneration: generation, ensure: captureSessions);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "[{Server}] Capture-down self-alert failed after {ElapsedMs} ms: {Message}", serverName, captureReadClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(Key(serverId), MissingCaptureSessionsReadName, captureReadClock.ElapsedMilliseconds);
        }

        var agentReadClock = Stopwatch.StartNew();
        try
        {
            /* Agent Not Running (#1433 Phase 2): the collected agent_status snapshot says the target's SQL
               Agent service is stopped. Only a FRESH reading judges — a stale row (collection lagging) yields
               null, so the collection-stopped alert owns staleness and this never false-alarms on old data. */
            var (agentCollectionTimeUtc, agentRunning) = await ReadLatestAgentStatusAsync(postgres, serverId, cancellationToken);
            agentReadClock.Restart();
            bool? freshRunning = agentRunning.HasValue
                && agentCollectionTimeUtc.HasValue
                && _utcNow() - agentCollectionTimeUtc.Value < SettingsStaleWindow
                    ? agentRunning
                    : null;

            /* Capability gate: only a server that has been seen RUNNING Agent can report it stopped. The current
               reading is itself the cheapest possible evidence, so a running Agent short-circuits the probe;
               otherwise ask the collected history once and memoize the positive. */
            var agentKey = Key(serverId);
            if (freshRunning == true)
            {
                _agentEverSeenRunning[agentKey] = true;
            }

            if (!_agentEverSeenRunning.TryGetValue(agentKey, out var everRan) || !everRan)
            {
                everRan = await HasAgentEverBeenSeenRunningAsync(postgres, serverId, cancellationToken);
                agentReadClock.Restart();
                if (everRan)
                {
                    _agentEverSeenRunning[agentKey] = true;
                }
            }

            await ApplyAgentNotRunningAsync(serverId, serverName, freshRunning, everRan, cancellationToken, sweepGeneration: generation);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "[{Server}] Agent-not-running self-alert failed after {ElapsedMs} ms: {Message}", serverName, agentReadClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(Key(serverId), AgentStatusReadName, agentReadClock.ElapsedMilliseconds);
        }

        /* Agent Alert Gaps (#6874): off by default, so a fleet that never turned it on pays no read here. The collector only
           writes rows on SQL Server (not Azure SQL Database, Managed Instance or Amazon RDS), so on those a server has no capture
           and nothing is judged. */
        if (_agentAlertSetupEnabled())
        {
            var agentAlertReadClock = Stopwatch.StartNew();
            try
            {
                var read = await ReadAgentAlertSetupAsync(postgres, serverId, cancellationToken);
                agentAlertReadClock.Restart();
                /* #11361: the Severe Error alert covers severities 20 and up and errors 823 and 824 while it would page for this server. The
                   one resolver the other surfaces use, so the alert and the card agree. A capture-less pass judges nothing, so it asks nothing. */
                var severeCoverage = read is not null
                    && await SevereErrorCoverage.IsCoveredAsync(postgres, serverId, _utcNow(), DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds, cancellationToken);
                agentAlertReadClock.Restart();
                await ApplyAgentAlertSetupAsync(serverId, serverName, read, cancellationToken, sweepGeneration: generation, severeErrorCoverage: severeCoverage);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                _logger?.LogError(ex, "[{Server}] Agent-alert-setup self-alert failed after {ElapsedMs} ms: {Message}", serverName, agentAlertReadClock.ElapsedMilliseconds, ex.Message);
                _readFailures?.RecordReadFailure(Key(serverId), AgentAlertSetupReadName, agentAlertReadClock.ElapsedMilliseconds);
            }
        }

        /* Backup Overdue, Log Backup Overdue and CHECKDB Overdue (#6873): off by default, so a fleet that never turned one on pays no read here.
           One read of the newest database_protection capture serves all three. */
        if (_backupOverdueEnabled() || _logBackupOverdueEnabled() || _checkDbOverdueEnabled())
        {
            var protectionReadClock = Stopwatch.StartNew();
            try
            {
                var read = await ReadDatabaseProtectionAsync(postgres, serverId, cancellationToken);
                protectionReadClock.Restart();
                await ApplyDatabaseProtectionAsync(serverId, serverName, read, cancellationToken, sweepGeneration: generation);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                _logger?.LogError(ex, "[{Server}] Database-protection self-alert failed after {ElapsedMs} ms: {Message}", serverName, protectionReadClock.ElapsedMilliseconds, ex.Message);
                _readFailures?.RecordReadFailure(Key(serverId), DatabaseProtectionReadName, protectionReadClock.ElapsedMilliseconds);
            }
        }

        /* Identity Capacity (#6875): off by default, so a fleet that never turned it on pays no read here. A server with no scan in the window
           (the collector has not run, or has not reached any database) is judged on nothing: it neither fires nor clears. A PostgreSQL target
           never writes this table (the collector is SQL Server only), so it pays no read. */
        if (_identityCapacityEnabled() && engine != CollectorTargetEngine.PostgreSql)
        {
            var identityReadClock = Stopwatch.StartNew();
            try
            {
                var read = await ReadIdentityCapacityAsync(postgres, serverId, cancellationToken);
                identityReadClock.Restart();
                await ApplyIdentityCapacityAsync(serverId, serverName, read, cancellationToken, sweepGeneration: generation);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                _logger?.LogError(ex, "[{Server}] Identity-capacity self-alert failed after {ElapsedMs} ms: {Message}", serverName, identityReadClock.ElapsedMilliseconds, ex.Message);
                _readFailures?.RecordReadFailure(Key(serverId), IdentityCapacityReadName, identityReadClock.ElapsedMilliseconds);
            }
        }

        /* Report Failure (#1119): off by default, so a fleet that never turned it on pays no read here. Only a SQL Server target that holds a report
           server catalog writes rows (the ssrs_execution_log collector ships off too), so a server with none reads nothing and fires nothing. */
        if (_reportFailureEnabled() && engine != CollectorTargetEngine.PostgreSql)
        {
            var reportReadClock = Stopwatch.StartNew();
            try
            {
                await CheckReportFailuresAsync(postgres, serverId, serverName, cancellationToken, sweepGeneration: generation);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                _logger?.LogError(ex, "[{Server}] Report-failure self-alert failed after {ElapsedMs} ms: {Message}", serverName, reportReadClock.ElapsedMilliseconds, ex.Message);
                _readFailures?.RecordReadFailure(Key(serverId), ReportFailureReadName, reportReadClock.ElapsedMilliseconds);
            }
        }
        else
        {
            /* Off: when it is turned on again it starts from the lookback, not from where it stopped. */
            ForgetReportFailureMark(Key(serverId));
        }

        /* Availability Group health (#991). Skipped entirely when the master AG switch is off, so a fleet that
           runs no AGs — the common case — pays NOTHING for this on the per-server sweep: the read below is the
           only work, and it does not happen. Like agent_status, only a FRESH snapshot judges; a stale one (the
           collector lagging, or an AG that stopped existing so the collector now writes zero rows) yields no
           signal, and the collection-stopped alert owns staleness. */
        if (_notifyAgHealth())
        {
            var agReadClock = Stopwatch.StartNew();
            try
            {
                /* Each grain is gated on its OWN snapshot time: the two AG collectors are scheduled
                   independently, so one being disabled or broken must not let the other's fresh timestamp
                   vouch for its stale rows. */
                var (replicaTimeUtc, replicas) =
                    await ReadLatestAgReplicaStatesAsync(postgres, serverId, cancellationToken);
                agReadClock.Restart();
                if (IsFresh(replicaTimeUtc))
                {
                    await ApplyAgReplicaHealthAsync(serverId, serverName, replicas, cancellationToken, sweepGeneration: generation);
                    agReadClock.Restart();
                }

                var (databaseTimeUtc, databases) =
                    await ReadLatestAgDatabaseReplicaStatesAsync(postgres, serverId, cancellationToken);
                agReadClock.Restart();
                if (IsFresh(databaseTimeUtc))
                {
                    await ApplyAgDatabaseHealthAsync(serverId, serverName, databases, cancellationToken, sweepGeneration: generation);
                    agReadClock.Restart();
                }

                /* #12342: the distributed AG link grains, each gated on its OWN snapshot time as the two AG grains are. A server with
                   no distributed group has no rows, so the common case costs two empty reads. */
                var (linkTimeUtc, links) = await ReadLatestDagLinkStatesAsync(postgres, serverId, cancellationToken);
                agReadClock.Restart();
                if (IsFresh(linkTimeUtc))
                {
                    await ApplyDagLinkHealthAsync(serverId, serverName, links, cancellationToken, sweepGeneration: generation);
                    agReadClock.Restart();
                }

                var (dagDatabaseTimeUtc, dagDatabases) = await ReadLatestDagDatabaseStatesAsync(postgres, serverId, cancellationToken);
                agReadClock.Restart();
                if (IsFresh(dagDatabaseTimeUtc))
                {
                    await ApplyDagLagAsync(serverId, serverName, dagDatabases, cancellationToken, sweepGeneration: generation);
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                _logger?.LogError(ex, "[{Server}] Availability-Group self-alert failed after {ElapsedMs} ms: {Message}", serverName, agReadClock.ElapsedMilliseconds, ex.Message);
                _readFailures?.RecordReadFailure(Key(serverId), AgStateReadName, agReadClock.ElapsedMilliseconds);
            }
        }

        /* A snapshot only judges while it is fresh; a missing one (no AGs, or the collector has never run) and
           a stale one are both "no signal", exactly as agent_status is treated above. */
        bool IsFresh(DateTime? snapshotUtc) =>
            snapshotUtc.HasValue && _utcNow() - snapshotUtc.Value < SettingsStaleWindow;
    }

    /// <summary>#2107: the staleness window the sweep actually uses — store-backed, clamped on
    /// read; <see cref="StaleWindow"/> remains only as the shipped default.</summary>
    private TimeSpan SettingsStaleWindow => TimeSpan.FromMinutes(_settings.CollectionStaleMinutes);

    /// <summary>
    /// Pure collection-stopped decision from the three store signals — no I/O, so it pins directly.
    /// A NEVER-succeeded server (<paramref name="lastSuccessUtc"/> null) is deliberately NOT flagged by
    /// the staleness backstop: a freshly-added or never-connected server must not be misread as "stopped"
    /// (the connection-lost alert covers that). It IS flagged by the consecutive-failure path if it has
    /// actually run and failed N times.
    /// </summary>
    internal static bool IsCollectionStopped(
        DateTime? lastSuccessUtc, int recentRunCount, int recentSuccessCount, DateTime nowUtc, out string reason)
        => IsCollectionStopped(lastSuccessUtc, recentRunCount, recentSuccessCount, nowUtc, StaleWindow, ConsecutiveFailureThreshold, out reason);

    /// <summary>#2107: the configurable form — the sweep passes the store-backed window and
    /// threshold; the constant overload keeps the shipped defaults for the tests pinning them.</summary>
    internal static bool IsCollectionStopped(
        DateTime? lastSuccessUtc, int recentRunCount, int recentSuccessCount, DateTime nowUtc,
        TimeSpan staleWindow, int consecutiveFailureThreshold, out string reason,
        DateTime? reportedLastSuccessUtc = null)
    {
        /* Fast path: the most-recent N runs all failed. */
        if (recentRunCount >= consecutiveFailureThreshold && recentSuccessCount == 0)
        {
            reason = $"The last {recentRunCount.ToString(CultureInfo.InvariantCulture)} collector runs all failed. No data is landing.";
            return true;
        }

        /* Backstop: a server that HAS collected before but hasn't succeeded within the staleness window. */
        if (lastSuccessUtc.HasValue && nowUtc - lastSuccessUtc.Value >= staleWindow)
        {
            /* The firing basis (lastSuccessUtc) may be the service's watch start rather than the store's last
               success (#4757); the TEXT counts from the store's own last success when the caller has one, so a
               restart does not reset "how long" to zero for a server that has been dark for days (#5489). */
            var silent = nowUtc - (reportedLastSuccessUtc ?? lastSuccessUtc.Value);
            reason = $"No successful collection in {FormatSilence(silent)}. The collectors are failing or the server is unreachable.";
            return true;
        }

        reason = "";
        return false;
    }

    /// <summary>
    /// How long a server has gone without a successful collection, as the Collection Stopped text says it:
    /// minutes up to two hours ("47 minutes"), whole hours up to two days ("5 hours"), then days with the
    /// leftover hours ("12 days", "12 days 3 hours"). A 12-day gap used to read "17805 minutes".
    /// </summary>
    internal static string FormatSilence(TimeSpan silent)
    {
        if (silent < TimeSpan.Zero)
        {
            silent = TimeSpan.Zero;
        }

        static string Unit(long n, string one) =>
            n.ToString(CultureInfo.InvariantCulture) + " " + one + (n == 1 ? "" : "s");

        if (silent < TimeSpan.FromHours(2))
        {
            return Unit((long)silent.TotalMinutes, "minute");
        }

        if (silent < TimeSpan.FromDays(2))
        {
            return Unit((long)silent.TotalHours, "hour");
        }

        var days = (long)silent.TotalDays;
        var hours = silent.Hours;
        return hours == 0 ? Unit(days, "day") : Unit(days, "day") + " " + Unit(hours, "hour");
    }

    /// <summary>
    /// The collection-stopped decision for one server as the SERVICE sees it (#4757): the pure
    /// <see cref="IsCollectionStopped(DateTime?, int, int, DateTime, TimeSpan, int, out string)"/> rule, fed
    /// the store-backed window and threshold and a staleness basis the service's own downtime cannot spoil.
    /// <para>Darling IS the collector, so <c>collection_log</c> goes stale whenever the service is down. The
    /// staleness basis is therefore the LATER of the server's last success and the moment the service began
    /// watching it (the service start, or the first pass after <see cref="Forget"/>). A healthy server is
    /// judged from its fresh rows and stays silent at startup; a server that stays down across a restart
    /// reads as "no success since the watch began" and fires once the window has passed. A NEVER-succeeded
    /// server (null) stays null, so the documented rule that the staleness backstop does not flag it holds.</para>
    /// <para>The consecutive-failure arm counts the last N STORED runs, which are pre-restart rows until a
    /// fresh run lands, so it stays behind the first successful connect (its threshold is
    /// <see cref="int.MaxValue"/> until then) — a stored failure streak must not page at the first pass,
    /// including on a re-enable.</para>
    /// </summary>
    internal bool JudgeCollectionStopped(
        int serverId, DateTime? lastSuccessUtc, int recentRunCount, int recentSuccessCount, out string reason)
    {
        var key = Key(serverId);
        var now = _utcNow();
        var watchStart = WatchStartFor(key, now);

        var staleBasis = lastSuccessUtc.HasValue && lastSuccessUtc.Value < watchStart
            ? watchStart
            : lastSuccessUtc;
        var failureThreshold = _hasBeenOnline.ContainsKey(key)
            ? _settings.CollectionFailureThreshold
            : int.MaxValue;

        return IsCollectionStopped(
            staleBasis, recentRunCount, recentSuccessCount, now, SettingsStaleWindow, failureThreshold, out reason,
            reportedLastSuccessUtc: lastSuccessUtc);
    }

    /// <summary>
    /// When collection-stopped began watching this server: the service start, unless <see cref="Forget"/>
    /// left a tombstone, in which case this call (the first pass since) stamps <paramref name="now"/> and every
    /// later call returns it.
    /// </summary>
    private DateTime WatchStartFor(string key, DateTime now)
    {
        if (!_collectionWatchStart.TryGetValue(key, out var stamped))
        {
            return _serviceStartUtc;
        }

        return stamped != Unstamped
            ? stamped
            : _collectionWatchStart.AddOrUpdate(key, now, (_, current) => current == Unstamped ? now : current);
    }

    /// <summary>
    /// Edge-applies the collection-stopped decision (mirrors the Dashboard's
    /// <c>_activeCollectionStoppedAlert</c>/<c>_lastCollectionStoppedAlert</c>): a state alert (#5489). It fires
    /// once on entry, repeats only when <c>connection_refire_minutes</c> is above 0 (every that many minutes) or
    /// to send again an alert no channel took (#4795), and writes ONE "Collection Resumed" history row on
    /// recovery. Testable directly with a recording deliverer + a controllable clock.
    /// </summary>
    /// <param name="sweepGeneration">#4795: the <see cref="GenerationOf"/> the sweep captured before it started
    /// reading. When it is given and the server has been forgotten since, the reading belongs to a server that is
    /// gone, so this judges nothing: it sends nothing and leaves no standing-alert flag or cooldown stamp for a
    /// later add of the same server to inherit. Null (the default) evaluates whatever it is handed.</param>
    internal async Task ApplyCollectionStoppedAsync(
        int serverId, string serverName, bool stopped, string reason, CancellationToken cancellationToken,
        int? sweepGeneration = null)
    {
        /* #4795: before any state is read or written and before any send; see the parameter. */
        if (IsStaleSweep(serverId, sweepGeneration))
        {
            return;
        }

        var key = Key(serverId);
        var now = _utcNow();

        if (stopped)
        {
            /* #5489: a state alert, decided by the same shared policy "Server Unreachable" uses. A server never
               seen stopped counts as running, so the first stopped sweep (also the first one after a restart,
               which loses this in-memory state) is the entry and sends ONE alert. While the outage stands it
               repeats only when connection_refire_minutes > 0 and that interval passed, or to send again an
               alert that reached no channel (#4795). It no longer repeats every cooldown. */
            /* #7068: an open "Collection Stopped" fire in the history is this outage, announced before the restart: it counts
               as already standing, and only the repeat interval can announce it again. */
            if (await SeedStandingStateAsync(_lastCollectionStoppedAlert, key, key, key, "Collection Stopped", cancellationToken))
            {
                _activeCollectionStopped[key] = true;
            }

            var wasStopped = _activeCollectionStopped.TryGetValue(key, out var standing) && standing;
            _activeCollectionStopped[key] = true;
            var refire = _connectionRefireMinutes();
            var decision = ConnectionAlertPolicy.Decide(
                previousOnline: !wasStopped,
                online: false,
                alertWhenAlreadyDownAtFirstSight: false,
                refireInterval: refire > 0 ? TimeSpan.FromMinutes(refire) : null,
                /* #4732: a stamp ahead of the clock (it stepped back) is replaced by this reading. */
                lastDownAlertUtc: LastFiredStamp.TryGet(_lastCollectionStoppedAlert, key, now, out var lastStopped)
                    ? lastStopped : null,
                nowUtc: now,
                retryDueUtc: _collectionStoppedRetries.DueUtc(key, now));
            if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
            {
                _lastCollectionStoppedAlert[key] = now;
                var repeatNote = decision == ConnectionAlertDecision.Lost
                    ? string.Empty
                    : refire > 0
                        ? $"Still stopped (re-alerting every {refire} min). "
                        : "Still stopped (the previous alert reached no channel, so it is sent again). ";
                var delivery = await FireAsync(
                    key, serverName, "Collection Stopped", reason, "collecting",
                    detail: repeatNote + reason + " A headless service has no dashboard to watch, so this is the primary " +
                        "signal that a server's data has gone stale. Check the service log and the server's " +
                        "reachability, credentials, and collector permissions.",
                    severity: AlertSeverityLevel.Critical,
                    shortMessage: reason,
                    /* #1881: a prose diagnosis, not a measurement — and the two branches' sentences lead
                       with different units (a run count, or minutes). See AlertMetricClassifier.IsStateOnly. */
                    numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                    cancellationToken);
                /* #4795: the server was forgotten while this was sending; Forget cleared the stamp and the
                   retry, so writing the answer now would hand them to the next registration. */
                if (IsStaleSweep(serverId, sweepGeneration))
                {
                    return;
                }

                /* #4795: every channel failed -> due again after the failed-send back-off (a minute, doubling,
                   never more than the shared cooldown), with re-fire off too. Any other answer clears it. */
                NoteRetrySend(_collectionStoppedRetries, key, "Collection Stopped", delivery);
            }
        }
        else if (SawStateClear("Collection Stopped", key) && _activeCollectionStopped.TryRemove(key, out var was) && was)
        {
            /* #5489: the outage is over; the next one is a new entry with its own alert. */
            _lastCollectionStoppedAlert.TryRemove(key, out _);
            _collectionStoppedRetries.Clear(key);
            await RecordResolutionAsync(new AlertResolution(
                key, serverName, "Collection Stopped",
                "Collection Resumed", $"{serverName}: Data collection is running again"), cancellationToken);
        }
    }

    /// <summary>
    /// Edge-applies capture-down (mirrors the Dashboard's <c>_activeCaptureDownAlert</c>): gated on
    /// blocking OR deadlock alerts being enabled (the alerts this protects — if the operator wants those,
    /// they need to know when the data feeding them stops existing). A state alert (#5493): fire once on entry,
    /// repeat only per <c>connection_refire_minutes</c> (or to send again an alert no channel took), write ONE
    /// "Capture Restored" row on recovery.
    /// </summary>
    /// <param name="sweepGeneration">#4795: as on <see cref="ApplyCollectionStoppedAsync"/>: given and out of date,
    /// this judges nothing, sends nothing and leaves no standing-alert flag or cooldown stamp behind.</param>
    /// <param name="ensure">#8528: what the service's own ensure of the capture sessions found on this server. A capture whose session
    /// the ensure started, and whose collector has not read since, has a SESSION_MISSING row from before the start: it is neither down
    /// nor restored until the read says which, so it is held out of both verdicts, and so is one whose ensure failed with a transient
    /// error, until its retry has run. A capture whose collector is turned off is not judged at all. A capture the ensure could not
    /// start fires on this sweep as ever, and the detail says what the service found and quotes the server. Null is an empty report.</param>
    internal async Task ApplyCaptureDownAsync(
        int serverId, string serverName, IReadOnlyList<string> missing, IReadOnlyList<string> notRunOnEngine, CancellationToken cancellationToken,
        int? sweepGeneration = null, CaptureSessionEnsureReport? ensure = null)
    {
        /* #4795: before any state is read or written and before any send. */
        if (IsStaleSweep(serverId, sweepGeneration))
        {
            return;
        }

        if (!_settings.BlockingEnabled && !_settings.DeadlockEnabled)
        {
            return;
        }

        var key = Key(serverId);
        var now = _utcNow();
        ensure ??= CaptureSessionEnsureReport.Empty;

        /* #8528: a capture whose collector is turned off writes no new row, so its last SESSION_MISSING row is not a reading of now: it
           is judged neither as down nor as awaiting a read. Of the rest, a capture whose newest row is SESSION_MISSING but whose session
           the service started since with no read yet, or whose ensure failed transiently and awaits its retry, is held. */
        var (down, awaitingRead) = SplitCapturesAwaitingRead(CapturesBeingCollected(missing, ensure), ensure);
        missing = down;

        if (missing.Count > 0)
        {
            /* #7068: the first sweep of this process that finds a capture down. The stamp below is in memory, so a restart in the
               middle of a standing condition read it as a new entry and announced it again (a fresh history row and trigger
               line every start). An open Capture Down fire row (no Capture Restored or Capture Cleared newer) is that same
               condition: its time becomes the stamp, and the alert repeats only per connection_refire_minutes as it would
               have without the restart. A failed read, or a clear this process already saw, seeds nothing. */
            if (_captureDownSeedDone.TryAdd(key, true) && !_activeCaptureDown.ContainsKey(key))
            {
                var seedClock = Stopwatch.StartNew();
                try
                {
                    var standing = await _historyStore.GetOpenFireAsync(
                        key, CaptureDownMetric, PerformanceMonitor.Darling.Storage.AlertClosingTitles.CaptureDown, null, _serviceStartUtc);
                    if (standing is not null)
                    {
                        _lastCaptureDownAlert[key] = standing.FireAtUtc;
                    }
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    _captureDownSeedDone.TryRemove(key, out _);
                    _logger?.LogWarning("Could not read the open Capture Down incident from alert history for server {ServerId} after {ElapsedMs} ms; a standing capture-down may be announced again after this restart: {Message}", serverId, seedClock.ElapsedMilliseconds, ex.Message);
                    _readFailures?.RecordReadFailure(Key(serverId), "capture-down standing seed self-alert", seedClock.ElapsedMilliseconds);
                }
            }

            _activeCaptureDown[key] = true;
            var list = string.Join(" and ", missing);
            _lastCaptureDownList[key] = list;
            /* #5493: a state alert, the same policy as "Collection Stopped" (#5489): one alert on entry, a repeat
               only per connection_refire_minutes, a send again only for an alert no channel took (#4795). */
            var decision = DecideStateAlert(_lastCaptureDownAlert, key, CaptureDownMetric, key, now, out var refire);
            if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
            {
                _lastCaptureDownAlert[key] = now;
                var delivery = await FireAsync(
                    key, serverName, CaptureDownMetric, list, "session running",
                    detail: StateRepeatNote(decision, refire) + $"The {list} Extended Events {(missing.Count == 1 ? "session is" : "sessions are")} missing. " +
                        CaptureDownCause(missing, ensure) + " " + CaptureDownConsequence(missing),
                    severity: AlertSeverityLevel.Critical,
                    shortMessage: $"{list} capture is not running. XE {(missing.Count == 1 ? "session" : "sessions")} missing",
                    /* Which capture is missing ("Blocking and Deadlock") against "session running". */
                    numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                    cancellationToken);
                /* #4795: the server was forgotten while this was sending; Forget cleared the stamp and the retry. */
                if (IsStaleSweep(serverId, sweepGeneration))
                {
                    return;
                }

                NoteStateSend(CaptureDownMetric, key, delivery);
            }
        }
        else if (awaitingRead.Count > 0)
        {
            /* #8528: every capture the read named has a session the service started since its newest row and no read yet, or an ensure
               that failed transiently and awaits its retry. The verdict
               waits for the collector's next row: nothing fires, nothing is seeded, and an active Capture Down neither repeats nor writes
               its Capture Restored until the read says the session took (or did not). Debug, because the pass says it again every 30 s
               until that row lands; the ensure's own "Started ... XE session" line is the one Information record of the start. */
            _logger?.LogDebug(
                "[{Server}] The {Captures} capture session{Plural} started by the service, or its check did not complete, after the newest SESSION_MISSING run; Capture Down waits for the collector's next read or the service's next check",
                serverName, string.Join(" and ", awaitingRead), awaitingRead.Count == 1 ? " was" : "s were");
        }
        else if (_activeCaptureDown.ContainsKey(key)
            && _lastCaptureDownList.TryGetValue(key, out var standing)
            && CapturesNotReadSince(standing, ensure) is { Count: > 0 } notRead)
        {
            /* #8528: a capture that was down has left the read on a row that did not read its session: the read failed, yielded,
               was skipped or was abandoned. Nothing is known about the session, so the alert stands as it is, with no closing row
               and no repeat, until a row that read the session says whether it is running. */
            _logger?.LogDebug(
                "[{Server}] The newest {Captures} capture run did not read its session; Capture Down stays open until a run that does",
                serverName, string.Join(" and ", notRead));
        }
        else if (_captureDownSeedDone.TryAdd(key, true) && !_activeCaptureDown.ContainsKey(key))
        {
            /* #7068: this process saw the captures running before it ever saw one down; an open fire row left in the history is not
               this condition's (nothing wrote its Capture Restored while the service was down). */
        }
        else if (_activeCaptureDown.TryRemove(key, out var was) && was)
        {
            EndStateAlert(_lastCaptureDownAlert, key, CaptureDownMetric, key);
            _lastCaptureDownList.TryRemove(key, out var wasDown);
            if (notRunOnEngine is { Count: > 0 })
            {
                /* #6912: the session did not come back. What was down does not run on this server's engine, so
                   "restored" would be false: this one is a clear, not a recovery. */
                await RecordResolutionAsync(new AlertResolution(
                    key, serverName, CaptureDownMetric,
                    "Capture Cleared",
                    $"{serverName}: The {string.Join(" and ", notRunOnEngine)} capture does not run on this server's engine, so it is no longer expected"), cancellationToken);
            }
            else if (CaptureDownClearedNotRestored(wasDown, ensure) is { } cleared)
            {
                /* #8528: a capture left the read without its session coming back: its collector's newest row is the PERMISSIONS of a
                   create the server refused, or its collector is turned off. "Restored" would be false for it. */
                await RecordResolutionAsync(new AlertResolution(
                    key, serverName, CaptureDownMetric,
                    "Capture Cleared", $"{serverName}: {cleared}"), cancellationToken);
            }
            else
            {
                await RecordResolutionAsync(new AlertResolution(
                    key, serverName, CaptureDownMetric,
                    "Capture Restored", $"{serverName}: The {(string.IsNullOrEmpty(wasDown) ? "Blocking, Deadlock and Client timeouts" : wasDown)} capture is running again"), cancellationToken);
            }
        }
    }

    /// <summary>#6912: the collector behind each friendly capture name <see cref="ReadMissingCaptureSessionsAsync"/> returns.</summary>
    private static string CaptureCollectorName(string capture) => capture switch
    {
        "Deadlock" => "deadlocks",
        "Client timeouts" => "attention",
        _ => "blocked_process_report",
    };

    /// <summary>
    /// #8528: splits the captures the read named into those that are down and those whose session the service's own ensure started
    /// after their newest row, with no read since, or whose ensure failed transiently and awaits its retry. The second group's
    /// SESSION_MISSING row does not yet say whether the capture is down, so it is held out of both the fire and the restore until
    /// its collector reads again or the retry has run.
    /// </summary>
    internal static (IReadOnlyList<string> Down, IReadOnlyList<string> AwaitingRead) SplitCapturesAwaitingRead(
        IReadOnlyList<string> missing, CaptureSessionEnsureReport ensure)
    {
        if (missing.Count == 0 || (ensure.RestartedAwaitingRead.Count == 0 && ensure.AwaitingRetry.Count == 0))
        {
            return (missing, Array.Empty<string>());
        }

        var down = new List<string>();
        var awaitingRead = new List<string>();
        foreach (var capture in missing)
        {
            (ensure.IsHeld(CaptureCollectorName(capture)) ? awaitingRead : down).Add(capture);
        }

        return (down, awaitingRead);
    }

    /// <summary>
    /// #8528: the captures the read named whose collector is turned on. A collector that is turned off writes no new row, so its last
    /// SESSION_MISSING row stays the newest for good and says nothing about the capture now.
    /// </summary>
    internal static IReadOnlyList<string> CapturesBeingCollected(IReadOnlyList<string> missing, CaptureSessionEnsureReport ensure) =>
        missing.Count == 0 || ensure.NotCollecting.Count == 0
            ? missing
            : missing.Where(capture => !ensure.IsNotCollecting(CaptureCollectorName(capture))).ToArray();

    /// <summary>
    /// #8528: the captures of a standing Capture Down whose collector's newest run, as the service wrote it, did not read the
    /// session (<see cref="CaptureSessionRestarts.StatusSettles"/> is false for it: ERROR, YIELDED, SKIPPED, ABANDONED). Such a row
    /// takes the capture out of the store read without saying anything about its session. A collector that is turned off, or
    /// that has not run in this process, is not among them.
    /// </summary>
    internal static IReadOnlyList<string> CapturesNotReadSince(string? wasDown, CaptureSessionEnsureReport ensure)
    {
        var notRead = new List<string>();
        foreach (var capture in (wasDown ?? string.Empty).Split(" and ", StringSplitOptions.RemoveEmptyEntries))
        {
            var collector = CaptureCollectorName(capture);
            if (!ensure.IsNotCollecting(collector)
                && ensure.LastRowStatusOf(collector) is { } status
                && !CaptureSessionRestarts.StatusSettles(status))
            {
                notRead.Add(capture);
            }
        }

        return notRead;
    }

    /// <summary>
    /// #8528: one report that holds every capture either of two holds: the one taken before the pass's reads and the one taken
    /// after the capture read. Everything else comes from the later one.
    /// </summary>
    internal static CaptureSessionEnsureReport? HeldByEither(CaptureSessionEnsureReport? before, CaptureSessionEnsureReport? afterRead)
    {
        if (afterRead is null || before is null)
        {
            return afterRead ?? before;
        }

        return afterRead with
        {
            RestartedAwaitingRead = before.RestartedAwaitingRead.Union(afterRead.RestartedAwaitingRead, StringComparer.OrdinalIgnoreCase).ToArray(),
            AwaitingRetry = before.AwaitingRetry.Union(afterRead.AwaitingRetry, StringComparer.OrdinalIgnoreCase).ToArray(),
        };
    }

    /// <summary>
    /// #8528: the closing text for a Capture Down whose captures left the read without all of them running again, or null when every
    /// capture that was down is running. A capture leaves the read when its collector's newest row is no longer SESSION_MISSING: a
    /// success, but also a PERMISSIONS row (a create the server refused the ensure, or a run refused for permission by the row the
    /// service wrote), and a collector that is turned off is not counted at all. Neither is a session that came back, so the row
    /// is a clear that says why, and names any capture that is running again beside it. A capture whose newest row did not read
    /// the session never reaches this: the alert stays open for it (<see cref="CapturesNotReadSince"/>).
    /// </summary>
    internal static string? CaptureDownClearedNotRestored(string? wasDown, CaptureSessionEnsureReport ensure)
    {
        if (string.IsNullOrEmpty(wasDown))
        {
            return null;
        }

        var sentences = new List<string>();
        var running = new List<string>();
        foreach (var capture in wasDown.Split(" and ", StringSplitOptions.RemoveEmptyEntries))
        {
            var collector = CaptureCollectorName(capture);
            if (ensure.IsNotCollecting(collector))
            {
                sentences.Add($"The {capture} capture is not running and is no longer reported as down: its collector is turned off, so no session is expected.");
            }
            else if (ensure.FailureOf(collector) is { IsPermission: true })
            {
                sentences.Add(
                    $"The {capture} capture is not running and is no longer reported as down: the monitoring login was refused the permission to create its session, " +
                    "which collection health reports as PERMISSIONS.");
            }
            else if (string.Equals(ensure.LastRowStatusOf(collector), "PERMISSIONS", StringComparison.Ordinal))
            {
                sentences.Add(
                    $"The {capture} capture is not running and is no longer reported as down: its collector's newest run was refused for permission, " +
                    "which collection health reports as PERMISSIONS.");
            }
            else
            {
                running.Add(capture);
            }
        }

        if (sentences.Count == 0)
        {
            return null;
        }

        if (running.Count > 0)
        {
            sentences.Add($"The {string.Join(" and ", running)} capture is running again.");
        }

        return string.Join(" ", sentences);
    }

    /// <summary>
    /// #8528: why each capture the alert names is down, from what the service's own ensure found, so the detail says what the service
    /// saw and claims nothing it did not see. Each cause is a sentence of its own. A session the ensure found stopped or absent and
    /// could not start says so and quotes the server; one whose last ensure did not complete says when it is asked again; one the last
    /// ensure started and that is stopped again says that; any other was found stopped, absent or unreadable by its collector, and the
    /// text says the service's check found nothing to start only when a check in that same run did. The permission sentence covers
    /// one interval only: between an ensure the server refused for permission and that collector's next row, which is PERMISSIONS and
    /// takes the capture out of this alert's read.
    /// </summary>
    internal static string CaptureDownCause(IReadOnlyList<string> missing, CaptureSessionEnsureReport ensure)
    {
        var sentences = new List<string>();
        var foundStopped = new List<string>();
        var foundStoppedAfterCheck = new List<string>();
        foreach (var capture in missing)
        {
            var collector = CaptureCollectorName(capture);
            var failure = ensure.FailureOf(collector);
            if (failure is { IsPermission: true })
            {
                sentences.Add(
                    $"The service could not create the {capture} session because the monitoring login lacks the permission to create Extended Events sessions " +
                    "(ALTER ANY EVENT SESSION on-premises, CREATE ANY DATABASE EVENT SESSION on Azure SQL Database)." + ServerSaid(failure));
            }
            else if (failure is not null)
            {
                sentences.Add($"The service found the {capture} session stopped or absent and could not start it." + ServerSaid(failure));
            }
            else if (ensure.WasTransientAtLastEnsure(collector))
            {
                sentences.Add(
                    $"The service's last check of the {capture} session did not complete (a timeout or a dropped connection), so it does not know whether the session can be started. " +
                    $"It checks again within {(int)DarlingXeSessions.TransientRetryInterval.TotalMinutes} minutes.");
            }
            else if (ensure.WasStartedAtLastEnsure(collector))
            {
                sentences.Add(
                    $"The service started the {capture} session at its last check, and its collector has found it stopped, absent or unreadable again since. " +
                    "The service starts it again at its next check (within the hour, and at once after a restart or failover it has seen).");
            }
            else
            {
                (ensure.WasCheckedAfterMissingRead(collector) ? foundStoppedAfterCheck : foundStopped).Add(capture);
            }
        }

        AddFoundStopped(sentences, foundStoppedAfterCheck, checkedInTheSameRun: true);
        AddFoundStopped(sentences, foundStopped, checkedInTheSameRun: false);
        return string.Join(" ", sentences);
    }

    /// <summary>The sentences for captures with no ensure finding of their own: what the collector found, and what the service does next.</summary>
    private static void AddFoundStopped(List<string> sentences, List<string> captures, bool checkedInTheSameRun)
    {
        if (captures.Count == 0)
        {
            return;
        }

        var one = captures.Count == 1;
        sentences.Add(
            $"The collector{(one ? "" : "s")} found the {string.Join(" and ", captures)} session{(one ? "" : "s")} stopped, absent or unreadable" +
            (checkedInTheSameRun ? ", and the service's check of the sessions in that same run found nothing to start. " : ". ") +
            "The service starts a stopped session at its next check (within the hour, and at once after a restart or failover it has seen), " +
            "and this alert clears when the collector reads the session again. The collection log's SESSION_MISSING detail has what the server said.");
    }

    /// <summary>The longest quote of the server's text in a Capture Down detail. Longer text is cut there and ends in an ellipsis.</summary>
    internal const int MaxQuotedServerText = 300;

    /// <summary>
    /// #8528: " The server said: ..." for the detail: the server's own text from the failed ensure, through the cleaner every
    /// text a monitored server sent goes through (<see cref="CustomAlertEvaluator.SanitizeDisplayText"/>): on one line (a
    /// SqlException's message holds one line per error), without control characters or the code points that hide or reorder text
    /// (an engine message carries object and database names), cut between characters at <see cref="MaxQuotedServerText"/> and ended
    /// with a full stop. Empty when the failure carries no server text, so the service's own sentence is never quoted as the server's.
    /// </summary>
    internal static string ServerSaid(DarlingXeSessions.XeEnsureFailure failure)
    {
        var text = CustomAlertEvaluator.SanitizeDisplayText(failure.ServerText, MaxQuotedServerText);
        if (text.Length == 0)
        {
            return string.Empty;
        }

        if (CustomAlertEvaluator.SanitizeDisplayText(failure.ServerText, int.MaxValue).Length > text.Length)
        {
            text += "...";
        }
        else if (text[^1] is not ('.' or '!' or '?'))
        {
            text += ".";
        }

        return " The server said: " + text;
    }

    /// <summary>
    /// #6912: splits the captures the read named into those this server's engine can run and those it cannot, with the same
    /// gate that makes the collector's read answer not_collected (the engine kind, the edition and the Amazon RDS kind).
    /// </summary>
    internal static (IReadOnlyList<string> Running, IReadOnlyList<string> NotRunOnEngine) SplitCapturesByEngine(
        string serverName, IReadOnlyList<string> captures, int engineEdition, string? engineKind, AwsRdsKind awsRdsKind)
    {
        var running = new List<string>();
        var notRun = new List<string>();
        foreach (var capture in captures)
        {
            if (CollectorEngineCapability.NotCollectedMessage(serverName, engineEdition, engineKind, CaptureCollectorName(capture), awsRdsKind) is null)
            {
                running.Add(capture);
            }
            else
            {
                notRun.Add(capture);
            }
        }

        return (running, notRun);
    }

    /// <summary>#6912: what the Capture Down detail says is not captured, built from the captures in the list.</summary>
    private static string CaptureDownConsequence(IReadOnlyList<string> missing)
    {
        var sentences = new List<string>();
        foreach (var capture in missing)
        {
            sentences.Add(capture switch
            {
                "Blocking" => "Blocking data is NOT being captured, so blocking alerts can never fire.",
                "Deadlock" => "Deadlock data is NOT being captured, so deadlock alerts can never fire.",
                _ => "The client timeouts and cancels capture is NOT recording.",
            });
        }

        return string.Join(" ", sentences);
    }

    /// <summary>Test seam (#6912): replaces the engine-facts read the capture-down pass makes when a capture is down.</summary>
    internal Func<NpgsqlDataSource, int, CancellationToken, Task<(int EngineEdition, string? EngineKind, AwsRdsKind AwsRdsKind)>>? CaptureDownEngineReadOverride { get; set; }

    private Task<(int EngineEdition, string? EngineKind, AwsRdsKind AwsRdsKind)> ReadCaptureDownEngineFactsAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
        => ReadWithOneRetryAsync(
            async token =>
            {
                if (CaptureDownEngineReadOverride is { } overridden)
                {
                    return await overridden(postgres, serverId, token);
                }

                /* The three captures (blocking, deadlock, client timeouts) are not version-floored collectors (#9099), so the probed major the
                   read also returns is not needed here. */
                var (edition, kind, awsRdsKind, _) = await Mcp.DarlingEngineCapability.ReadServerEngineAsync(postgres, serverId, token);
                return (edition, kind, awsRdsKind);
            },
            serverId, CaptureDownEngineReadName, cancellationToken);

    /// <summary>
    /// FLEET-level (not per-server): the tool's OWN collectors regressing in cost ON the monitored servers
    /// (#2674) — the self-monitoring that makes a collector "sticking out" on a target page us instead of
    /// hiding in a log. Reads <c>collect.collector_cost</c> for per-(server, collector) pairs whose latest
    /// day's query time exceeds their own baseline (see the thresholds above), fires once per pair
    /// on entry, re-fires on the cooldown while it stays regressed, and resolves the moment it drops back.
    ///
    /// <para>"ON the monitored servers" is the series' intent and not always what it measures (#3192): the
    /// figure rolls up the driver's SQL slice, which on the enumerated path contains the store's own
    /// plan/text probe and write-back. So a <c>query_store</c> regression here can be the STORE getting
    /// slower rather than the target, and the fired alert says so — see
    /// <see cref="CostIsNotAllTargetSide"/>, which exists because this doc and that text have to agree.</para>
    /// Called once per cycle from the worker's hourly store-metrics tick, AFTER the flush that writes the
    /// latest hour. Gated on the master alerts switch before the first store read (#3464). Testable
    /// directly with a recording deliverer + a controllable clock.
    /// </summary>
    public async Task EvaluateCollectorCostAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        /* #3464: the master-switch gate, up front and before the first store read — the shape
           EvaluateStoreAlertsAsync established ("mirrors the engine's early return"). This method had NO
           consult ahead of the paging apply: the only AlertsEnabled on this path guarded the digest branch
           below, which runs AFTER ApplyCostRegressionsAsync, so the one self-alert family that pages
           fleet-wide was also the one that delivered 60 minutes into a fleet-wide mute while the engine
           sweep's server_alert_passes counters sat frozen. Master-off here means what it means for the
           engine: nothing is read, nothing is evaluated, nothing is recorded, and the fire/resolve state
           freezes where it stands — the regressions are a property of stored rows, so re-enabling resumes
           from the same answer the store would have given all along. */
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        List<Mcp.DarlingCollectorCostReader.CostRegression> regressions;
        var readClock = Stopwatch.StartNew();
        try
        {
            regressions = await Mcp.DarlingCollectorCostReader.GetCostRegressionsAsync(
                postgres, _utcNow() - CostRegressionBaselineWindow,
                CostRegressionBaselineFloorMs, CostRegressionFactor, CostRegressionAddedMsFloor,
                cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* A self-alert read that fails must not take the loop down — it is best-effort telemetry. */
            _logger?.LogDebug(ex, "collector-cost regression evaluation failed after {ElapsedMs} ms", readClock.ElapsedMilliseconds);
            _readFailures?.RecordReadFailure(null, "collector-cost regression self-alert", readClock.ElapsedMilliseconds);
            return;
        }

        /* #3443: the fan-out denominator — how many servers each collector actually ran on. This is
           get_collector_cost's OWN ranked read (GetTopAsync), not a private query, so the digest's census
           and the routing denominator are the same numbers the MCP surface serves and cannot disagree with
           it. One aggregate over 24 hours of an hourly table. */
        List<Mcp.DarlingCollectorCostReader.CollectorCostSummaryRow> census;
        var censusClock = Stopwatch.StartNew();
        try
        {
            census = await Mcp.DarlingCollectorCostReader.GetTopAsync(
                postgres, _utcNow() - CollectorCostDenominatorWindow, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* Without the denominator there is no routing decision to make, so this tick does NOTHING
               rather than guessing. Falling back to "route everything to the page" would reinstate the
               delivery this change exists to end; falling back to "route nothing" would fire a spurious
               resolution for every pair that was paging. Skipping keeps _activeCostRegression and every
               interval untouched, and the regressions are a property of stored rows rather than of this
               moment — the next tick reads the same answer. */
            _logger?.LogDebug(ex, "collector-cost census read failed after {ElapsedMs} ms", censusClock.ElapsedMilliseconds);
            _readFailures?.RecordReadFailure(null, "collector-cost census self-alert", censusClock.ElapsedMilliseconds);
            return;
        }

        var routing = RouteCostRegressions(regressions, census);
        await ApplyCostRegressionsAsync(routing.Paging, cancellationToken);

        /* The digest's own interval, checked here so 23 of every 24 hourly ticks do no extra store work —
           the delivered-today gate (#3580): memory first, the stamp only when memory cannot answer. The
           master switch already returned above, before the first store read (#3464); AlertsEnabled is
           ALSO checked inside the apply, like every sibling, so a direct caller cannot skip it. */
        if (await DocumentDeliveredInsideIntervalAsync(
                _lastCostDigest, CollectorCostDigestKey, PgSelfAlertDeliveryStampStore.CostDigestStateKey,
                CollectorCostDigestInterval, _utcNow(), "collector-cost digest", cancellationToken))
        {
            return;
        }

        List<Mcp.DarlingCollectorCostReader.CostMover> movers;
        var moverClock = Stopwatch.StartNew();
        try
        {
            movers = await Mcp.DarlingCollectorCostReader.GetCostMoversAsync(
                postgres, _utcNow() - CostRegressionBaselineWindow, CostRegressionAddedMsFloor,
                MaxListedCostMovers, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger?.LogDebug(ex, "collector-cost digest read failed after {ElapsedMs} ms", moverClock.ElapsedMilliseconds);
            _readFailures?.RecordReadFailure(null, "collector-cost digest self-alert", moverClock.ElapsedMilliseconds);
            return;
        }

        await ApplyCollectorCostDigestAsync(movers, census, cancellationToken);
    }

    /// <summary>The apply half of <see cref="EvaluateCollectorCostAsync"/>, split out so the fire-once /
    /// re-fire / resolve lifecycle is unit-testable with a recording deliverer and a controllable clock,
    /// with the regression set fabricated rather than read from a store. Gated on the master alerts
    /// switch, like every sibling apply (#3464 — this was the one that was not).</summary>
    internal async Task ApplyCostRegressionsAsync(
        IReadOnlyList<Mcp.DarlingCollectorCostReader.CostRegression> regressions, CancellationToken cancellationToken)
    {
        /* #3464: the consult this apply never had, and the measured half of that issue: with
           alerts_enabled read back false on both SQL Server stores, a Collector Cost Regression reached
           the live paging channel an hour into the mute, because every sibling apply gates here and this
           one delivered through FireAsync with no master consult anywhere between the hourly tick and the
           channel. The gate is the sibling shape — no evaluation, no history rows, cooldown and
           active-edge state frozen — rather than the connection edge's track-always split, because unlike
           a connection edge there is no cross-sweep state machine here to corrupt: the fire/resolve edge
           is rebuilt from stored rows the moment the switch comes back on. */
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        var now = _utcNow();
        var current = new HashSet<string>(StringComparer.Ordinal);

        foreach (var regression in regressions)
        {
            var key = $"cost:{regression.ServerId}:{regression.CollectorName}";
            current.Add(key);
            _activeCostRegression[key] = regression.ServerName;

            /* #2707: the reader's own latest_metric_time is the newest collect.collector_cost row folded
               into LatestMs — a cooldown-elapsed re-ask against a hourly flush that hasn't landed a new row
               yet must wait for that row rather than re-fire on a total it already reported. Same shape as
               #2704's collection-time gate on Poison Wait. */
            bool hadPriorDataPoint = _lastCostRegressionDataPoint.TryGetValue(key, out var lastDataPoint);
            bool hasFreshDataPoint = !hadPriorDataPoint || regression.LatestMetricTime > lastDataPoint;

            if (hasFreshDataPoint && CooldownElapsed(_lastCostRegressionAlert, key, now))
            {
                _lastCostRegressionAlert[key] = now;
                _lastCostRegressionDataPoint[key] = regression.LatestMetricTime;
                var ratio = regression.BaselineMsPerRun > 0
                    ? regression.LatestMsPerRun / regression.BaselineMsPerRun
                    : 0;
                var threshold = regression.ThresholdMsPerRun(CostRegressionFactor);
                var delivery = await FireAsync(
                    key, regression.ServerName, "Collector Cost Regression",
                    currentValue: $"{regression.LatestMsPerRun:N1} ms/run",
                    /* #3441's rule extended by #3462: the reported threshold is the one that actually selected
                       the row, and since #3462 that is a conjunction in two units — the per-run bound AND the
                       added-cost-per-day floor — so both are stated, or a reader falsifying the arithmetic
                       would reconstruct a looser predicate than the one that fired. */
                    thresholdValue: $"{threshold:N1} ms/run (the greater of its {regression.BaselineMsPerRun:N1} ms/run mean " +
                        $"and its {regression.BaselineP95MsPerRun:N1} ms/run daily p95, x {CostRegressionFactor:N1}), " +
                        $"worth at least {CostRegressionAddedMsFloor / 1000.0:N0} s/day of added collection time",
                    detail: $"The '{regression.CollectorName}' collector's OWN query time on {regression.ServerName} rose to " +
                        $"{regression.LatestMsPerRun:N1} ms per run, {ratio:N1}x its {CostRegressionBaselineWindow.TotalDays:N0}-day " +
                        $"baseline of {regression.BaselineMsPerRun:N1} ms per run ({regression.LatestRuns:N0} runs totalling " +
                        $"{regression.LatestMs:N0} ms so far today, adding {regression.AddedMsPerDay / 1000.0:N1} s of collection " +
                        $"time a day at that volume - a regression is reported only when that added cost reaches " +
                        $"{CostRegressionAddedMsFloor / 1000.0:N0} s/day, the materiality floor both delivery surfaces share, so this " +
                        $"is not a few hundred milliseconds of nothing). It also cleared {threshold:N1} ms per run, the factor on the HIGHER of " +
                        $"that mean and the p95 of its OWN daily per-run cost over the window " +
                        $"({regression.BaselineP95MsPerRun:N1} ms) - so this is not the collector's own upper mode on a " +
                        $"normal slow day. " +
                        $"This is the MONITORING TOOL's own cost, not the " +
                        $"server's workload. Each individual run is costing more than it used to. Measured PER RUN so " +
                        $"a cadence change cannot read as a cost change. get_collector_cost with " +
                        $"collector_name={regression.CollectorName} shows the trend. {CostIsNotAllTargetSide}",
                    severity: AlertSeverityLevel.Warning,
                    shortMessage: $"{regression.CollectorName} collection cost on {regression.ServerName} is {ratio:N1}x its per-run baseline",
                    numericCurrentValue: regression.LatestMsPerRun,
                    numericThresholdValue: threshold,
                    cancellationToken,
                    /* #4223 self-monitor notebook: the collector this firing is about, as structured data,
                       so the notebook template can scope its collection-log/cost/stall-probe reads to it
                       instead of showing every collector's log. */
                    context: new AlertContext { CollectorName = regression.CollectorName });
                if (AfterSelfFire("Collector Cost Regression", _lastCostRegressionAlert, key, now, SharedCooldown, delivery))
                {
                    /* #4795: the data point was marked reported before the send. Put it back to what it was (or to
                       nothing, when this was the first report), so the retry is not read as already reported. */
                    RestoreMarker(_lastCostRegressionDataPoint, key, hadPriorDataPoint ? lastDataPoint : (DateTime?)null);
                }
            }
        }

        /* Resolve any pair that was regressing and no longer is (edge recovery, one history row). */
        foreach (var key in _activeCostRegression.Keys.ToArray())
        {
            if (!current.Contains(key) && _activeCostRegression.TryRemove(key, out var serverName))
            {
                _lastCostRegressionAlert.TryRemove(key, out _);
                _lastCostRegressionDataPoint.TryRemove(key, out _);
                var parts = key.Split(':', 3);
                var collector = parts.Length == 3 ? parts[2] : key;
                await RecordResolutionAsync(new AlertResolution(
                    key, serverName, "Collector Cost Regression",
                    "Cost Regression Cleared",
                    $"{serverName}: {collector} collection cost is no longer rising on a majority of the servers it runs on"),
                    cancellationToken);
            }
        }
    }

    /// <summary>
    /// #3443: which of the regressions the predicate selected reach the PAGING channel, and which are
    /// reported by <see cref="CollectorCostDigestMetric"/> instead. PURE — no clock, no I/O — so the routing
    /// is pinnable without a host, and it decides nothing about detection: every row in
    /// <paramref name="regressions"/> appears in one of the two lists.
    ///
    /// <para><b>Why the channel and not the threshold.</b> This condition has needed two successive gates to
    /// stop it reporting things nobody can act on — #3316's materiality floor and #3440's dispersion bound —
    /// and both are correct fixes to real defects. Neither changes what the surviving message asks a reader
    /// to do. Take the firing that produced #3440 at its best, with #3440 shipped and the ratio genuinely
    /// meaningful: a once-daily collector cost 11.1 extra seconds today, on the monitoring tool's own
    /// overhead, against a 60,000 ms sweep budget. (#3462's recalibrated floor now screens that particular
    /// magnitude before routing ever sees it; the argument stands at any magnitude the floor admits —
    /// 21.8 s/day, the smallest real catch #3316 measured, clears it and still needs nothing before
    /// morning.) Nothing is degraded, no data is lost, no monitored server
    /// is affected, and nothing needs doing before morning. That is a report. The one cost shape that is
    /// both real and urgent is a different quantity — the same collector rising across the fleet at once,
    /// which is a deployment or a store-side change rather than one server's slow day — and that is what
    /// <see cref="CostRegressionFleetWideMinServers"/> and the majority rule select.</para>
    ///
    /// <para><b>The demotion fails toward the REPORT, deliberately, which is the opposite of this
    /// product's usual direction.</b> Delivery decisions elsewhere (#3430's budget) resolve every
    /// uncertainty to "post", because the cost of failing that way is one extra message and the cost of
    /// failing the other way is an unannounced incident. Here an unannounced finding is impossible: a
    /// collector missing from <paramref name="census"/> — so its denominator is unknown — still appears in
    /// the digest, in full, with more context than the alert card carried. #3462's floor on the digest does
    /// not narrow that guarantee: the movers read gates on the SAME constant this predicate does, and the
    /// regression's added cost IS the mover's magnitude, so every row this routing ever receives is material
    /// by construction and stays digest-visible. So the safe direction is the
    /// quiet one, and it is safe only BECAUSE the report exists. If the digest were ever removed this rule
    /// would have to invert.</para>
    ///
    /// <para><b>Nothing is aggregated away on the paging side.</b> A fleet-wide regression still fires
    /// per (server, collector), carrying every figure the predicate computed for that pair, because #1154's
    /// rule is that a never-announced incident must not be swallowed by a key shared with another server and
    /// #3430's budget already folds the RE-tellings into one carrier plus a roster. A page that named the
    /// collector once and summarised the servers would have had to decide which pair's numbers to show.</para>
    /// </summary>
    /// <param name="regressions">Everything the regression predicate selected this tick.</param>
    /// <param name="census">
    /// The fan-out denominator: <c>get_collector_cost</c>'s own ranked read over
    /// <see cref="CollectorCostDenominatorWindow"/>, whose <c>ServerCount</c> is how many servers each
    /// collector ran on. A collector absent from it has no denominator and is report-only.
    /// </param>
    internal static CostRegressionRouting RouteCostRegressions(
        IReadOnlyList<Mcp.DarlingCollectorCostReader.CostRegression> regressions,
        IReadOnlyList<Mcp.DarlingCollectorCostReader.CollectorCostSummaryRow> census)
    {
        var paging = new List<Mcp.DarlingCollectorCostReader.CostRegression>();
        var reportOnly = new List<Mcp.DarlingCollectorCostReader.CostRegression>();

        /* Distinct SERVERS per collector, not row count: the predicate returns one row per
           (server, collector), but counting rows would let a duplicated row inflate a fan-out. */
        var regressedServers = new Dictionary<string, HashSet<int>>(StringComparer.Ordinal);
        foreach (var regression in regressions)
        {
            if (!regressedServers.TryGetValue(regression.CollectorName, out var servers))
            {
                servers = new HashSet<int>();
                regressedServers[regression.CollectorName] = servers;
            }

            servers.Add(regression.ServerId);
        }

        var collectedServers = new Dictionary<string, int>(StringComparer.Ordinal);
        foreach (var row in census)
        {
            /* Highest wins on a duplicated collector name, so a duplicate cannot shrink a denominator and
               make the majority rule easier to satisfy. */
            if (!collectedServers.TryGetValue(row.CollectorName, out var existing) || row.ServerCount > existing)
            {
                collectedServers[row.CollectorName] = row.ServerCount;
            }
        }

        foreach (var regression in regressions)
        {
            var regressed = regressedServers[regression.CollectorName].Count;

            /* A collector absent from the census has no denominator, and "unknown" must not read as a
               fleet of ZERO: zero satisfies the majority comparison for any numerator at all, so folding
               the miss into a default of 0 pages exactly the pair with the least evidence behind it. The
               TryGetValue is therefore part of the condition — no denominator, no majority claim, and the
               pair goes to the digest in full (the fail-toward-the-report direction the remarks argue). */
            if (collectedServers.TryGetValue(regression.CollectorName, out var collected)
                && regressed >= CostRegressionFleetWideMinServers
                && regressed * 2 > collected)
            {
                paging.Add(regression);
            }
            else
            {
                reportOnly.Add(regression);
            }
        }

        return new CostRegressionRouting(paging, reportOnly);
    }

    /// <summary>
    /// Where each selected regression goes (#3443). One value carrying the whole answer so a caller cannot
    /// read one list and silently drop the other, and so the invariant that matters — every input row is in
    /// exactly one of the two — is assertable on a single return.
    /// </summary>
    internal readonly record struct CostRegressionRouting(
        IReadOnlyList<Mcp.DarlingCollectorCostReader.CostRegression> Paging,
        IReadOnlyList<Mcp.DarlingCollectorCostReader.CostRegression> ReportOnly);

    /// <summary>
    /// FLEET-level (#3443): the collector-cost DIGEST — one message, once per
    /// <see cref="CollectorCostDigestInterval"/>, carrying every (server, collector) pair whose per-run cost
    /// moved MATERIALLY against its own baseline in either direction (#3462 — the movers read shares
    /// <see cref="CostRegressionAddedMsFloor"/> with the paging predicate, on the move's magnitude), ranked
    /// by the collection time the move adds or removes per day, plus the heaviest collectors over the same
    /// window, which carry no floor at all — expensive-without-moving is that section's whole catch (#2862).
    ///
    /// <para><b>It is a report, and the product says so in the only tier it has for saying it.</b> Fired
    /// with no severity, which routes <see cref="AlertSeverity.ForMetric"/> to the per-metric map, where
    /// this metric has an explicit INFO arm: badge INFO, blue, in email and in all four webhook shapes. That
    /// arm is DECLARED rather than a fall-through on purpose — an unmapped metric renders INFO-blue too, and
    /// the #1136/#2090 work was a sweep to eliminate exactly that accident, so a digest relying on the
    /// accident would be "fixed" into a WARNING by the next such sweep.</para>
    ///
    /// <para><b>No resolution edge, unlike every sibling.</b> Retention Held, Store Disk Pressure, Stale
    /// Mute Rules and the rest are CONDITIONS: they are entered and left, so a recovery row closes the audit
    /// loop. A digest is a measurement of a period. There is no state to leave and nothing to announce the
    /// clearing of, so it has no active flag and writes no "Cleared" row — which is also why the 302
    /// <c>Cost Regression Cleared</c> rows the demoted half produced over 8 days on one store simply stop
    /// existing rather than moving somewhere.</para>
    ///
    /// <para><b>Empty sends nothing.</b> A digest whose two sections are both empty is a message that says a
    /// read returned no rows, which is the channel noise this issue is about. The store had no eligible
    /// pairs and no collector cost at all in the window, and that is <c>get_collection_health</c>'s
    /// question, not this one's.</para>
    ///
    /// <para>Muted through the shared seam like its siblings — <see cref="StaleMuteMetric"/> is the one
    /// condition that decides its own mute, and for a reason (it reports mutes) that does not apply
    /// here. Internal so it pins directly with a recording deliverer and a controllable clock.</para>
    /// </summary>
    internal async Task ApplyCollectorCostDigestAsync(
        IReadOnlyList<Mcp.DarlingCollectorCostReader.CostMover> movers,
        IReadOnlyList<Mcp.DarlingCollectorCostReader.CollectorCostSummaryRow> census,
        CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        var now = _utcNow();
        if (await DocumentDeliveredInsideIntervalAsync(
                _lastCostDigest, CollectorCostDigestKey, PgSelfAlertDeliveryStampStore.CostDigestStateKey,
                CollectorCostDigestInterval, now, "collector-cost digest", cancellationToken))
        {
            return;
        }

        if (movers.Count == 0 && census.Count == 0)
        {
            return;
        }

        var (shortMessage, detail) = RenderCollectorCostDigest(movers, census);

        /* #3580: the stamp is written AFTER the fire and only on a delivery the deliverer did not report
           failed — it used to be written before the fire, unconditionally, which is the "fired-today" gate
           this issue retires. A fire that throws before the deliverer is reached (the mute seam) delivered
           nothing either, and takes the same path: no stamp, the next tick retries. */
        var delivery = await FireAsync(
            StoreKey(CollectorCostDigestKey), _storeLabel, CollectorCostDigestMetric,
            currentValue: movers.Count.ToString(CultureInfo.InvariantCulture),
            /* There is no threshold. Saying so in the string is the point of the string: this surface
               exists because the same figures under a threshold could not be judged from a card. The
               numeric below is the 0 the NOT NULL column demands. */
            thresholdValue: "no threshold (report)",
            detail: detail,
            /* No override: the per-metric map's declared INFO arm decides. See the remarks. */
            severity: null,
            shortMessage: shortMessage,
            /* A genuine whole number — the count of movers listed (AlertMetricClassifier renders it as a
               count, the Stale Mute Rules shape). */
            numericCurrentValue: movers.Count,
            numericThresholdValue: 0,
            cancellationToken,
            /* #3834: the same rows the prose lists, as structured items — the prose above is unchanged and
               still leads every channel (it carries the report-not-incident framing and the materiality
               floor, which no field list states), and these give every surface that can render a table
               something to render: the Viewer's dialog, the Teams fact sets, Slack's field sections and
               {{context_json}}. Carries no Incidents, so this report stays outside per-event splitting. */
            context: BuildCollectorCostDigestContext(movers, census),
            scheduledReport: true);

        await RecordDocumentDeliveredAsync(
            _lastCostDigest, CollectorCostDigestKey, PgSelfAlertDeliveryStampStore.CostDigestStateKey,
            delivery, CollectorCostDigestInterval, now, "collector-cost digest", cancellationToken);
    }

    /// <summary>
    /// Renders the digest (#3443). PURE and static, so the DOCUMENT a human reads is assertable — a pin over
    /// this output can check that the figures on one line reconcile with each other, which a pin over the
    /// producer's fields one at a time cannot see.
    ///
    /// <para><b>Every figure a reader needs to judge the move is on the line, and the product judges
    /// one thing only: that the move was worth listing at all (#3462).</b> Latest cost per run, the run-weighted baseline, the ratio between them, the p95 and
    /// the worst single day of the baseline's own per-run costs, how many runs the latest figure averages,
    /// the worst single run in it, and the signed seconds per day the move is worth. The dispersion pair is
    /// what makes the ratio judgeable: a collector whose own worst prior day was 17,935 ms/run is not
    /// remarkable at 17,548 today, and nothing but those two numbers side by side says so.</para>
    ///
    /// <para><b>The heaviest-first census is load-bearing, not decoration.</b> A ranking by MOVEMENT cannot
    /// surface a collector that is expensive without being newly expensive, and that is how the most
    /// expensive collector this product has ever had was actually found (#2862: <c>procedure_stats</c> at
    /// 98.1M ms/day over 17,869 runs, 5,490 ms/run, which was noticed by reading a cost ranking rather than
    /// by any alert). A digest that could not surface it would have lost the better of this metric's two
    /// real catches.</para>
    ///
    /// <para><b>Summary statistics over the window rather than a per-day series.</b> Twenty movers times a
    /// week of daily figures is a wall of numbers in a channel message; the p95, the worst day and the
    /// baseline day count are that week, compressed, and the closing line names
    /// <c>get_collector_cost</c> as where the series itself lives.</para>
    /// </summary>
    /* Internal rather than private so the pin over the prose can compare the SHIPPED fire's detail_text
       against this renderer's own output (#3834) — the two sibling documents' renderers are already
       internal for the same reason. */
    internal static (string ShortMessage, string Detail) RenderCollectorCostDigest(
        IReadOnlyList<Mcp.DarlingCollectorCostReader.CostMover> movers,
        IReadOnlyList<Mcp.DarlingCollectorCostReader.CollectorCostSummaryRow> census)
    {
        /* Read off the rows rather than recomputed: every row of one read carries the same denominator, and
           a digest that states "N of M" has to take the M from the answer the N came out of. */
        var eligible = movers.Count == 0 ? 0 : movers[0].EligiblePairs;
        var shortMessage = string.Create(CultureInfo.InvariantCulture,
            $"Collector cost digest: {movers.Count} of {eligible} (server, collector) pairs moved materially against their own baseline");

        var sb = new StringBuilder();
        sb.Append(shortMessage).Append('.');
        sb.Append(string.Create(CultureInfo.InvariantCulture,
            $" This is a REPORT, not an incident: it is the monitoring tool's own query time on the monitored"
            + $" servers, nothing here is degraded, no data is lost and nothing needs doing before morning."
            + $" Ranked by the collection time each move adds or removes per day, so a stable heavy collector"
            + $" sorts low and a cheap one that moved on high volume sorts high. Only moves worth at least"
            + $" {CostRegressionAddedMsFloor / 1000.0:N0} s/day in either direction are listed - the same materiality floor the paging"
            + $" condition applies, inherited from the metric so a few hundred milliseconds of movement is not"
            + $" restated here as news. There is no ratio factor and no dispersion bound: the"
            + $" baseline's own p95 and worst day are on every line for the reader to judge. A NEGATIVE figure"
            + $" is a collector that got CHEAPER, which the paging condition cannot report at all."));

        if (movers.Count > 0)
        {
            sb.Append("\nMoved most (per-run cost against its own ")
              .Append(movers[0].BaselineDays.ToString(CultureInfo.InvariantCulture))
              .Append("-day baseline where stated):");
        }

        foreach (var mover in movers)
        {
            sb.Append(string.Create(CultureInfo.InvariantCulture,
                $"\n- {mover.CollectorName} on {mover.ServerName}: {mover.LatestMsPerRun:N1} ms/run vs a"
                + $" {mover.BaselineMsPerRun:N1} ms/run baseline ({mover.Ratio:N2}x) over {mover.BaselineDays:N0} prior days"
                + $" whose own p95 was {mover.BaselineP95MsPerRun:N1} ms/run and worst day {mover.BaselineWorstDayMsPerRun:N1} ms/run;"
                + $" {mover.LatestRuns:N0} runs, worst single run {mover.LatestWorstMs:N0} ms"
                + $" -> {mover.AddedMsPerDay / 1000.0:+0.0;-0.0;0.0} s/day"));
        }

        if (census.Count > 0)
        {
            /* The census is the routing denominator's read reused (GetTopAsync over
               CollectorCostDenominatorWindow), NOT the movers' 14-day baseline — so the header names the
               trailing 24 hours rather than claiming "the same window" as the section above it, which
               told the reader the two rankings shared a baseline they do not (#3448 review). The figure
               is spelled from the constant so the words cannot drift from the read. */
            sb.Append(string.Create(CultureInfo.InvariantCulture,
                $"\nHeaviest collectors over the trailing {CollectorCostDenominatorWindow.TotalHours:N0} hours,"
                + $" every server together - a collector can be expensive without having moved, and a movement"
                + $" ranking cannot see that:"));
        }

        var listed = 0;
        foreach (var row in census)
        {
            if (listed >= MaxListedCostHeaviest)
            {
                break;
            }

            sb.Append(string.Create(CultureInfo.InvariantCulture,
                $"\n= {row.CollectorName}: {row.TotalSqlMs:N0} ms over {row.RunCount:N0} runs on {row.ServerCount:N0} servers"
                + $" ({row.AvgSqlMs:N0} ms/run, worst single run {row.MaxSqlMs:N0} ms)"));
            listed++;
        }

        var remaining = census.Count - listed;
        if (remaining > 0)
        {
            sb.Append("\n+ ").Append(remaining.ToString(CultureInfo.InvariantCulture))
              .Append(" more collectors (see get_collector_cost).");
        }

        sb.Append(
            "\nThe figures are summary statistics over the window, not a per-day series - get_collector_cost"
            + " with a collector_name is where the series lives, and get_collection_health is where a"
            + " collector's runs, failures and abandonment rate live. ");
        sb.Append(CostIsNotAllTargetSide);

        return (shortMessage, sb.ToString());
    }

    /* ------------------------- #3834: the three reports' structured rows ------------------------- */

    /// <summary>
    /// The collector-cost digest's rows as an <see cref="AlertContext"/> (#3834) — ADDITIVE beside the prose
    /// <see cref="RenderCollectorCostDigest"/> returns, never a replacement for it.
    ///
    /// <para><b>Why both.</b> The prose is doing work a table cannot: it states that this is a REPORT and not
    /// an incident, that nothing is degraded and nothing needs doing before morning, and it names the
    /// materiality floor and the absence of a ratio factor. A reader handed thirteen rows of milliseconds and
    /// no sentence reasonably concludes something is wrong. The rows are doing work the paragraph cannot: the
    /// top mover's run count being 1 (one daily run getting more expensive, not a rate over hundreds of
    /// executions — a different problem with a different fix) and the least-material row's 45x worst-run
    /// outlier are both IN the prose and neither survives being read as prose. So the sentence leads and the
    /// structure follows, and every surface renders whichever it can: the Viewer's dialog binds these items
    /// as label/value pairs instead of falling back to a 45-character-wide box, the Teams card renders fact
    /// sets, Slack renders field sections, and <c>{{context_json}}</c> finally carries the figures to the
    /// automation that was parsing prose for them.</para>
    ///
    /// <para><b>The prose is unchanged to the byte, and that is what keeps the delivery gate working.</b>
    /// <see cref="AlertDetailText.ProseForDelivery"/> suppresses an alert's prose only when it is textually
    /// EQUAL to <see cref="AlertDetailText.Flatten"/> of its context — the engine alerts, whose detail text IS
    /// their flattened context. This document's prose is an essay with sentences no field list contains, so
    /// the equality can never fire and the prose keeps delivering on every channel exactly as it did. The
    /// fields carry the same figures under the same names the prose speaks, which is duplication a reader
    /// benefits from rather than noise: one is the argument, the other is the table.</para>
    ///
    /// <para><b>The caps are the prose's caps, and a bound that binds says so.</b> Movers arrive already
    /// capped at <see cref="MaxListedCostMovers"/> by the read; the census is cut at
    /// <see cref="MaxListedCostHeaviest"/> here exactly as the prose cuts it, and the remainder gets its own
    /// heading-only item — the <c>+N more</c> line the paragraph prints, as a row, so a surface rendering ONLY
    /// the rows cannot imply it showed everything. PURE and static like the renderer beside it, so the rows a
    /// human reads are assertable against the figures the prose prints.</para>
    /// </summary>
    internal static AlertContext BuildCollectorCostDigestContext(
        IReadOnlyList<Mcp.DarlingCollectorCostReader.CostMover> movers,
        IReadOnlyList<Mcp.DarlingCollectorCostReader.CollectorCostSummaryRow> census)
    {
        var context = new AlertContext();

        /* One item per (server, collector) mover, in the ranking the alert already applied — nothing is
           re-sorted, so the row a reader finds first is the row the prose lists first. The field ORDER is
           the reading order the issue's worked example settled on: the delta first, because "how much
           collection time did this move" is the question the ranking answers, then the pair the ratio is
           between, then the dispersion that makes the ratio judgeable, then the volume the per-run figure
           averages over. */
        foreach (var mover in movers)
        {
            context.Details.Add(new AlertDetailItem
            {
                Heading = string.Create(CultureInfo.InvariantCulture, $"{mover.CollectorName} on {mover.ServerName}"),
                Fields =
                {
                    ("Delta", string.Create(CultureInfo.InvariantCulture, $"{mover.AddedMsPerDay / 1000.0:+0.0;-0.0;0.0} s/day")),
                    ("Per run", string.Create(CultureInfo.InvariantCulture, $"{mover.LatestMsPerRun:N1} ms")),
                    ("Baseline", string.Create(CultureInfo.InvariantCulture,
                        $"{mover.BaselineMsPerRun:N1} ms over {mover.BaselineDays:N0} prior days")),
                    ("Ratio", string.Create(CultureInfo.InvariantCulture, $"{mover.Ratio:N2}x")),
                    ("Baseline p95", string.Create(CultureInfo.InvariantCulture, $"{mover.BaselineP95MsPerRun:N1} ms")),
                    ("Baseline worst", string.Create(CultureInfo.InvariantCulture, $"{mover.BaselineWorstDayMsPerRun:N1} ms")),
                    ("Runs", string.Create(CultureInfo.InvariantCulture, $"{mover.LatestRuns:N0}")),
                    ("Worst run", string.Create(CultureInfo.InvariantCulture, $"{mover.LatestWorstMs:N0} ms")),
                }
            });
        }

        /* The heaviest-first census, cut where the prose cuts it. Expensive-without-moving is this section's
           whole catch (#2862), and a movement ranking cannot see it — so the rows carry it too rather than
           leaving the structured reader with only the movers. */
        var listed = 0;
        foreach (var row in census)
        {
            if (listed >= MaxListedCostHeaviest)
            {
                break;
            }

            context.Details.Add(new AlertDetailItem
            {
                Heading = string.Create(CultureInfo.InvariantCulture, $"Heaviest: {row.CollectorName}"),
                Fields =
                {
                    ("Total", string.Create(CultureInfo.InvariantCulture, $"{row.TotalSqlMs:N0} ms")),
                    ("Runs", string.Create(CultureInfo.InvariantCulture, $"{row.RunCount:N0}")),
                    ("Servers", string.Create(CultureInfo.InvariantCulture, $"{row.ServerCount:N0}")),
                    ("Per run", string.Create(CultureInfo.InvariantCulture, $"{row.AvgSqlMs:N0} ms")),
                    ("Worst run", string.Create(CultureInfo.InvariantCulture, $"{row.MaxSqlMs:N0} ms")),
                }
            });
            listed++;
        }

        var remaining = census.Count - listed;
        if (remaining > 0)
        {
            /* A heading-only item, the shape AlertContextBuilders already uses for a stated remainder
               (BuildBlockingContext's "+N more distinct blocking incidents"): a surface that renders only
               rows must not be able to read this document as complete. */
            context.Details.Add(new AlertDetailItem
            {
                Heading = string.Create(CultureInfo.InvariantCulture,
                    $"+{remaining:N0} more collectors not listed (see get_collector_cost)")
            });
        }

        return context;
    }

    /// <summary>
    /// The fleet-sweep rollup's rows as an <see cref="AlertContext"/> (#3834) — the digest's argument applied
    /// to the second document: additive beside the prose, one item per thing that HAPPENED, every cap the
    /// prose applies applied here with its remainder stated as a row.
    ///
    /// <para>Band transitions come first because the rollup's own headline ranks them first, then the watch
    /// items that opened and closed, then the would-have-paged ledger's families — the three lists a reader
    /// scans. The rollup's aggregate counts (sweeps, muted sweeps, liveness incidents, unreadable items) lead
    /// as a single summary item rather than being spread across the rows: they describe the WINDOW, not any
    /// one row in it, and a surface that renders rows alone would otherwise lose the fact that some covered
    /// sweeps could not prove their instruments — quiet is not clean, and that sentence has to survive into
    /// the structure.</para>
    /// </summary>
    internal static AlertContext BuildFleetSweepRollupContext(
        FleetSweepRollupFacts facts, DateTime spanStartUtc, DateTime spanEndUtc)
    {
        var context = new AlertContext();

        /* The window and its aggregates as one leading item — the frame the #2506 echo discipline requires a
           report to carry, in the structure as well as in the sentence: a report that does not say what
           window it covers invites the reader to assume a different one. */
        var summary = new AlertDetailItem
        {
            Heading = "Rollup window",
            Fields =
            {
                ("Window start (UTC)", string.Create(CultureInfo.InvariantCulture, $"{spanStartUtc:o}")),
                ("Window end (UTC)", string.Create(CultureInfo.InvariantCulture, $"{spanEndUtc:o}")),
                ("Sweeps", string.Create(CultureInfo.InvariantCulture, $"{facts.Sweeps:N0}")),
                ("Band transitions", string.Create(CultureInfo.InvariantCulture, $"{facts.Transitions.Count:N0}")),
                ("Watch opened", string.Create(CultureInfo.InvariantCulture, $"{facts.Opened.Count:N0}")),
                ("Watch closed", string.Create(CultureInfo.InvariantCulture, $"{facts.Closed.Count:N0}")),
                ("Liveness incidents", string.Create(CultureInfo.InvariantCulture, $"{facts.LivenessIncidents:N0}")),
                ("Muted sweeps", string.Create(CultureInfo.InvariantCulture, $"{facts.MutedSweeps:N0}")),
                ("Unreadable items", string.Create(CultureInfo.InvariantCulture, $"{facts.UnreadableItems:N0}")),
            }
        };

        if (facts.NewestBands.Count > 0)
        {
            summary.Fields.Add(("Fleet as of newest readable sweep", string.Join(", ", facts.NewestBands.Select(b =>
                string.Create(CultureInfo.InvariantCulture, $"{b.Key} {b.Value}")))));
        }

        context.Details.Add(summary);

        var listedTransitions = 0;
        foreach (var transition in facts.Transitions)
        {
            if (listedTransitions >= MaxListedRollupTransitions)
            {
                break;
            }

            var item = new AlertDetailItem
            {
                Heading = string.Create(CultureInfo.InvariantCulture, $"Band transition: {transition.Server}"),
                Fields =
                {
                    ("Server", transition.Server),
                    ("From", transition.From),
                    ("To", transition.To),
                }
            };
            if (transition.Reason is not null)
            {
                item.Fields.Add(("Reason", transition.Reason));
            }

            context.Details.Add(item);
            listedTransitions++;
        }

        if (facts.Transitions.Count > listedTransitions)
        {
            context.Details.Add(new AlertDetailItem
            {
                Heading = string.Create(CultureInfo.InvariantCulture,
                    $"+{facts.Transitions.Count - listedTransitions:N0} more band transitions (see the web timeline)")
            });
        }

        AppendWatchItems(context, "opened", facts.Opened);
        AppendWatchItems(context, "closed", facts.Closed);

        /* The ledger only exists when a covered sweep ran muted; its rows are what the silence cost, and the
           prose renders them per family with the server names capped. Same shape here. */
        foreach (var family in facts.Ledger)
        {
            var servers = string.Join(", ", family.Servers.Take(MaxListedRollupLedgerServers));
            if (family.Servers.Count > MaxListedRollupLedgerServers)
            {
                servers += string.Create(CultureInfo.InvariantCulture,
                    $" +{family.Servers.Count - MaxListedRollupLedgerServers:N0} more servers");
            }

            context.Details.Add(new AlertDetailItem
            {
                Heading = string.Create(CultureInfo.InvariantCulture, $"Would have paged: {family.Family}"),
                Fields =
                {
                    ("Family", family.Family),
                    ("Rows", string.Create(CultureInfo.InvariantCulture, $"{family.Rows:N0}")),
                    ("Servers", servers),
                }
            });
        }

        return context;
    }

    /// <summary>One watch-event section's rows ("opened" or "closed"), capped and with the remainder stated
    /// as its own heading-only item — <see cref="AppendWatchSection"/>'s discipline, in structure.</summary>
    private static void AppendWatchItems(
        AlertContext context, string verb, IReadOnlyList<RollupWatchEvent> events)
    {
        var listed = 0;
        foreach (var item in events)
        {
            if (listed >= MaxListedRollupWatchEvents)
            {
                break;
            }

            context.Details.Add(new AlertDetailItem
            {
                Heading = string.Create(CultureInfo.InvariantCulture, $"Watch {verb}: {item.ItemKey}"),
                Fields =
                {
                    ("Item", item.ItemKey),
                    ("Subject", item.Subject),
                    ("Condition", item.Condition),
                }
            });
            listed++;
        }

        if (events.Count > listed)
        {
            context.Details.Add(new AlertDetailItem
            {
                Heading = string.Create(CultureInfo.InvariantCulture,
                    $"+{events.Count - listed:N0} more watch items {verb} (see the watch-item worklist)")
            });
        }
    }

    /// <summary>
    /// The analysis singles digest's rows as an <see cref="AlertContext"/> (#3834) — the third document, on the
    /// same terms: additive beside the prose, the alert's own ranking preserved, every cap's remainder stated
    /// as a row.
    ///
    /// <para>One item per top mover by severity, each carrying the KEY a page would have carried (the
    /// alert-history <c>metric_name</c> and the story hash <c>get_analysis_findings</c> resolves), the gate's
    /// reason and the #1140 dedup fingerprints — which is the whole point of structuring this one: an operator
    /// promoting a single to a drill-down needs those identifiers by name, and an automation consuming
    /// <c>{{context_json}}</c> was previously left to parse them out of a sentence. The by-family blocks follow
    /// as one item per family, the per-family server list capped as the prose caps it.</para>
    ///
    /// <para>The dedup keys ride as a FIELD rather than as <see cref="AlertContext.Incidents"/>: these are the
    /// fingerprints of OTHER alerts' findings, quoted so they can be looked up, not incidents of this report —
    /// and populating Incidents here would enter this document into per-event splitting and the incident
    /// delivery filter, which is a paging mechanism this report deliberately stays outside of.</para>
    /// </summary>
    internal static AlertContext BuildAnalysisSinglesDigestContext(AnalysisSinglesDigestFacts facts)
    {
        var context = new AlertContext();

        if (facts.Held > 0)
        {
            context.Details.Add(new AlertDetailItem
            {
                Heading = "Held back from paging",
                Fields =
                {
                    ("Held alerts", string.Create(CultureInfo.InvariantCulture, $"{facts.Held:N0}")),
                    ("Groups", string.Create(CultureInfo.InvariantCulture, $"{facts.HeldGroups.Count:N0}")),
                }
            });
            /* One record-shaped detail, one record per group (#7086): 40 groups as 40 field items cost 80 of a Slack
               message's 50 blocks and pushed the singles off it, while records pack into a few sections under the
               3,000 character cap (and into one fact per group on a Teams card, the same line an email shows). The line
               is the one the prose document uses, so the two cannot drift. */
            var heldRecords = new AlertDetailItem { Heading = "Held groups" };
            var ordinal = 0;
            foreach (var group in facts.HeldGroups.Take(MaxListedHeldGroups))
            {
                ordinal++;
                heldRecords.Records.Add(new AlertDetailRecord(ordinal, HeldGroupLine(group), new List<(string Label, string Text)>()));
            }
            context.Details.Add(heldRecords);
            if (facts.HeldGroups.Count > MaxListedHeldGroups)
            {
                context.Details.Add(new AlertDetailItem
                {
                    Heading = string.Create(CultureInfo.InvariantCulture,
                        $"+{facts.HeldGroups.Count - MaxListedHeldGroups:N0} more held groups, not listed")
                });
            }
        }

        if (facts.Singles == 0)
        {
            return context;
        }

        context.Details.Add(new AlertDetailItem
        {
            Heading = "Singles summary",
            Fields =
            {
                ("Singles", string.Create(CultureInfo.InvariantCulture, $"{facts.Singles:N0}")),
                ("Servers", string.Create(CultureInfo.InvariantCulture, $"{facts.SingleServers:N0}")),
                ("Ledger rows", string.Create(CultureInfo.InvariantCulture, $"{facts.Rows:N0}")),
                ("Families", string.Create(CultureInfo.InvariantCulture, $"{facts.Families.Count:N0}")),
            }
        });

        var rank = 0;
        foreach (var single in facts.TopMovers)
        {
            rank++;
            var item = new AlertDetailItem
            {
                Heading = string.Create(CultureInfo.InvariantCulture, $"#{rank} {single.Server}: {single.Family}"),
                Fields =
                {
                    ("Server", single.Server),
                    ("Family", single.Family),
                    ("Key", single.Key),
                    ("Severity", string.Create(CultureInfo.InvariantCulture, $"{single.Severity:F2}")),
                    ("Last recorded (UTC)", string.Create(CultureInfo.InvariantCulture, $"{single.LastRecordedUtc:o}")),
                }
            };
            if (!string.IsNullOrEmpty(single.Reason))
            {
                item.Fields.Add(("Routing reason", single.Reason));
            }
            if (single.DedupKeys.Count > 0)
            {
                item.Fields.Add(("Dedup keys", string.Join(", ", single.DedupKeys)));
            }

            context.Details.Add(item);
        }

        if (facts.Singles > facts.TopMovers.Count)
        {
            context.Details.Add(new AlertDetailItem
            {
                Heading = string.Create(CultureInfo.InvariantCulture,
                    $"+{facts.Singles - facts.TopMovers.Count:N0} more singles below the top {MaxListedSinglesMovers}, listed by family")
            });
        }

        foreach (var family in facts.Families)
        {
            var item = new AlertDetailItem
            {
                Heading = string.Create(CultureInfo.InvariantCulture, $"Family: {family.Family}"),
                Fields =
                {
                    ("Singles", string.Create(CultureInfo.InvariantCulture, $"{family.Singles:N0}")),
                    ("Servers", string.Create(CultureInfo.InvariantCulture, $"{family.Servers.Count:N0}")),
                }
            };

            foreach (var server in family.Servers.Take(MaxListedSinglesServersPerFamily))
            {
                var keys = string.Join("; ", server.Singles.Take(MaxListedSinglesPerServer).Select(s =>
                    string.Create(CultureInfo.InvariantCulture, $"{s.Key} {s.Severity:F2}")));
                if (server.Singles.Count > MaxListedSinglesPerServer)
                {
                    keys += string.Create(CultureInfo.InvariantCulture,
                        $" +{server.Singles.Count - MaxListedSinglesPerServer:N0} more");
                }

                item.Fields.Add((server.Server, keys));
            }

            if (family.Servers.Count > MaxListedSinglesServersPerFamily)
            {
                item.Fields.Add(("Not listed",
                    string.Create(CultureInfo.InvariantCulture,
                        $"+{family.Servers.Count - MaxListedSinglesServersPerFamily:N0} more servers")));
            }

            context.Details.Add(item);
        }

        return context;
    }

    /* ------------------------- #3466 lane 4: the fleet sweep's daily rollup ------------------------- */

    /// <summary>
    /// FLEET-level (#3466 lane 4): the fleet sweep's DAILY CHANNEL ROLLUP - one message, at most once per
    /// <see cref="FleetSweepRollupInterval"/>, summarizing the trailing day of sweeps: the band transitions,
    /// the watch items that opened and closed, the sweeps that could not prove their instruments, and -
    /// whenever any covered sweep ran under the alert master switch - the would-have-paged ledger those
    /// sweeps carried, rendered explicitly so the operator sees what the silence cost. The digest machinery
    /// reused whole (#3448's publish leg, per the spec): the same daily-interval dedup, the same
    /// empty-sends-nothing gate, the same declared INFO arm, the same shared mute seam, the same funnel.
    ///
    /// <para><b>Gated on the master switch up front, before the first store read (#3464)</b> - and here the
    /// gate IS the delivery contract rather than merely joining it: the sweep ENGINE deliberately keeps
    /// running under master-off (the muted-mode contract - the report surface is never blinded), so this
    /// method is the one and only place the sweep feature touches a channel, and master-off means it
    /// touches nothing. The gate does not consume the interval, so re-enabling does not leave a day of
    /// silence behind it: the first tick after re-enable delivers a rollup covering ITS trailing day,
    /// muted sweeps included.</para>
    ///
    /// <para><b>The catch-up semantics are deliberately narrow, and stated so nobody widens them by
    /// accident.</b> A rollup only ever covers the trailing day. A mute longer than a day therefore has
    /// muted days that never get a channel post of their own - by design: a post recapping an unbounded
    /// backlog would be either unbounded or silently truncated, and the flood it delivers on re-enable is
    /// the exact thing an operator's mute usually exists to prevent. The sweep documents are the PERMANENT
    /// record - every muted sweep stands in the web feed and <c>get_sweep_reports</c> with its mute header
    /// and its ledger, for as long as retention holds it - and the first post-re-enable rollup states how
    /// many of ITS covered sweeps ran muted, so the operator is told there is history to read rather than
    /// left to discover it.</para>
    ///
    /// <para>Called from the worker's hourly store-metrics tick beside the collector-cost evaluation; 23 of
    /// every 24 ticks cost one dictionary lookup, and the first tick after a start costs one stamp read
    /// instead of a re-announcement (#3580 — <see cref="DocumentDeliveredInsideIntervalAsync"/>). Testable
    /// through <see cref="ApplyFleetSweepRollupAsync"/> with a recording deliverer, a controllable clock and
    /// an in-memory stamp store.</para>
    /// </summary>
    public async Task EvaluateFleetSweepRollupAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        /* #3464: the master gate before the first store read - the EvaluateCollectorCostAsync shape.
           ALSO consulted inside the apply, like every sibling, so a direct caller cannot skip it. */
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        var now = _utcNow();
        /* #3580: delivered-today, memory first and the stamp when memory cannot answer. */
        if (await DocumentDeliveredInsideIntervalAsync(
                _lastSweepRollup, FleetSweepRollupKey, PgSelfAlertDeliveryStampStore.FleetSweepRollupStateKey,
                FleetSweepRollupInterval, now, "fleet-sweep rollup", cancellationToken))
        {
            return;
        }

        var spanStartUtc = now - FleetSweepRollupInterval;

        List<FleetSweepRun> runs;
        List<FleetSweepLedgerSpanEntry> ledger;
        Dictionary<int, string> serverNames;
        var readClock = Stopwatch.StartNew();
        try
        {
            /* One clock, restarted per read: the failure surface census requires the elapsed a fault
               records to belong to the operation that faulted, not to everything the try ran first. */
            runs = await FleetSweepStore.GetSweepsBySpanForRollupAsync(postgres, spanStartUtc, now, cancellationToken);
            readClock.Restart();
            ledger = await FleetSweepStore.GetWouldHavePagedBySpanAsync(postgres, spanStartUtc, now, cancellationToken);
            readClock.Restart();
            serverNames = await FleetSweepStore.GetSweepServerNamesBySpanAsync(postgres, spanStartUtc, now, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* A failed read skips the tick WITHOUT consuming the interval, and it is counted: the rollup
               posts nothing on an empty day by design, so a fault folded into "empty" would convert an
               unreadable store into a permanently quiet channel - the quiet-is-not-clean misreading at the
               delivery end. The next hourly tick asks again. */
            _logger?.LogDebug(ex, "fleet-sweep rollup read failed after {ElapsedMs} ms", readClock.ElapsedMilliseconds);
            _readFailures?.RecordReadFailure(null, "fleet-sweep rollup self-alert", readClock.ElapsedMilliseconds);
            return;
        }

        await ApplyFleetSweepRollupAsync(runs, ledger, serverNames, spanStartUtc, now, cancellationToken);
    }

    /// <summary>
    /// The apply half of <see cref="EvaluateFleetSweepRollupAsync"/>, split out so the fire/dedup lifecycle
    /// is unit-testable with a recording deliverer, a controllable clock and fixture rows - the
    /// <see cref="ApplyCollectorCostDigestAsync"/> shape, seam for seam.
    ///
    /// <para><b>A day with nothing to say posts NOTHING - not a one-line all-clear.</b> Argued rather than
    /// assumed, because the alternative is defensible and was considered: the digest precedent is exact
    /// ("empty sends nothing" - a message that says a read returned no rows is the channel noise #3443
    /// exists to end), and the owner's cadence ruling names the failure mode (report-class content in a
    /// paging channel trains operators to ignore the channel). The clincher is quiet-is-not-clean: an
    /// honest all-clear would have to carry the instrument-liveness proof behind it, and a daily post
    /// carrying proof-of-quiet is a report card - the exact thing the ruling bounds. The affirmative
    /// all-clear already exists where it can afford its evidence: the web feed, every sweep, at full
    /// cadence, each document proving its own instruments. Channel silence is therefore backed by
    /// instrument-proved quiet on the record surface, never by absence. And a quiet day does not consume
    /// the interval, so the first day with something to say is not delayed by the quiet day evaluated
    /// before it.</para>
    ///
    /// <para><b>What counts as something to say</b> is <see cref="FleetSweepRollupFacts.HasReportableContent"/>:
    /// a band transition, a watch item opening or closing, a sweep that could not prove its instruments, a
    /// sweep document that did not parse (an unreadable day must not read as a quiet one), or any covered
    /// sweep having run under master-off - the last one reportable even with an EMPTY ledger, because
    /// "muted, and nothing would have paged" is a statement the operator is owed where silence would read
    /// as "nothing was checked".</para>
    ///
    /// <para><b>No resolution edge, no severity override</b> - the digest's reasoning verbatim: a rollup is
    /// a measurement of a period, not a condition, and it fires with <c>severity: null</c> so the
    /// per-metric map's DECLARED INFO arm decides (#3443's precedent - declared rather than left to the
    /// identical fall-through, so the next #1136/#2090-style sweep cannot "fix" it into a WARNING). Muted
    /// through the shared seam like every sibling.</para>
    /// </summary>
    internal async Task ApplyFleetSweepRollupAsync(
        IReadOnlyList<FleetSweepRun> runs,
        IReadOnlyList<FleetSweepLedgerSpanEntry> ledger,
        IReadOnlyDictionary<int, string> serverNames,
        DateTime spanStartUtc,
        DateTime spanEndUtc,
        CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        var now = _utcNow();
        if (await DocumentDeliveredInsideIntervalAsync(
                _lastSweepRollup, FleetSweepRollupKey, PgSelfAlertDeliveryStampStore.FleetSweepRollupStateKey,
                FleetSweepRollupInterval, now, "fleet-sweep rollup", cancellationToken))
        {
            return;
        }

        var facts = ExtractRollupFacts(runs, ledger, serverNames);
        if (!facts.HasReportableContent)
        {
            return;
        }

        var (shortMessage, detail) = RenderFleetSweepRollup(facts, spanStartUtc, spanEndUtc);

        /* #3580: stamped after the fire, and only on a delivery not reported failed — the digest's rule. */
        var delivery = await FireAsync(
            StoreKey(FleetSweepRollupKey), _storeLabel, FleetSweepRollupMetric,
            currentValue: facts.Sweeps.ToString(CultureInfo.InvariantCulture),
            /* There is no threshold - the digest's exact posture, stated in the string because the NOT NULL
               column demands a value and "report" is the honest one. */
            thresholdValue: "no threshold (report)",
            detail: detail,
            /* No override: the per-metric map's declared INFO arm decides. See the remarks. */
            severity: null,
            shortMessage: shortMessage,
            /* The count of sweeps the rollup covers - a genuine whole number (AlertMetricClassifier renders
               it as a count, the digest's shape). */
            numericCurrentValue: facts.Sweeps,
            numericThresholdValue: 0,
            cancellationToken,
            /* #3834: the digest's structured rows, on the same terms — see BuildFleetSweepRollupContext. */
            context: BuildFleetSweepRollupContext(facts, spanStartUtc, spanEndUtc),
            scheduledReport: true);

        await RecordDocumentDeliveredAsync(
            _lastSweepRollup, FleetSweepRollupKey, PgSelfAlertDeliveryStampStore.FleetSweepRollupStateKey,
            delivery, FleetSweepRollupInterval, now, "fleet-sweep rollup", cancellationToken);
    }

    /* ------------------------- #7041: the scheduled Daily Health Report ------------------------- */

    /// <summary>
    /// The metric name the Daily Health Report fires under (#7041). A WEBHOOK AUTOMATION KEY like its siblings (family
    /// <c>reports</c>, declared INFO), so it is a const and must stay stable across releases. A route or a mute rule keyed on it
    /// chooses the channels and recipients, or silences the report.
    /// </summary>
    internal const string DailyHealthReportMetric = "Daily Health Report";

    /// <summary>Fleet-level key, non-numeric so it never collides with a real server_id (the <see cref="DiskKey"/> shape).</summary>
    private const string DailyHealthReportKey = "dailyhealthreport";

    /// <summary>When the report was last known DELIVERED, a cache of the stamp (the <see cref="_lastSweepRollup"/> idiom).</summary>
    private readonly ConcurrentDictionary<string, DateTime> _lastDailyReport = new();

    /// <summary>
    /// How long after a failed build or a failed send the next attempt waits. The check rides the 15-second sweep, and a build reads the
    /// store for every server, so a store that cannot answer must not be asked again every tick.
    /// </summary>
    internal static readonly TimeSpan DailyReportRetryDelay = TimeSpan.FromMinutes(5);

    private DateTime _nextDailyReportAttemptUtc = DateTime.MinValue;

    /// <summary>The longest <c>Text</c> a chat or webhook post carries. Teams rejects a card near 28 KB, so a long fleet's text is cut at a line and points at the email and the web page.</summary>
    internal const int DailyReportMaxTextLength = 10_000;

    /// <summary>Where the report is built from. Null (a test harness, or a build with no builder) means the report is never sent.</summary>
    internal IDailyHealthReportSource? DailyReportSource { get; set; }

    /// <summary>The report's settings, read live so a store edit takes effect on the next check. Null means off.</summary>
    internal Func<DailyHealthReportSchedule>? DailyReportSchedule { get; set; }

    /// <summary>
    /// The scheduled send (#7041), called on every sweep tick (15 seconds): the due check is the only cost until a report is due. The
    /// report is due at the first check at or after <c>send_at</c> local time in the report's zone, so a service that was down at
    /// <c>send_at</c> sends when it is back the same local day. One report per local day: the delivered-today stamp
    /// (<see cref="PgSelfAlertDeliveryStampStore.DailyHealthReportStateKey"/>) holds the instant of the last delivery and is
    /// compared by local date. A failed delivery writes no stamp, so the next attempt (after <see cref="DailyReportRetryDelay"/>)
    /// retries the same day. Never backfills: a missed day is not sent late on the next one. A store that cannot answer the stamp read
    /// falls back to process memory, which re-sends once after a restart, the same fail-open rule the rollup has.
    /// </summary>
    public async Task EvaluateDailyHealthReportAsync(CancellationToken cancellationToken)
    {
        var source = DailyReportSource;
        if (DailyReportSchedule?.Invoke() is not { Enabled: true } schedule || source is null || !_settings.AlertsEnabled)
        {
            return;
        }

        var now = _utcNow();
        if (!schedule.IsDue(now) || now < _nextDailyReportAttemptUtc)
        {
            return;
        }

        if (await DailyReportDeliveredTodayAsync(schedule, now, cancellationToken))
        {
            return;
        }

        DailyHealthReportRendered report;
        var buildClock = Stopwatch.StartNew();
        try
        {
            report = await source.BuildAsync(schedule.MostRecentSendAtUtc(now), cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* A failed build consumes nothing: the next attempt is DailyReportRetryDelay away, the same day. */
            _nextDailyReportAttemptUtc = now + DailyReportRetryDelay;
            _logger?.LogWarning(ex, "Daily health report build failed after {ElapsedMs} ms; trying again in {Delay}", buildClock.ElapsedMilliseconds, DailyReportRetryDelay);
            _readFailures?.RecordReadFailure(null, "daily-health-report self-alert", buildClock.ElapsedMilliseconds);
            return;
        }

        var delivery = await DeliverDailyHealthReportAsync(report, schedule.Title, cancellationToken);
        await RecordDailyReportDeliveredAsync(delivery, now, cancellationToken);
    }

    /// <summary>
    /// Sends one built report through the normal alert pipeline: the metric <see cref="DailyHealthReportMetric"/> at the declared INFO tier,
    /// so notification routes choose the channels and recipients and a mute rule on the metric mutes it. Email carries the report's own HTML
    /// page and subject; Slack, Teams and the webhook carry its text. Does not touch the delivered-today stamp, so
    /// <c>send_daily_health_report_now</c> shares this and leaves the day's scheduled report alone.
    /// </summary>
    internal Task<AlertDelivery?> DeliverDailyHealthReportAsync(
        DailyHealthReportRendered report, string title, CancellationToken cancellationToken) =>
        FireAsync(
            StoreKey(DailyHealthReportKey), _storeLabel, DailyHealthReportMetric,
            currentValue: report.ServerCount.ToString(CultureInfo.InvariantCulture),
            thresholdValue: "no threshold (report)",
            detail: CapDailyReportText(report.Text),
            severity: null,
            shortMessage: report.Subject,
            numericCurrentValue: report.ServerCount,
            numericThresholdValue: 0,
            cancellationToken,
            /* A once-a-day document has no repeat to throttle: the per-(server, metric) delivery cooldown would otherwise mute the
               scheduled send for 15 minutes after a manual one and the day's report would never go out (#7041). */
            context: new AlertContext { EmailHtmlBody = report.Html, EmailSubject = report.Subject, EscalationBypassesCooldown = true },
            scheduledReport: true,
            displayName: title);

    /// <summary>
    /// The manual send (#7041, <c>send_daily_health_report_now</c>): builds the report for the period that ended at the most recent
    /// <c>send_at</c> and sends it through <see cref="DeliverDailyHealthReportAsync"/>. Never reads or writes the delivered-today stamp or
    /// the retry delay, so the day's scheduled report is unaffected. Works while the report is off; refused while the alert master switch
    /// is off, like every other alert delivery. A build failure propagates to the tool, which reports it.
    /// </summary>
    internal async Task<Mcp.DailyHealthReportSendResult> SendDailyHealthReportNowAsync(CancellationToken cancellationToken)
    {
        var source = DailyReportSource;
        if (source is null || DailyReportSchedule is not { } scheduleSource)
        {
            return Mcp.DailyHealthReportSendResult.Refused("not_available", "This service has no Daily Health Report builder.");
        }

        if (!_settings.AlertsEnabled)
        {
            return Mcp.DailyHealthReportSendResult.Refused("alerts_disabled", "The alert master switch is off, so no alert is delivered.");
        }

        var schedule = scheduleSource();
        var periodEnd = schedule.MostRecentSendAtUtc(_utcNow());
        var report = await source.BuildAsync(periodEnd, cancellationToken);
        var delivery = await DeliverDailyHealthReportAsync(report, schedule.Title, cancellationToken);
        return new Mcp.DailyHealthReportSendResult(true, null, null, periodEnd, report.ServerCount, delivery?.Channel ?? "unreported");
    }

    /// <summary>Cuts the report text at a line break under <see cref="DailyReportMaxTextLength"/> and says where the rest is.</summary>
    internal static string CapDailyReportText(string text)
    {
        if (text.Length <= DailyReportMaxTextLength)
        {
            return text;
        }

        var cut = text.LastIndexOf('\n', DailyReportMaxTextLength - 1);
        if (cut < DailyReportMaxTextLength / 2)
        {
            /* A hard cut lands on a whole text element: a split surrogate pair reaches the chat as U+FFFD (#3625). */
            cut = McpHelpers.TextElementCutLength(text, DailyReportMaxTextLength);
        }

        return text[..cut].TrimEnd() + "\n(Shortened for chat. The email and the web page carry the full report.)";
    }

    /// <summary>
    /// Whether a report was already delivered on today's local date: process memory first, the stamp when memory cannot answer. A stamp
    /// that cannot be read leaves the answer as "not delivered" (fail open, counted once), the rollup's rule.
    /// </summary>
    private async Task<bool> DailyReportDeliveredTodayAsync(DailyHealthReportSchedule schedule, DateTime now, CancellationToken cancellationToken)
    {
        if (!_lastDailyReport.TryGetValue(DailyHealthReportKey, out var known))
        {
            known = NoDeliveryKnown;
            if (_deliveryStamps is not null)
            {
                var stampClock = Stopwatch.StartNew();
                try
                {
                    known = await _deliveryStamps.GetDeliveredAtUtcAsync(
                        PgSelfAlertDeliveryStampStore.DailyHealthReportStateKey, cancellationToken) ?? NoDeliveryKnown;
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    _logger?.LogWarning(ex,
                        "Daily health report delivery stamp could not be read after {ElapsedMs} ms; gating on process memory from here, which re-sends once per restart until the store answers",
                        stampClock.ElapsedMilliseconds);
                    _readFailures?.RecordReadFailure(null, "daily-health-report delivery-stamp self-alert", stampClock.ElapsedMilliseconds);
                }
            }

            _lastDailyReport[DailyHealthReportKey] = known;
        }

        return known != NoDeliveryKnown && schedule.LocalDate(known) == schedule.LocalDate(now);
    }

    /// <summary>
    /// Stamps a delivery, memory first and then the store, unless nothing reached a reader because every channel failed, was throttled by
    /// the delivery cooldown or was folded onto another delivery (the next attempt retries). A muted or unconfigured send is still the
    /// day's delivery: there is nothing to retry. A not-delivered attempt also waits <see cref="DailyReportRetryDelay"/>.
    /// </summary>
    private async Task RecordDailyReportDeliveredAsync(AlertDelivery? delivery, DateTime now, CancellationToken cancellationToken)
    {
        if (delivery is { Channel: AlertDelivery.ChannelFailed or AlertDelivery.ChannelThrottled or AlertDelivery.ChannelFolded })
        {
            _nextDailyReportAttemptUtc = now + DailyReportRetryDelay;
            LogDocumentDeliveryFailure("daily health report", delivery.SendError ?? $"not delivered ({delivery.Channel})", now);
            return;
        }

        LogDocumentDeliveryRecovered("daily health report");
        _lastDailyReport[DailyHealthReportKey] = now;
        if (_deliveryStamps is null)
        {
            return;
        }

        try
        {
            await _deliveryStamps.RecordDeliveredAtUtcAsync(PgSelfAlertDeliveryStampStore.DailyHealthReportStateKey, now, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: a stamp WRITE, not a condition read. */
            _logger?.LogWarning(ex,
                "The daily health report went out but its stamp could not be persisted; process memory gates it until the next restart, which will re-send it");
        }
    }

    /* ------------------------- #5450: the daily retained-history audit ------------------------- */

    /// <summary>
    /// The alert metric name for the daily retained-history audit (#5450, proposal 3). A WEBHOOK AUTOMATION KEY
    /// like its siblings, so it is a const and must stay stable across releases.
    /// </summary>
    internal const string CollectionGapsInHistoryMetric = "Collection Gaps In History";

    /// <summary>Fleet-level key, non-numeric so it never collides with a real server_id (the DiskKey shape).</summary>
    private const string CollectionHistoryAuditKey = "collectionhistoryaudit";

    /// <summary>The audit's day grid: one slot a day, at <see cref="CollectionHistoryAudit.DueTimeOfDay"/>.</summary>
    internal static readonly TimeSpan HistoryAuditInterval = TimeSpan.FromDays(1);

    /// <summary>The slot of the latest audit pass, the <see cref="_lastSweepRollup"/> idiom: a cache of the stamp.</summary>
    private readonly ConcurrentDictionary<string, DateTime> _lastHistoryAudit = new();

    /// <summary>Reads one rollup's hour buckets between the bounds; null when the relation does not exist.</summary>
    internal delegate Task<IReadOnlyList<CollectionHistoryAudit.HourBucket>?> HistoryRollupReader(
        CollectionHistoryAudit.Rollup rollup, DateTime fromUtc, DateTime toUtc, CancellationToken cancellationToken);

    /// <summary>
    /// FLEET-level (#5450): the DAILY RETAINED-HISTORY AUDIT. Once per UTC day, on the first pass at or after 03:00Z,
    /// reads each source's per-hour counts for the previous UTC day and the seven days before it, and raises at most
    /// ONE "Collection Gaps In History" Warning naming the flagged hour ranges. The self-monitor alerts run inside
    /// the service, so an outage the service was not alive for, and a degraded collection whose rows still arrive
    /// every hour, are only visible afterwards, in what the store retained. Quiet when nothing is flagged. The
    /// sources, the tests and why they are these are on <see cref="CollectionHistoryAudit"/>.
    ///
    /// <para><b>Once a day, across restarts.</b> The <see cref="DocumentDeliveredInsideIntervalAsync"/> gate over the
    /// delivery stamp store, as the daily documents use, with the slot pinned to 03:00Z of the day: a restart later
    /// that day reads the stamp and does nothing. A quiet day and a delivered one both stamp; only a delivery the
    /// deliverer reported failed does not, so the next tick retries.</para>
    ///
    /// <para><b>Every source read, or absent, before the day is done (M2 of the #5461 review).</b> A source whose read
    /// failed, or that has no bucket at or after the audited day's 23:00 bucket (not ready; the read runs up to the
    /// current hour, so a hole across midnight is judged as soon as collection resumes), is retried on the later
    /// ticks, and only those sources are re-read; the findings so far are held in memory and nothing is raised or
    /// stamped until every source has been read or is absent. The audit gives up on a source at the next day's 03:00Z
    /// slot, with one warning naming it, and raises what it has, the alert text naming each source not read. A source
    /// that was read but never became ready keeps its flagged hours (an hour with no rows counts as 0): they reach
    /// the give-up alert, marked as not complete. A give-up with no flagged hours at all raises nothing and leaves the
    /// warning in the log. The held state is process memory: a restart starts the day over, and a day whose retries a
    /// restart ended is not audited again.</para>
    ///
    /// <para><b>One alert per audited day (M1 of the #5461 round 2 review).</b> The audit day is in the alert's
    /// delivery key, so the give-up alert for day D and the audit of day D+1 in the same tick are two incidents: the
    /// deliverer's cooldown falls back to the (server key, metric) pair for a self-alert, and with one key for both
    /// days it would throttle the second.</para>
    ///
    /// <para><b>Days missed while the service was down are not audited (L4).</b> Only the previous UTC day is. Down
    /// from late evening to the next morning leaves the earlier day unaudited, which is accepted: Collection Gap At
    /// Start reports that down window itself on the restart.</para>
    ///
    /// <para><b>Cost.</b> One aggregate per source, with a range predicate on <c>bucket</c> and a 60 s deadline. A read
    /// that times out or fails logs one warning, is counted in the alert-read-failure census, and leaves THAT source
    /// unread; the audit goes on with the others.</para>
    /// </summary>
    public async Task EvaluateCollectionHistoryAuditAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        /* #10227: a store at the legacy Query Store hourly's freeze point does not audit it, and neither does a store that could not be measured. */
        var rollups = CollectionHistoryAudit.RollupsFor(
            await CollectionHistoryAudit.ReadLegacyQueryStoreHourlyFreezeAsync(postgres, cancellationToken));

        await ApplyCollectionHistoryAuditAsync(
            (rollup, from, to, token) => CollectionHistoryAudit.ReadAsync(postgres, rollup, from, to, token),
            rollups, cancellationToken);
    }

    /// <summary>One audit day's held state: the sources read so far and the findings of the ones that flagged.</summary>
    private sealed class HistoryAuditDay
    {
        public HistoryAuditDay(DateTime day) => Day = day;

        public DateTime Day { get; }

        public HashSet<string> Done { get; } = new(StringComparer.Ordinal);

        public Dictionary<string, IReadOnlyList<CollectionHistoryAudit.FlaggedRange>> Findings { get; } = new(StringComparer.Ordinal);

        /// <summary>The ranges of a source that was read but not ready, from its latest read: raised only if the
        /// audit gives up on it (H1 of the #5461 round 2 review).</summary>
        public Dictionary<string, IReadOnlyList<CollectionHistoryAudit.FlaggedRange>> Unsettled { get; } = new(StringComparer.Ordinal);
    }

    /// <summary>The day being retried: set while a source of the audited day is unread, null otherwise.</summary>
    private HistoryAuditDay? _historyAuditDay;

    /// <summary>
    /// The audit with its reads handed in, so the gate, the one-alert rule and the failure isolation are
    /// unit-testable with a controllable clock and fixture buckets.
    /// </summary>
    internal async Task ApplyCollectionHistoryAuditAsync(
        HistoryRollupReader read, IReadOnlyList<CollectionHistoryAudit.Rollup> rollups, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        var now = _utcNow();

        /* A day with unread sources is retried until the next day's slot, then given up on. */
        var held = _historyAuditDay;
        if (held is not null && now >= held.Day.AddDays(2) + CollectionHistoryAudit.DueTimeOfDay)
        {
            await GiveUpOnHistoryAuditDayAsync(held, rollups, cancellationToken);
            held = null;
            _historyAuditDay = null;
        }

        if (held is null)
        {
            if (now.TimeOfDay < CollectionHistoryAudit.DueTimeOfDay)
            {
                return;
            }

            if (await DocumentDeliveredInsideIntervalAsync(
                    _lastHistoryAudit, CollectionHistoryAuditKey, PgSelfAlertDeliveryStampStore.HistoryAuditStateKey,
                    HistoryAuditInterval, now, "collection-history audit", cancellationToken))
            {
                return;
            }

            /* Nothing known (no stamp, or none readable) anchors the slot grid on 03:00Z of today instead of on this
               instant, so the next day's audit is due at 03:00Z and not a day after whenever this one happened to run. */
            if (!_lastHistoryAudit.TryGetValue(CollectionHistoryAuditKey, out var known) || known == NoDeliveryKnown)
            {
                _lastHistoryAudit[CollectionHistoryAuditKey] =
                    now.Date + CollectionHistoryAudit.DueTimeOfDay - HistoryAuditInterval;
            }

            held = new HistoryAuditDay(now.Date.AddDays(-1));
            _historyAuditDay = held;
        }

        var auditDay = held.Day;
        var from = CollectionHistoryAudit.ReadFrom(auditDay);
        var to = CollectionHistoryAudit.ReadTo(auditDay, now);

        foreach (var rollup in rollups)
        {
            if (held.Done.Contains(rollup.Relation))
            {
                continue;
            }

            IReadOnlyList<CollectionHistoryAudit.HourBucket>? buckets;
            var readClock = Stopwatch.StartNew();
            try
            {
                buckets = await read(rollup, from, to, cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                /* One warning, one count, and on to the next source; this one is retried on a later tick. */
                _logger?.LogWarning(ex,
                    "Collection-history audit could not read {Rollup} after {ElapsedMs} ms; it is retried on a later tick",
                    rollup.Relation, readClock.ElapsedMilliseconds);
                _readFailures?.RecordReadFailure(null, "collection-history audit read", readClock.ElapsedMilliseconds);
                continue;
            }

            if (buckets is null)
            {
                held.Done.Add(rollup.Relation);
                continue;
            }

            var ranges = CollectionHistoryAudit.Analyze(auditDay, buckets);
            if (ranges is null)
            {
                held.Done.Add(rollup.Relation);
                continue;
            }

            if (!CollectionHistoryAudit.IsSettled(auditDay, buckets))
            {
                /* Not ready: no bucket at or after the day's 23:00 bucket yet. Like a failed read, but its ranges are
                   kept: if the audit gives up on it they reach the alert (H1 of the #5461 round 2 review). */
                held.Unsettled[rollup.Relation] = ranges;
                _logger?.LogInformation(
                    "Collection-history audit: {Rollup} has no bucket at or after {Hour:u} yet; it is retried on a later tick",
                    rollup.Relation, auditDay.AddHours(23));
                continue;
            }

            held.Done.Add(rollup.Relation);
            held.Unsettled.Remove(rollup.Relation);
            if (ranges.Count > 0)
            {
                held.Findings[rollup.Relation] = ranges;
            }
        }

        if (rollups.Any(r => !held.Done.Contains(r.Relation)))
        {
            return;
        }

        AlertDelivery? delivery = null;
        var alert = HistoryAuditAlert(held, rollups, Array.Empty<CollectionHistoryAudit.Rollup>());
        if (alert is not null)
        {
            delivery = await FireAsync(
                StoreKey(HistoryAuditDayKey(held.Day)), _storeLabel, CollectionGapsInHistoryMetric,
                alert.ValueText, "half of usual",
                detail: alert.Detail,
                severity: AlertSeverityLevel.Warning,
                shortMessage: alert.ShortMessage,
                numericCurrentValue: alert.Hours, numericThresholdValue: 0,
                cancellationToken);
        }

        _historyAuditDay = null;
        await RecordDocumentDeliveredAsync(
            _lastHistoryAudit, CollectionHistoryAuditKey, PgSelfAlertDeliveryStampStore.HistoryAuditStateKey,
            delivery, HistoryAuditInterval, now, "collection-history audit", cancellationToken);
    }

    /// <summary>
    /// The retries ran out at the next day's slot: one warning naming each source never read, and the one alert for
    /// whatever was read, with the unread sources named in its text. The send keeps no answer and is not retried: the
    /// day is given up on, and the stamp that matters is the new slot's own.
    /// </summary>
    private async Task GiveUpOnHistoryAuditDayAsync(
        HistoryAuditDay held, IReadOnlyList<CollectionHistoryAudit.Rollup> rollups, CancellationToken cancellationToken)
    {
        var unread = rollups.Where(r => !held.Done.Contains(r.Relation)).ToArray();
        _logger?.LogWarning(
            "Collection-history audit gave up on {Rollups} for {Day:yyyy-MM-dd}: they could not be read, or had not caught up, by the next day's slot",
            string.Join(", ", unread.Select(r => r.Relation)), held.Day);

        /* The master switch, consulted here as the sibling applies do (#3464): the caller gated at its top, but this
           member fires on its own and the switch can go off between that check and here. Off: the warning above is
           logged, nothing is raised, and the caller still clears the held day so it is not given up on again. */
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        var alert = HistoryAuditAlert(held, rollups, unread);
        if (alert is null)
        {
            return;
        }

        await FireAsync(
            StoreKey(HistoryAuditDayKey(held.Day)), _storeLabel, CollectionGapsInHistoryMetric,
            alert.ValueText, "half of usual",
            detail: alert.Detail,
            severity: AlertSeverityLevel.Warning,
            shortMessage: alert.ShortMessage,
            numericCurrentValue: alert.Hours, numericThresholdValue: 0,
            cancellationToken);
    }

    /// <summary>
    /// The family key of one audited day's alert, qualified by <see cref="StoreKey"/> at the fire site: the audit day on the fleet key (M1 of the #5461 round 2 review).
    /// Non-numeric like its siblings, so it never parses as a server_id; a self-alert has no incidents, so the
    /// cooldown key is this plus the metric, and two days are two keys.
    /// </summary>
    private static string HistoryAuditDayKey(DateTime auditDay) =>
        CollectionHistoryAuditKey + ":" + auditDay.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);

    /// <summary>The audit alert's pieces, shared by the day's one alert and the give-up alert.</summary>
    private sealed record HistoryAuditAlertText(int Hours, string ValueText, string Detail, string ShortMessage);

    /// <summary>Null when no source flagged an hour: nothing to raise.</summary>
    private static HistoryAuditAlertText? HistoryAuditAlert(
        HistoryAuditDay held, IReadOnlyList<CollectionHistoryAudit.Rollup> rollups,
        IReadOnlyList<CollectionHistoryAudit.Rollup> unread)
    {
        /* A source given up on that was read but never ready contributes what it flagged, marked as not complete. */
        var incomplete = unread
            .Where(r => held.Unsettled.TryGetValue(r.Relation, out var ranges) && ranges.Count > 0)
            .Select(r => r.Relation)
            .ToHashSet(StringComparer.Ordinal);
        var findings = rollups
            .Where(r => held.Findings.ContainsKey(r.Relation) || incomplete.Contains(r.Relation))
            .Select(r => (Rollup: r, Ranges: held.Findings.TryGetValue(r.Relation, out var done) ? done : held.Unsettled[r.Relation]))
            .ToList();
        if (findings.Count == 0)
        {
            return null;
        }

        var hours = CollectionHistoryAudit.FlaggedHours(findings);
        return new HistoryAuditAlertText(
            hours,
            string.Create(CultureInfo.InvariantCulture, $"{hours} {(hours == 1 ? "hour" : "hours")}"),
            CollectionHistoryAudit.Render(held.Day, findings, unread, incomplete),
            string.Create(CultureInfo.InvariantCulture,
                $"{hours} thin {(hours == 1 ? "hour" : "hours")} in retained history on {held.Day:yyyy-MM-dd}"));
    }

    /* ------------------------- #3712: the analysis singles digest ------------------------- */

    /// <summary>
    /// FLEET-level (#3712): the ANALYSIS SINGLES DIGEST — the third daily document, beside the collector-cost
    /// digest and the fleet-sweep rollup: one message, at most once per <see cref="AnalysisSinglesDigestInterval"/>,
    /// naming every analysis finding the corroboration gate routed to the digest in the trailing day —
    /// "Anomaly singles: N across M servers" — grouped by family then server, with the top movers by
    /// severity, each carrying the same dedup keys a page would have carried (design point 3), so an operator
    /// can promote any single to a full drill-down without archaeology.
    ///
    /// <para><b>Why this document exists.</b> The first day the recalibrated engine ran on a large production
    /// fleet it paged forty-plus times in seven hours on anomaly stories at severity 1.5–1.9 and confidence
    /// 0.20–0.35 — lone facts, mostly true and mostly redundant with a page something else had already sent.
    /// <c>AnalysisNotificationService</c> now routes those to the digest road: persisted, visible on the web
    /// and MCP surfaces the instant they fire, recorded in the ledger with the reason, and delivered to no
    /// paging channel. This is the one channel copy that road gets, once a day, as a distribution to read
    /// rather than a card to act on.</para>
    ///
    /// <para><b>The source is the LEDGER, not the findings table</b> (<see cref="AnalysisSinglesDigestReader"/>):
    /// a digest-routed ledger row exists for exactly the findings the gate decided about, one per
    /// fresh-or-worsening story, and it already carries the reason and the fingerprints. Rows are deduplicated
    /// per (server, story) at the newest severity, so a story re-recorded after a restart counts once.</para>
    ///
    /// <para><b>Gated on the master switch up front and inside</b>, like every sibling; <b>empty sends
    /// nothing</b> and does not consume the interval (the rollup's argument verbatim — a report that says a
    /// read returned no rows is the channel noise #3443 exists to end); a failed read <b>skips the tick
    /// WITHOUT consuming the interval</b> and is counted into the #3013 census, because a fault folded into
    /// "no singles today" would convert an unreadable store into a permanently quiet document. Called from the
    /// worker's hourly store-metrics tick beside the two siblings; 23 of every 24 ticks cost one dictionary
    /// lookup. Testable through <see cref="ApplyAnalysisSinglesDigestAsync"/> with a recording deliverer, a
    /// controllable clock and fixture rows.</para>
    /// </summary>
    public async Task EvaluateAnalysisSinglesDigestAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        var now = _utcNow();
        if (await DocumentDeliveredInsideIntervalAsync(
                _lastSinglesDigest, AnalysisSinglesDigestKey, PgSelfAlertDeliveryStampStore.AnalysisSinglesDigestStateKey,
                AnalysisSinglesDigestInterval, now, "analysis singles digest", cancellationToken))
        {
            return;
        }

        var spanStartUtc = now - AnalysisSinglesDigestInterval;

        List<AnalysisSinglesDigestReader.DigestRoutedRow> rows;
        var readClock = Stopwatch.StartNew();
        try
        {
            rows = await AnalysisSinglesDigestReader.GetDigestRoutedRowsAsync(postgres, spanStartUtc, now, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* A failed read skips the tick WITHOUT consuming the interval, and it is counted: the digest posts
               nothing on an empty day by design, so a fault folded into "empty" would convert an unreadable
               store into a permanently quiet document — the quiet-is-not-clean misreading at the delivery
               end. The next hourly tick asks again. */
            _logger?.LogDebug(ex, "analysis singles digest read failed after {ElapsedMs} ms", readClock.ElapsedMilliseconds);
            _readFailures?.RecordReadFailure(null, "analysis singles digest self-alert", readClock.ElapsedMilliseconds);
            return;
        }

        await ApplyAnalysisSinglesDigestAsync(rows, spanStartUtc, now, cancellationToken);
    }

    /// <summary>
    /// The apply half of <see cref="EvaluateAnalysisSinglesDigestAsync"/>, split out so the fire/dedup
    /// lifecycle is unit-testable with a recording deliverer, a controllable clock and fixture rows — the
    /// <see cref="ApplyFleetSweepRollupAsync"/> shape, seam for seam. No resolution edge and no severity
    /// override, for the digest's reason: a report of a period fires with <c>severity: null</c> so the
    /// per-metric map's DECLARED INFO arm decides. Muted through the shared seam like every sibling.
    /// </summary>
    internal async Task ApplyAnalysisSinglesDigestAsync(
        IReadOnlyList<AnalysisSinglesDigestReader.DigestRoutedRow> rows,
        DateTime spanStartUtc,
        DateTime spanEndUtc,
        CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        var now = _utcNow();
        if (await DocumentDeliveredInsideIntervalAsync(
                _lastSinglesDigest, AnalysisSinglesDigestKey, PgSelfAlertDeliveryStampStore.AnalysisSinglesDigestStateKey,
                AnalysisSinglesDigestInterval, now, "analysis singles digest", cancellationToken))
        {
            return;
        }

        var facts = ExtractSinglesDigestFacts(rows);
        if (facts.Singles == 0 && facts.Held == 0)
        {
            return;
        }

        var (shortMessage, detail) = RenderAnalysisSinglesDigest(facts, spanStartUtc, spanEndUtc);

        /* #3580: stamped after the fire, and only on a delivery not reported failed — the digest's rule. */
        var delivery = await FireAsync(
            StoreKey(AnalysisSinglesDigestKey), _storeLabel, AnalysisSinglesDigestMetric,
            currentValue: (facts.Singles + facts.Held).ToString(CultureInfo.InvariantCulture),
            /* There is no threshold — the digest's exact posture, stated in the string because the NOT NULL
               column demands a value and "report" is the honest one. */
            thresholdValue: "no threshold (report)",
            detail: detail,
            /* No override: the per-metric map's declared INFO arm decides. */
            severity: null,
            shortMessage: shortMessage,
            /* The count of distinct singles plus held alerts the digest covers — a genuine whole number
               (AlertMetricClassifier renders it as a count, the digest's shape). */
            numericCurrentValue: facts.Singles + facts.Held,
            numericThresholdValue: 0,
            cancellationToken,
            /* #3834: the digest's structured rows, on the same terms — see
               BuildAnalysisSinglesDigestContext, including why the dedup keys ride as a field rather than
               as Incidents. */
            context: BuildAnalysisSinglesDigestContext(facts),
            scheduledReport: true,
            displayName: AnalysisSinglesDigestTitle);

        await RecordDocumentDeliveredAsync(
            _lastSinglesDigest, AnalysisSinglesDigestKey, PgSelfAlertDeliveryStampStore.AnalysisSinglesDigestStateKey,
            delivery, AnalysisSinglesDigestInterval, now, "analysis singles digest", cancellationToken);
    }

    /// <summary>One uncorroborated finding the digest names: the server, the family (the finding's category,
    /// parsed from its metric name), the KEY a page would have carried (<c>Analysis: {category} [{hash8}]</c> —
    /// the same <c>metric_name</c> the ledger row and <c>get_alert_history</c> spell, and the short story hash
    /// <c>get_analysis_findings</c> resolves), its newest severity, the gate's reason, the #1140 dedup
    /// fingerprints its context carried, and when it was last recorded.</summary>
    internal sealed record AnalysisSingle(
        string Server, string Family, string Key, double Severity, string Reason,
        IReadOnlyList<string> DedupKeys, DateTime LastRecordedUtc);

    /// <summary>One server's singles inside a family block, newest-severity-first.</summary>
    internal sealed record SinglesServer(string Server, IReadOnlyList<AnalysisSingle> Singles);

    /// <summary>One family block: how many singles, on how many servers, and the per-server lines.</summary>
    internal sealed record SinglesFamily(string Family, int Singles, IReadOnlyList<SinglesServer> Servers);

    /// <summary>
    /// Everything one singles digest says, extracted pure from the span's ledger rows — so the empty
    /// decision and the render read one value and the tests drive both with fixtures. <see cref="Singles"/>
    /// is a distinct count over the deduplicated analysis findings; <see cref="Rows"/> is their raw row count,
    /// stated in the document when it differs so a reader can see the dedup happened. <see cref="Held"/> counts
    /// the held-alert rows (#7086) and <see cref="HeldGroups"/> groups them by server and metric.
    /// <see cref="Servers"/> is the distinct servers over both kinds and <see cref="SingleServers"/> over the
    /// singles alone.
    /// </summary>
    internal sealed record AnalysisSinglesDigestFacts(
        int Singles,
        int Servers,
        int Rows,
        IReadOnlyList<AnalysisSingle> TopMovers,
        IReadOnlyList<SinglesFamily> Families,
        int Held,
        IReadOnlyList<HeldAlertGroup> HeldGroups,
        int SingleServers);

    /// <summary>One group of alerts held back from paging (#7086): every digest row of one metric on one server in the
    /// span. <see cref="Count"/> is the number of held rows, <see cref="FirstUtc"/> and <see cref="LastUtc"/> bound them,
    /// and <see cref="Reason"/> is the routing reason stored on the NEWEST of them, so the line says why the latest one
    /// was held without any caller having to register a formatter.</summary>
    internal sealed record HeldAlertGroup(
        string Server, string Metric, int Count, DateTime FirstUtc, DateTime LastUtc, string Reason);

    /// <summary>
    /// Extracts the digest's facts from the span's digest-routed rows — PURE (no clock, no I/O). Rows are
    /// deduplicated per (server, key): the newest row's severity and reason win, because a story that kept
    /// firing is one single, not one per re-record. The family is the category between the metric name's
    /// <c>Analysis: </c> prefix and its <c> [</c> hash bracket, the shape <c>FindingMessageFormatter.MetricName</c>
    /// writes; a name that does not parse keeps its whole text as the family, so nothing is dropped for
    /// having an unexpected shape. Reason and fingerprints come off the row's context JSON through the shared
    /// serializer; a row whose context does not parse keeps its place with an empty reason and no keys.
    /// </summary>
    internal static AnalysisSinglesDigestFacts ExtractSinglesDigestFacts(
        IReadOnlyList<AnalysisSinglesDigestReader.DigestRoutedRow> rows)
    {
        if (rows is null)
        {
            throw new ArgumentNullException(nameof(rows));
        }

        /* Oldest-first input (the reader's ORDER BY), so the LAST write for a key is the newest row. */
        var byKey = new Dictionary<(int ServerId, string Key), AnalysisSingle>();
        var heldByKey = new Dictionary<(int ServerId, string Server, string Metric), HeldAlertGroup>();
        var analysisRows = 0;
        var heldRows = 0;
        foreach (var row in rows)
        {
            if (row is null || string.IsNullOrEmpty(row.MetricName))
            {
                continue;
            }

            var reason = AlertContextSerializer.TryReadRouting(row.ContextJson)?.Reason ?? string.Empty;

            /* #7086: a digest row that is not an analysis finding is an alert the engine HELD back from paging. It is
               grouped, not deduplicated: ten held rows of one metric on one server are ten events, and the line says ten. */
            if (!row.MetricName.StartsWith(AnalysisMetricPrefix, StringComparison.Ordinal))
            {
                heldRows++;
                var heldServer = string.IsNullOrEmpty(row.ServerName)
                    ? row.ServerId.ToString(CultureInfo.InvariantCulture)
                    : row.ServerName;
                var heldKey = (row.ServerId, heldServer, row.MetricName);
                heldByKey[heldKey] = heldByKey.TryGetValue(heldKey, out var prior)
                    ? prior with
                    {
                        Count = prior.Count + 1,
                        FirstUtc = row.AlertTime < prior.FirstUtc ? row.AlertTime : prior.FirstUtc,
                        LastUtc = row.AlertTime > prior.LastUtc ? row.AlertTime : prior.LastUtc,
                        Reason = row.AlertTime >= prior.LastUtc ? reason : prior.Reason
                    }
                    : new HeldAlertGroup(heldServer, row.MetricName, 1, row.AlertTime, row.AlertTime, reason);
                continue;
            }

            analysisRows++;
            var dedupKeys = ReadDedupKeys(row.ContextJson);
            var server = string.IsNullOrEmpty(row.ServerName)
                ? row.ServerId.ToString(CultureInfo.InvariantCulture)
                : row.ServerName;

            byKey[(row.ServerId, row.MetricName)] = new AnalysisSingle(
                server, FamilyOf(row.MetricName), row.MetricName, row.Severity, reason, dedupKeys, row.AlertTime);
        }

        var singles = byKey.Values.ToList();
        var topMovers = singles
            .OrderByDescending(s => s.Severity)
            .ThenBy(s => s.Server, StringComparer.Ordinal)
            .ThenBy(s => s.Key, StringComparer.Ordinal)
            .Take(MaxListedSinglesMovers)
            .ToList();

        /* Families ordered most-populous first, then by name; servers inside a family the same way; singles
           on a server severity-desc. Deterministic, so the document a human reads is assertable. */
        var families = singles
            .GroupBy(s => s.Family, StringComparer.Ordinal)
            .Select(g => new SinglesFamily(
                g.Key,
                g.Count(),
                g.GroupBy(s => s.Server, StringComparer.Ordinal)
                    .Select(sg => new SinglesServer(
                        sg.Key,
                        sg.OrderByDescending(s => s.Severity).ThenBy(s => s.Key, StringComparer.Ordinal).ToList()))
                    .OrderByDescending(sg => sg.Singles.Count)
                    .ThenBy(sg => sg.Server, StringComparer.Ordinal)
                    .ToList()))
            .OrderByDescending(f => f.Singles)
            .ThenBy(f => f.Family, StringComparer.Ordinal)
            .ToList();

        var heldGroups = heldByKey.Values
            .OrderByDescending(g => g.Count)
            .ThenBy(g => g.Server, StringComparer.Ordinal)
            .ThenBy(g => g.Metric, StringComparer.Ordinal)
            .ToList();

        var singleServers = singles.Select(s => s.Server).Distinct(StringComparer.Ordinal).Count();
        return new AnalysisSinglesDigestFacts(
            singles.Count,
            singles.Select(s => s.Server).Concat(heldGroups.Select(g => g.Server)).Distinct(StringComparer.Ordinal).Count(),
            analysisRows,
            topMovers,
            families,
            heldRows,
            heldGroups,
            singleServers);
    }

    /// <summary>The prefix every analysis finding's alert-history metric name carries (<c>Analysis: {category} [{hash8}]</c>).</summary>
    private const string AnalysisMetricPrefix = "Analysis: ";

    /// <summary>The finding's category out of <c>Analysis: {category} [{hash8}]</c>, or the whole name when
    /// it is not that shape.</summary>
    internal static string FamilyOf(string metricName)
    {
        const string prefix = "Analysis: ";
        if (!metricName.StartsWith(prefix, StringComparison.Ordinal))
        {
            return metricName;
        }

        var bracket = metricName.IndexOf(" [", prefix.Length, StringComparison.Ordinal);
        var end = bracket < 0 ? metricName.Length : bracket;
        var category = metricName[prefix.Length..end].Trim();
        return category.Length == 0 ? metricName : category;
    }

    /// <summary>The #1140 dedup fingerprints a row's context carries, in order — the keys a page would have
    /// delivered under <c>{{dedup_key}}</c>. Empty for a row with no incidents or an unparseable context.</summary>
    private static IReadOnlyList<string> ReadDedupKeys(string? contextJson)
    {
        if (!AlertContextSerializer.TryDeserialize(contextJson, out var context) || context.Incidents is not { Count: > 0 })
        {
            return Array.Empty<string>();
        }

        return context.Incidents
            .Select(i => i.DedupKey)
            .Where(k => !string.IsNullOrEmpty(k))
            .Distinct(StringComparer.Ordinal)
            .ToList();
    }

    /// <summary>
    /// Renders the singles digest (#3712). PURE and static, so the DOCUMENT a human reads is assertable — the
    /// rollup's discipline. The short message is the headline the issue asked for; the detail states the
    /// span, what a single IS and where the full finding lives, then the top movers by severity (each with
    /// its key, its reason and its dedup fingerprints), then the by-family blocks. Every cap states the
    /// remainder it did not list, so the digest never implies it showed everything.
    /// </summary>
    internal static (string ShortMessage, string Detail) RenderAnalysisSinglesDigest(
        AnalysisSinglesDigestFacts facts, DateTime spanStartUtc, DateTime spanEndUtc)
    {
        var shortMessage = DigestShortMessage(facts);

        var sb = new StringBuilder();
        sb.Append(shortMessage).Append('.');
        sb.Append(string.Create(CultureInfo.InvariantCulture,
            $" This is a REPORT, not an incident: the once-a-day copy of what the monitor recorded"
            + $" but did not page between {spanStartUtc:o} and {spanEndUtc:o}, the trailing day only."
            + $" Every item is already readable in get_alert_history (notification_type 'digest', with routing_reason)."
            + $" Nothing here waits on this digest: a condition that later meets its paging bar pages then, as its own alert."));

        if (facts.Held > 0)
        {
            AppendHeldSection(sb, facts);
        }

        if (facts.Singles == 0)
        {
            return (shortMessage, sb.ToString());
        }

        sb.Append(string.Create(CultureInfo.InvariantCulture,
            $"\nAnalysis singles ({facts.Singles} across {facts.SingleServers} servers)."
            + $" A single is a finding at or above the notify severity with ONE fact in its chain and no matched co-fire check."
            + $" It was persisted the instant it fired and is readable now in get_analysis_findings (by the story hash in its key)."
            + $" A single that gains corroboration pages at that moment as a new firing."));

        if (facts.Rows != facts.Singles)
        {
            sb.Append(string.Create(CultureInfo.InvariantCulture,
                $"\n{facts.Rows} ledger rows collapsed to {facts.Singles} distinct singles (a story re-recorded"
                + $" after a service restart counts once, at its newest severity)."));
        }

        sb.Append(string.Create(CultureInfo.InvariantCulture,
            $"\nTop movers by severity ({Math.Min(facts.TopMovers.Count, MaxListedSinglesMovers)} of {facts.Singles}):"));
        var rank = 0;
        foreach (var single in facts.TopMovers)
        {
            rank++;
            sb.Append(string.Create(CultureInfo.InvariantCulture,
                $"\n{rank}. {single.Server}: {single.Key}, severity {single.Severity:F2}"));
            if (!string.IsNullOrEmpty(single.Reason))
            {
                sb.Append(". ").Append(single.Reason);
            }
            if (single.DedupKeys.Count > 0)
            {
                sb.Append(". Dedup: ").Append(string.Join(", ", single.DedupKeys));
            }
        }
        if (facts.Singles > facts.TopMovers.Count)
        {
            sb.Append(string.Create(CultureInfo.InvariantCulture,
                $"\n+ {facts.Singles - facts.TopMovers.Count} more singles below the top {MaxListedSinglesMovers}, listed by family below."));
        }

        sb.Append(string.Create(CultureInfo.InvariantCulture,
            $"\nBy family ({facts.Families.Count} families):"));
        foreach (var family in facts.Families)
        {
            sb.Append(string.Create(CultureInfo.InvariantCulture,
                $"\n- {family.Family}: {family.Singles} singles across {family.Servers.Count} servers"));
            foreach (var server in family.Servers.Take(MaxListedSinglesServersPerFamily))
            {
                sb.Append(string.Create(CultureInfo.InvariantCulture, $"\n    {server.Server}: "));
                sb.Append(string.Join("; ", server.Singles.Take(MaxListedSinglesPerServer).Select(s =>
                    string.Create(CultureInfo.InvariantCulture, $"{s.Key} {s.Severity:F2}"))));
                if (server.Singles.Count > MaxListedSinglesPerServer)
                {
                    sb.Append(string.Create(CultureInfo.InvariantCulture,
                        $" + {server.Singles.Count - MaxListedSinglesPerServer} more"));
                }
            }
            if (family.Servers.Count > MaxListedSinglesServersPerFamily)
            {
                sb.Append(string.Create(CultureInfo.InvariantCulture,
                    $"\n    + {family.Servers.Count - MaxListedSinglesServersPerFamily} more servers"));
            }
        }

        sb.Append("\nTo promote a single: open its finding on the web surface or read it with get_analysis_findings;"
            + " the key above is its alert-history metric_name and the dedup fingerprints are the ones a page"
            + " would have delivered. To page every notify-worthy finding again, set the route to 'page' in the"
            + " Viewer's Settings > Automated Analysis or through update_alert_settings (analysis.uncorroborated_route;"
            + " live within one collection sweep) - the store column wins over darling.json's analysis.uncorroboratedRoute,"
            + " which governs only while the column is NULL.");

        return (shortMessage, sb.ToString());
    }

    /// <summary>
    /// The digest's headline (#7086), counting both kinds: "12 held alerts and 30 analysis singles across 9 servers".
    /// A kind with nothing in it is left out, so a day of held alerts only reads "3 held alerts across 1 server".
    /// </summary>
    internal static string DigestShortMessage(AnalysisSinglesDigestFacts facts)
    {
        var parts = new List<string>(2);
        if (facts.Held > 0)
        {
            parts.Add(string.Create(CultureInfo.InvariantCulture, $"{facts.Held} held {(facts.Held == 1 ? "alert" : "alerts")}"));
        }
        if (facts.Singles > 0)
        {
            parts.Add(string.Create(CultureInfo.InvariantCulture, $"{facts.Singles} analysis {(facts.Singles == 1 ? "single" : "singles")}"));
        }

        return string.Create(CultureInfo.InvariantCulture,
            $"{string.Join(" and ", parts)} across {facts.Servers} {(facts.Servers == 1 ? "server" : "servers")}");
    }

    /// <summary>One held group as one line (#7086): server, metric, how many were held, the first and last time and the latest
    /// reason. Built from the reason the hold stored on its row, so a caller's hold text is all the digest needs.</summary>
    internal static string HeldGroupLine(HeldAlertGroup group)
    {
        var when = group.Count == 1
            ? string.Create(CultureInfo.InvariantCulture, $"at {group.LastUtc:yyyy-MM-dd HH:mm} UTC")
            : string.Create(CultureInfo.InvariantCulture,
                $"first {group.FirstUtc:yyyy-MM-dd HH:mm} UTC, last {group.LastUtc:yyyy-MM-dd HH:mm} UTC");
        var line = string.Create(CultureInfo.InvariantCulture, $"{group.Server}, {group.Metric}: {group.Count} held, {when}");
        return string.IsNullOrEmpty(group.Reason) ? line : line + ". " + group.Reason;
    }

    private static void AppendHeldSection(StringBuilder sb, AnalysisSinglesDigestFacts facts)
    {
        sb.Append(string.Create(CultureInfo.InvariantCulture,
            $"\nHeld back from paging ({facts.Held} {(facts.Held == 1 ? "alert" : "alerts")} in {facts.HeldGroups.Count} {(facts.HeldGroups.Count == 1 ? "group" : "groups")}):"));
        foreach (var group in facts.HeldGroups.Take(MaxListedHeldGroups))
        {
            sb.Append("\n- ").Append(HeldGroupLine(group));
        }
        if (facts.HeldGroups.Count > MaxListedHeldGroups)
        {
            sb.Append(string.Create(CultureInfo.InvariantCulture,
                $"\n+ {facts.HeldGroups.Count - MaxListedHeldGroups} more groups, not listed (get_alert_history has every row)."));
        }
    }

    /* ------------------------- #3580: the daily documents' delivered-today gate ------------------------- */

    /// <summary>
    /// Whether a daily document was DELIVERED inside its interval as of <paramref name="now"/> — the gate
    /// both documents' evaluate and apply halves consult (#3580). The store SEEDS process memory after a
    /// start; memory serves the process; every delivery writes both — the shape #981 gave the email
    /// cooldown (<c>IAlertHistoryStore.GetLastEmailSentUtcAsync</c> seeds it across restart), applied to
    /// the one gate that was still memory-only.
    ///
    /// <para><b>Memory answers whenever it holds anything.</b> 23 of every 24 hourly ticks fall inside the
    /// interval of a delivery this process already knows about, and those ticks cost one dictionary lookup
    /// and no store round-trip — the cost promise the documents' callers make. Memory is also allowed to
    /// answer "outside the interval, deliver" without re-asking the store, because there is ONE writer per
    /// store and it is this process: once memory is seeded the store can never hold a newer stamp than
    /// memory does, so a second read could only return what memory already knows. That is also why the
    /// evaluate half's pre-check and the apply half's own check cost one store read between them and not
    /// two — the first seeds, the second finds memory populated.</para>
    ///
    /// <para><b>The stamp store is asked ONCE per document per process — on the first tick, when memory is
    /// empty</b> — and whatever it answers is cached, including "nothing": a stamp inside the interval
    /// gates; a stamp outside it lets the document proceed to its reads and stays cached, so a subsequent
    /// failed delivery leaves memory pointing at the last REAL delivery rather than at nothing; no row, or
    /// a read that failed, caches <see cref="NoDeliveryKnown"/>, which reads as "deliver" from then on.
    /// Caching the empty answer is exact under the single-writer fact above — a store that had no row for
    /// this process's first tick cannot gain one except through this process, which would populate memory
    /// directly — and it is what keeps the cost model honest in the fault case as well as the happy one: the
    /// evaluate half's pre-check asks, and the apply half's own check, seconds later on the same tick,
    /// finds memory populated whether the store answered, was empty, or threw. Re-asking on a fault would
    /// log the same failure twice and count it twice in the #3013 census on every tick the fault persisted,
    /// for one logical failure. The retry the install night's recovery case needs is unaffected: a document
    /// that has never delivered reads "deliver" from memory on every tick until a delivery lands.</para>
    ///
    /// <para><b>A stamp read that fails falls OPEN to memory, warns, and is counted.</b> Fail-open toward
    /// delivering is the direction every store-fault posture in this evaluator already takes for its
    /// documents — the rollup's read fault "skips the tick WITHOUT consuming the interval" so an unreadable
    /// store cannot become a permanently quiet channel; the digest's does the same — and it is bounded: the
    /// memory gate still holds within the process once one delivery lands, so a store that cannot answer
    /// costs at most one extra copy per process, which is exactly the pre-#3580 posture and not a spam
    /// path. Failing CLOSED (skip when the stamp cannot be read) would let a store hiccup silence a daily
    /// document, the worse failure. Counted into #3013's census because it is a store read the alert pass
    /// performed, failed and swallowed, and the census exists so that population is not invisible; the
    /// warning beside it names the document that could not ask. Counted ONCE per process, per the
    /// paragraph above — the census measures faults the pass met, and this pass meets this one once.</para>
    ///
    /// <para>No store configured (<see cref="_deliveryStamps"/> null) is the pre-#3580 gate exactly: memory
    /// only.</para>
    /// </summary>
    private async Task<bool> DocumentDeliveredInsideIntervalAsync(
        ConcurrentDictionary<string, DateTime> lastDelivered, string memoryKey, string stampKey,
        TimeSpan interval, DateTime now, string documentName, CancellationToken cancellationToken)
    {
        /* #4732: a delivery time ahead of the clock (it stepped back since the document went out) is replaced by
           this check's reading and counted from there, so the next send is due one interval later, not the step
           plus the interval. The sentinel is the minimum time and can never be ahead. */
        if (LastFiredStamp.TryGet(lastDelivered, memoryKey, now, out var known))
        {
            return known != NoDeliveryKnown && now - known < interval;
        }

        if (_deliveryStamps is null)
        {
            return false;
        }

        DateTime? stamped;
        var stampClock = Stopwatch.StartNew();
        try
        {
            stamped = await _deliveryStamps.GetDeliveredAtUtcAsync(stampKey, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* One read name for both documents, because the #3013 census keys a counted site on a LITERAL
               name with its own clock and this is one site serving two callers; the log line beside it
               names the document, so the actionable half is not lost — it is a line away. The sentinel
               is what makes this warning and this count fire once per process rather than once per check:
               the apply half's own gate, seconds from now, finds memory populated and does not re-ask. */
            _logger?.LogWarning(ex,
                "{Document} delivery stamp could not be read after {ElapsedMs} ms; gating on process memory from here, which re-announces once per restart until the store answers",
                documentName, stampClock.ElapsedMilliseconds);
            _readFailures?.RecordReadFailure(null, "daily-document delivery-stamp self-alert", stampClock.ElapsedMilliseconds);
            lastDelivered[memoryKey] = NoDeliveryKnown;
            return false;
        }

        if (stamped is not DateTime deliveredAt)
        {
            lastDelivered[memoryKey] = NoDeliveryKnown;
            return false;
        }

        /* #4732: the stored delivery time is the one stamp here that comes from a restart's seed. Seeded ahead of the
           clock (the clock stepped back across the restart), it goes through the same rule as the in-memory stamp. */
        deliveredAt = LastFiredStamp.Settle(deliveredAt, now);
        lastDelivered[memoryKey] = deliveredAt;
        return now - deliveredAt < interval;
    }

    /// <summary>
    /// What <see cref="DocumentDeliveredInsideIntervalAsync"/> caches when the store was asked and had no
    /// answer — no row, or a read that threw — so the store is asked once per document per process and
    /// never re-asked on the same tick by the apply half (#3580). Reads as "deliver": the gate compares it
    /// by identity before the interval arithmetic, so it can never be mistaken for a real stamp, and the
    /// first delivery that lands replaces it with a real one. <see cref="DateTime.MinValue"/> rather than a
    /// nullable value because the dictionaries are the pre-#3580 shape and every sibling gate in this file
    /// keys on presence; a value that means "asked, nothing known" keeps presence meaning "asked".
    /// </summary>
    private static readonly DateTime NoDeliveryKnown = DateTime.MinValue;

    /// <summary>
    /// The slot a delivery at <paramref name="now"/> serves (#4652): the latest slot at or before now on the daily
    /// grid anchored at the previous slot, so a tick that lands late does not push the next day's slot later.
    /// A missed day is skipped, not replayed (<see cref="CollectorCadence.NextDue"/>). With no previous slot
    /// (the first delivery, nothing stamped, or a stamp read that failed) the delivery instant starts the grid.
    /// </summary>
    internal static DateTime ServedSlot(DateTime? previousSlot, DateTime now, TimeSpan interval) =>
        previousSlot is DateTime previous && previous != NoDeliveryKnown && now >= previous + interval
            ? CollectorCadence.NextDue(previous, now, interval) - interval
            : now;

    /// <summary>How long a document whose delivery keeps failing the same way goes between Warning lines
    /// (#6215). The retry itself is every tick and is unchanged; only the log level of the repeats is.</summary>
    internal static readonly TimeSpan DocumentFailureReminderInterval = TimeSpan.FromDays(1);

    /// <summary>One document's run of failed deliveries: what failed, how often, and when the log last said so
    /// at Warning.</summary>
    private sealed class DocumentFailureRun
    {
        public string Error = string.Empty;
        public int Count;
        public DateTime FirstUtc;
        public DateTime LastWarnedUtc;
    }

    private readonly ConcurrentDictionary<string, DocumentFailureRun> _documentFailures = new();

    /// <summary>
    /// #6215: the log half of a failed document delivery. The document is retried on every tick (no stamp is
    /// written) and that stays, but the log must not say the same Warning every hour for as long as a channel
    /// is down: the Windows event log keeps Warning, and a Teams endpoint that never answers wrote four
    /// events an hour on a healthy install. A dead channel still must not go quiet, so:
    /// <list type="bullet">
    /// <item>the FIRST failure, and any failure whose error differs from the last one, is a Warning;</item>
    /// <item>a repeat of the same error is Information with the running count;</item>
    /// <item>a repeat is a Warning again once <see cref="DocumentFailureReminderInterval"/> has passed since
    /// the last Warning, so a channel that stays dead still surfaces once a day.</item>
    /// </list>
    /// The channel's own state is separately reported by the "Notification Channel Failing" alert; this is
    /// only the document's log line. Runs on the evaluator's controllable clock.
    /// </summary>
    private void LogDocumentDeliveryFailure(string documentName, string error, DateTime now)
    {
        var run = _documentFailures.AddOrUpdate(
            documentName,
            _ => new DocumentFailureRun { Error = error, Count = 1, FirstUtc = now, LastWarnedUtc = now },
            (_, existing) =>
            {
                if (!string.Equals(existing.Error, error, StringComparison.Ordinal))
                {
                    return new DocumentFailureRun { Error = error, Count = 1, FirstUtc = now, LastWarnedUtc = now };
                }

                existing.Count++;
                return existing;
            });

        if (run.Count == 1)
        {
            _logger?.LogWarning(
                "{Document} delivery failed ({Error}); no delivery stamp written, so the next tick retries it",
                documentName, error);
            return;
        }

        if (now - run.LastWarnedUtc >= DocumentFailureReminderInterval)
        {
            run.LastWarnedUtc = now;
            _logger?.LogWarning(
                "{Document} delivery is still failing ({Error}): {Count} failed attempts since {SinceUtc:u}; it is retried every tick",
                documentName, error, run.Count, run.FirstUtc);
            return;
        }

        _logger?.LogInformation(
            "{Document} delivery failed again ({Error}): {Count} failed attempts since {SinceUtc:u}; the next tick retries it",
            documentName, error, run.Count, run.FirstUtc);
    }

    /// <summary>The one Information line when a document that was failing is delivered (#6215).</summary>
    private void LogDocumentDeliveryRecovered(string documentName)
    {
        if (_documentFailures.TryRemove(documentName, out var run))
        {
            _logger?.LogInformation(
                "{Document} delivery recovered after {Count} failed attempts since {SinceUtc:u}",
                documentName, run.Count, run.FirstUtc);
        }
    }

    /// <summary>
    /// Records that a daily document was DELIVERED, as the SLOT it served (<see cref="ServedSlot"/>) — into process memory and,
    /// when a store is configured, into the delivery stamp — unless the deliverer reported the send
    /// <see cref="AlertDelivery.ChannelFailed"/> (#3580).
    ///
    /// <para><b>"Failed" is the one disposition that writes nothing, and the rule is stated as that one
    /// exclusion on purpose.</b> It is the disposition the install night's recovery case wore: a channel
    /// was attempted and came back unsuccessful, so nothing reached a reader, and the next tick — restart
    /// or not — must retry. Every other answer is either a delivery (<see cref="AlertDelivery.Sent"/>) or
    /// the product's own decision that nothing is owed: <see cref="AlertDelivery.ChannelMuted"/> (a mute
    /// rule chose the silence), <see cref="AlertDelivery.ChannelNoneConfigured"/> (no channel exists to
    /// deliver to — the history row IS the delivery, and retrying hourly would write 24 rows a day for
    /// nothing), <see cref="AlertDelivery.ChannelThrottled"/> (a copy went out inside the cooldown, so this
    /// one is not owed) and <see cref="AlertDelivery.ChannelFolded"/> (reported on another delivery's
    /// roster). A <c>null</c> report — a deliverer that does not report, or one whose outer isolation
    /// caught something outside the channels — is "unreported", not "failed", and stamps: that is how
    /// every fire before #3580 was treated, and a deliverer that KNOWS a send failed says so. Stating the
    /// exclusion rather than an allow-list means a disposition added later defaults to the quiet side; one
    /// that means "not delivered and owed" has to be added here by name.</para>
    ///
    /// <para><b>The stamp write is failure-isolated and NOT counted</b> — a write, not a condition read,
    /// the <see cref="RecordResolutionAsync"/> distinction. Memory is stamped first, so a store that will
    /// not take the write still gates this process; the warning says the next restart will re-announce.
    /// The slot recorded is computed from the evaluator's <paramref name="now"/>, the controllable clock, so a test
    /// can place the stamp and the interval compare is against the same clock it was written from.</para>
    /// </summary>
    private async Task RecordDocumentDeliveredAsync(
        ConcurrentDictionary<string, DateTime> lastDelivered, string memoryKey, string stampKey,
        AlertDelivery? delivery, TimeSpan interval, DateTime now, string documentName, CancellationToken cancellationToken)
    {
        if (delivery is { Channel: AlertDelivery.ChannelFailed })
        {
            LogDocumentDeliveryFailure(documentName, delivery.SendError ?? "no error text", now);
            return;
        }

        LogDocumentDeliveryRecovered(documentName);

/* #4652: record the SLOT this delivery served, not the send instant, so the next day's slot is one interval
           after this one however late the tick that sent it ran. The gate above has already cached the previous
           slot (from memory or the stamp store) under memoryKey. */
        var previousSlot = lastDelivered.TryGetValue(memoryKey, out var known) ? known : (DateTime?)null;
        var slot = ServedSlot(previousSlot, now, interval);
        lastDelivered[memoryKey] = slot;

        if (_deliveryStamps is null)
        {
            return;
        }

        try
        {
            await _deliveryStamps.RecordDeliveredAtUtcAsync(stampKey, slot, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: a stamp WRITE, not a condition read. */
            _logger?.LogWarning(ex,
                "{Document} was delivered but its delivery stamp could not be written; process memory gates it until the next restart, which will re-announce it",
                documentName);
        }
    }

    /// <summary>One band transition a covered sweep reported: the server by name (the documents carry names
    /// on transitions), the two bands, and the stated reason when the new band needed defending.</summary>
    internal sealed record RollupTransition(string Server, string From, string To, string? Reason);

    /// <summary>One watch-item event (opened or closed) a covered sweep reported, with the subject already
    /// resolved for a channel render: the server name from the span's verdicts, "the fleet" for the
    /// fleet-scope sentinel, or the bare id stated as such when no verdict named it.</summary>
    internal sealed record RollupWatchEvent(string Subject, string ItemKey, string Condition);

    /// <summary>One would-have-paged family aggregated across the span's muted sweeps: how many ledger rows
    /// it produced and which servers (resolved names, sorted) produced them.</summary>
    internal sealed record RollupLedgerFamily(string Family, int Rows, IReadOnlyList<string> Servers);

    /// <summary>
    /// Everything one rollup says, extracted pure from the day's run rows, the span's ledger rows and the
    /// span's names map - so the reportable-content decision and the render read one value and the tests
    /// drive both with fixtures. The counts are TOTALS; the render caps what it lists and states the
    /// remainder, so a figure here and a line count there can legitimately differ only by a stated
    /// "+ N more".
    /// </summary>
    internal sealed record FleetSweepRollupFacts(
        int Sweeps,
        int MutedSweeps,
        int LivenessIncidents,
        int UnreadableItems,
        IReadOnlyList<RollupTransition> Transitions,
        IReadOnlyList<RollupWatchEvent> Opened,
        IReadOnlyList<RollupWatchEvent> Closed,
        IReadOnlyList<RollupLedgerFamily> Ledger,
        int LedgerRows,
        int LedgerServers,
        IReadOnlyList<KeyValuePair<string, int>> NewestBands)
    {
        /// <summary>Whether the day earned a channel post - see <see cref="ApplyFleetSweepRollupAsync"/>'s
        /// remarks for why each member of this disjunction is reportable and why their absence is NOT an
        /// all-clear post. An empty day (zero sweeps) is vacuously false through every term.</summary>
        public bool HasReportableContent =>
            Transitions.Count > 0 || Opened.Count > 0 || Closed.Count > 0
            || LivenessIncidents > 0 || MutedSweeps > 0 || UnreadableItems > 0;
    }

    /// <summary>
    /// Extracts the rollup's facts from the day's rows - PURE (no clock, no I/O), so
    /// <c>FleetSweepRollupTests</c> drives every branch with fixtures. The run columns carry the mute header
    /// and the liveness verdict directly; the transitions and watch events are parsed out of each run's own
    /// document (<c>changes.band_transitions</c>, <c>watch.opened</c>, <c>watch.closed</c>) - the engine's
    /// persisted report is the authority on what each sweep SAID, and re-deriving transitions from verdict
    /// rows here would be a second opinion that could disagree with it. Anything unreadable is COUNTED
    /// (<see cref="FleetSweepRollupFacts.UnreadableItems"/>) rather than skipped silently - a document that
    /// does not parse, a band census carrying a count no int holds, a watch entry missing its item or a
    /// usable server id - and the count is itself reportable: an unreadable day must not render as a quiet
    /// one. One counter for every shape, stated as such in the render, because the operator's next move is
    /// the same whichever piece was unreadable: read the sweep documents on the record surface. Runs are
    /// processed oldest-first whatever order the read served, so the transition list reads chronologically
    /// and the band census standing at the end is the newest READABLE sweep's.
    /// </summary>
    internal static FleetSweepRollupFacts ExtractRollupFacts(
        IReadOnlyList<FleetSweepRun> runs,
        IReadOnlyList<FleetSweepLedgerSpanEntry> ledger,
        IReadOnlyDictionary<int, string> serverNames)
    {
        var ordered = runs.OrderBy(r => r.SweptAtUtc).ThenBy(r => r.SweepId).ToList();

        var muted = 0;
        var liveness = 0;
        var unreadable = 0;
        var transitions = new List<RollupTransition>();
        var opened = new List<RollupWatchEvent>();
        var closed = new List<RollupWatchEvent>();
        IReadOnlyList<KeyValuePair<string, int>> newestBands = Array.Empty<KeyValuePair<string, int>>();

        foreach (var run in ordered)
        {
            if (!run.AlertsEnabled)
            {
                muted++;
            }

            if (!run.InstrumentsAlive)
            {
                liveness++;
            }

            try
            {
                using var document = JsonDocument.Parse(run.ReportJson);
                var root = document.RootElement;

                if (root.ValueKind != JsonValueKind.Object)
                {
                    unreadable++;
                    continue;
                }

                if (root.TryGetProperty("changes", out var changes)
                    && changes.ValueKind == JsonValueKind.Object
                    && changes.TryGetProperty("band_transitions", out var bandTransitions)
                    && bandTransitions.ValueKind == JsonValueKind.Array)
                {
                    foreach (var transition in bandTransitions.EnumerateArray())
                    {
                        var server = StringProperty(transition, "server");
                        var from = StringProperty(transition, "from");
                        var to = StringProperty(transition, "to");
                        if (server is not null && from is not null && to is not null)
                        {
                            transitions.Add(new RollupTransition(server, from, to, StringProperty(transition, "reason")));
                        }
                    }
                }

                if (root.TryGetProperty("watch", out var watch) && watch.ValueKind == JsonValueKind.Object)
                {
                    unreadable += AppendWatchEvents(watch, "opened", serverNames, opened);
                    unreadable += AppendWatchEvents(watch, "closed", serverNames, closed);
                }

                /* Ordered oldest-first, so the last readable band census standing is the newest one - the
                   "where the fleet ended the day" line. */
                if (root.TryGetProperty("fleet", out var fleet)
                    && fleet.ValueKind == JsonValueKind.Object
                    && fleet.TryGetProperty("bands", out var bands)
                    && bands.ValueKind == JsonValueKind.Object)
                {
                    var census = new List<KeyValuePair<string, int>>();
                    var censusReadable = true;
                    foreach (var band in bands.EnumerateObject())
                    {
                        if (band.Value.ValueKind != JsonValueKind.Number)
                        {
                            continue;
                        }

                        /* TryGetInt32, not GetInt32: a band count is engine-written and int-sized, so a
                           JSON number an int cannot hold is a corrupt census - and GetInt32 answers it
                           with FormatException/OverflowException, which the JsonException-only catch
                           below would NOT swallow. An escape here kills the whole rollup tick for up to
                           a day, the exact silent outage the unreadable counter exists to prevent. The
                           corrupt census is counted unreadable like a corrupt document, and the
                           fleet-as-of line keeps the newest sweep whose census WAS readable. */
                        if (!band.Value.TryGetInt32(out var count))
                        {
                            censusReadable = false;
                            break;
                        }

                        census.Add(new KeyValuePair<string, int>(band.Name, count));
                    }

                    if (censusReadable)
                    {
                        newestBands = census.OrderBy(b => b.Key, StringComparer.Ordinal).ToList();
                    }
                    else
                    {
                        unreadable++;
                    }
                }
            }
            catch (JsonException)
            {
                /* A sweep document that did not parse becomes the rollup's own evidence: the store read
                   above is the counted site, and this arm CONVERTS the fault into the unreadable count
                   the rollup reports (an unreadable day must not read as a quiet one) rather than
                   swallowing it. Counting it as a read failure would double-book the one read. */
                unreadable++;
            }
        }

        var families = ledger
            .GroupBy(entry => entry.AlertFamily, StringComparer.Ordinal)
            .OrderBy(g => g.Key, StringComparer.Ordinal)
            .Select(g => new RollupLedgerFamily(
                g.Key,
                g.Count(),
                g.Select(entry => SubjectName(entry.ServerId, serverNames))
                    .Distinct(StringComparer.Ordinal)
                    .OrderBy(name => name, StringComparer.Ordinal)
                    .ToList()))
            .ToList();

        return new FleetSweepRollupFacts(
            ordered.Count, muted, liveness, unreadable,
            transitions, opened, closed,
            families, ledger.Count,
            ledger.Select(entry => entry.ServerId).Distinct().Count(),
            newestBands);
    }

    /// <summary>
    /// Renders the rollup - PURE and static like <see cref="RenderCollectorCostDigest"/>, so the DOCUMENT a
    /// human reads is assertable: <c>FleetSweepRollupTests</c> parses this output and holds its printed
    /// figures to each other (the header's counts against the lines rendered, the ledger's total against
    /// its family lines, the mute sentence against the sweep count it claims). Every section renders only
    /// when it has something to say; the frame states the covered window explicitly (the #2506 echo
    /// discipline - a report that does not say what window it covers invites the reader to assume a
    /// different one) and names the web feed as the record surface, because the rollup is the day's
    /// CEILING, not the day.
    /// </summary>
    internal static (string ShortMessage, string Detail) RenderFleetSweepRollup(
        FleetSweepRollupFacts facts, DateTime spanStartUtc, DateTime spanEndUtc)
    {
        var shortMessage = string.Create(CultureInfo.InvariantCulture,
            $"Fleet sweep rollup: {facts.Sweeps} sweeps, {facts.Transitions.Count} band transitions,"
            + $" {facts.Opened.Count} watch items opened, {facts.Closed.Count} closed,"
            + $" {facts.LivenessIncidents} liveness incidents, {facts.MutedSweeps} muted sweeps");

        var sb = new StringBuilder();
        sb.Append(shortMessage).Append('.');
        sb.Append(string.Create(CultureInfo.InvariantCulture,
            $" This is a REPORT, not an incident. It is the fleet sweep's one channel post for the day (the web feed's"
            + $" Fleet Sweeps timeline is the workhorse at full cadence, and"
            + $" channel delivery is bounded at one daily rollup). It covers {spanStartUtc:o} to"
            + $" {spanEndUtc:o}: the trailing day only, never a recap of older history, because the sweep"
            + $" documents are the permanent record and this is their ceiling."));

        if (facts.NewestBands.Count > 0)
        {
            sb.Append("\nThe fleet as of the newest readable covered sweep: ");
            sb.Append(string.Join(", ", facts.NewestBands.Select(b =>
                string.Create(CultureInfo.InvariantCulture, $"{b.Key} {b.Value}"))));
            sb.Append('.');
        }

        if (facts.MutedSweeps > 0)
        {
            sb.Append(string.Create(CultureInfo.InvariantCulture,
                $"\n{facts.MutedSweeps} of the {facts.Sweeps} covered sweeps ran with the alert master"
                + $" switch OFF. Delivery was off while they ran; the sweeps kept publishing to the web feed"
                + $" with the mute stated on every document, which is the muted-mode contract."));

            if (facts.LedgerRows > 0)
            {
                sb.Append(string.Create(CultureInfo.InvariantCulture,
                    $"\nThe would-have-paged ledger those sweeps carried, and what the silence cost:"
                    + $" {facts.LedgerRows} rows across {facts.LedgerServers} servers and"
                    + $" {facts.Ledger.Count} families:"));

                foreach (var family in facts.Ledger)
                {
                    sb.Append(string.Create(CultureInfo.InvariantCulture,
                        $"\n- {family.Family}: {family.Rows} rows on "));
                    sb.Append(string.Join(", ", family.Servers.Take(MaxListedRollupLedgerServers)));
                    if (family.Servers.Count > MaxListedRollupLedgerServers)
                    {
                        sb.Append(string.Create(CultureInfo.InvariantCulture,
                            $" + {family.Servers.Count - MaxListedRollupLedgerServers} more servers"));
                    }
                }

                sb.Append("\nEach row carries its evidence on the sweep document it rode in on: the figures"
                    + " and the thresholds they crossed live there, not here.");
            }
            else
            {
                sb.Append("\nThose sweeps carried an EMPTY would-have-paged ledger. They were muted, and nothing the"
                    + " sweep's scoring banded Critical. That is a statement, not an absence: the check was"
                    + " made on every muted sweep.");
            }
        }

        if (facts.LivenessIncidents > 0)
        {
            sb.Append(string.Create(CultureInfo.InvariantCulture,
                $"\n{facts.LivenessIncidents} covered sweeps could NOT prove their instruments were alive."
                + $" Quiet is not clean. Read those sweeps' liveness blocks before believing any quiet card"
                + $" they carry."));
        }

        if (facts.UnreadableItems > 0)
        {
            sb.Append(string.Create(CultureInfo.InvariantCulture,
                $"\n{facts.UnreadableItems} unreadable items across the covered sweeps' documents: whole"
                + $" documents or single entries that did not parse, counted here so an unreadable day"
                + $" cannot read as a quiet one."));
        }

        if (facts.Transitions.Count > 0)
        {
            sb.Append("\nBand transitions, chronological:");
            var listed = 0;
            foreach (var transition in facts.Transitions)
            {
                if (listed >= MaxListedRollupTransitions)
                {
                    break;
                }

                sb.Append(string.Create(CultureInfo.InvariantCulture,
                    $"\n- {transition.Server}: {transition.From} -> {transition.To}"));
                if (transition.Reason is not null)
                {
                    sb.Append(" (").Append(transition.Reason).Append(')');
                }

                listed++;
            }

            if (facts.Transitions.Count > listed)
            {
                sb.Append(string.Create(CultureInfo.InvariantCulture,
                    $"\n+ {facts.Transitions.Count - listed} more band transitions (see the web timeline)."));
            }
        }

        AppendWatchSection(sb, "opened", facts.Opened);
        AppendWatchSection(sb, "closed", facts.Closed);

        sb.Append("\nEvery sweep in full (verdicts, evidence, liveness blocks and the ledger rows' own"
            + " figures) lives on the Fleet Sweeps web page and get_sweep_reports. This rollup is the"
            + " day's ceiling, not the record.");

        return (shortMessage, sb.ToString());
    }

    /// <summary>One watch-event section ("opened" or "closed"), rendered only when it has rows, capped with
    /// a stated remainder like every list in this document.</summary>
    private static void AppendWatchSection(StringBuilder sb, string verb, IReadOnlyList<RollupWatchEvent> events)
    {
        if (events.Count == 0)
        {
            return;
        }

        sb.Append("\nWatch items ").Append(verb).Append(':');
        var listed = 0;
        foreach (var item in events)
        {
            if (listed >= MaxListedRollupWatchEvents)
            {
                break;
            }

            sb.Append(string.Create(CultureInfo.InvariantCulture,
                $"\n- {item.ItemKey} on {item.Subject}: {item.Condition}"));
            listed++;
        }

        if (events.Count > listed)
        {
            sb.Append(string.Create(CultureInfo.InvariantCulture,
                $"\n+ {events.Count - listed} more (see the watch-item worklist)."));
        }
    }

    /// <summary>The watch arrays' entries, resolved to render-ready events. The documents carry watch
    /// subjects by bare id (the engine's vocabulary); the span's verdict names resolve them, the fleet
    /// sentinel is named as the fleet, and a server no verdict named degrades to its id stated as such -
    /// honest, never invented. Returns how many entries were UNREADABLE - missing their item, or carrying
    /// a server id no int holds - so the caller counts them on the one unreadable counter rather than this
    /// helper dropping them silently: a watch event the rollup cannot render is still a watch event the
    /// operator was owed.</summary>
    private static int AppendWatchEvents(
        JsonElement watch, string property, IReadOnlyDictionary<int, string> serverNames, List<RollupWatchEvent> events)
    {
        if (!watch.TryGetProperty(property, out var array) || array.ValueKind != JsonValueKind.Array)
        {
            return 0;
        }

        var unreadable = 0;
        foreach (var entry in array.EnumerateArray())
        {
            var itemKey = StringProperty(entry, "item");
            if (itemKey is null
                || !entry.TryGetProperty("server_id", out var serverId)
                || serverId.ValueKind != JsonValueKind.Number
                || !serverId.TryGetInt32(out var serverIdValue))
            {
                unreadable++;
                continue;
            }

            events.Add(new RollupWatchEvent(
                SubjectName(serverIdValue, serverNames),
                itemKey,
                StringProperty(entry, "condition") ?? string.Empty));
        }

        return unreadable;
    }

    private static string SubjectName(int serverId, IReadOnlyDictionary<int, string> serverNames) =>
        serverId == FleetSweepStore.FleetScopeServerId
            ? "the fleet"
            : serverNames.TryGetValue(serverId, out var name)
                ? name
                : string.Create(CultureInfo.InvariantCulture, $"server id {serverId}");

    private static string? StringProperty(JsonElement element, string property) =>
        element.ValueKind == JsonValueKind.Object
        && element.TryGetProperty(property, out var value)
        && value.ValueKind == JsonValueKind.String
            ? value.GetString()
            : null;

    /// <summary>
    /// Edge-applies "Agent Not Running" (#1433 Phase 2) from the target's latest FRESH agent_status snapshot
    /// (mirrors the sibling per-server conditions' edge shape): fire once on entry, re-fire only after the
    /// alert cooldown while the Agent stays stopped, and write ONE "Agent Restarted" history row on recovery.
    /// <paramref name="agentRunningFresh"/> is null when there is no fresh reading (never collected, or the
    /// snapshot is stale — the collection-stopped alert owns staleness), in which case the standing state is
    /// left untouched so a lagging feed neither fires nor spuriously clears. Gated on the master alerts switch.
    /// Testable directly with a recording deliverer + a controllable clock.
    ///
    /// <para><b>Capability gate (<paramref name="agentEverSeenRunning"/>).</b> A stopped Agent only alerts on a
    /// server where Agent has been observed RUNNING at least once. This alert began life in the full Dashboard,
    /// which collected THROUGH SQL Agent jobs — there, Agent down meant collection down, so it was a
    /// collection-dependency alarm and firing on sight was right. Lite and Darling collect in-process and have no
    /// Agent dependency whatsoever, so all that survives is a customer-WORKLOAD signal: "the jobs you rely on
    /// stopped running". That signal is meaningless on a server that never ran Agent jobs — a container built
    /// with Agent off, Express, a Linux-minimal image — and without this gate every such target nags on every
    /// sweep, forever, with an alert whose remedy ("start the Agent service") the operator deliberately declined.
    /// Observed on the AG fixture containers: identical Critical alerts every 5 minutes from first contact.</para>
    ///
    /// <para>This is the same first-sighting-silent discipline the connection edge below already applies, and the
    /// baseline is durable because it is DERIVED from collected history rather than remembered in process (see
    /// <see cref="HasAgentEverBeenSeenRunningAsync"/>) — a restart must not un-learn that a real server runs
    /// Agent, or a genuinely stopped Agent would go quiet exactly when it matters.</para>
    /// </summary>
    /// <param name="sweepGeneration">#4795: as on <see cref="ApplyCollectionStoppedAsync"/>: given and out of date,
    /// this judges nothing, sends nothing and leaves no standing-alert flag or cooldown stamp behind.</param>
    internal async Task ApplyAgentNotRunningAsync(
        int serverId, string serverName, bool? agentRunningFresh, bool agentEverSeenRunning, CancellationToken cancellationToken,
        int? sweepGeneration = null)
    {
        /* #4795: before any state is read or written and before any send. */
        if (IsStaleSweep(serverId, sweepGeneration))
        {
            return;
        }

        if (!_settings.AlertsEnabled)
        {
            return;
        }

        /* No fresh reading — don't judge (neither fire nor clear a standing alert). */
        if (agentRunningFresh is not bool running)
        {
            return;
        }

        var key = Key(serverId);
        var now = _utcNow();

        /* Never seen running: this server does not use Agent, so there is no workload signal to report. Stay
           silent WITHOUT recording a standing down-state, so a later first start is a plain baseline rather than
           a spurious "Agent Restarted" recovery for an alert that never fired. */
        if (!running && !agentEverSeenRunning)
        {
            return;
        }

        if (!running)
        {
            _activeAgentDown[key] = true;
            await SeedStandingStateAsync(_lastAgentDownAlert, key, key, key, AgentDownMetric, cancellationToken);
            /* #5493: a state alert (see ApplyCaptureDownAsync). */
            var decision = DecideStateAlert(_lastAgentDownAlert, key, AgentDownMetric, key, now, out var refire);
            if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
            {
                _lastAgentDownAlert[key] = now;
                var delivery = await FireAsync(
                    key, serverName, AgentDownMetric, "Stopped", "Running",
                    detail: StateRepeatNote(decision, refire) + "The SQL Server Agent service on this server is stopped. Scheduled jobs (backups, " +
                        "index and statistics maintenance, integrity checks, log shipping) will NOT run until it " +
                        "is restarted, and a headless service has no dashboard to warn you. Start the SQL Server " +
                        "Agent service and set its startup type to Automatic so it survives a host reboot.",
                    severity: AlertSeverityLevel.Critical,
                    shortMessage: "SQL Server Agent service is stopped. Scheduled jobs will not run",
                    /* "Stopped" against "Running". */
                    numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                    cancellationToken);
                if (IsStaleSweep(serverId, sweepGeneration))
                {
                    return;
                }

                NoteStateSend(AgentDownMetric, key, delivery);
            }
        }
        else if (SawStateClear(AgentDownMetric, key) && _activeAgentDown.TryRemove(key, out var was) && was)
        {
            EndStateAlert(_lastAgentDownAlert, key, AgentDownMetric, key);
            await RecordResolutionAsync(new AlertResolution(
                key, serverName, AgentDownMetric,
                "Agent Restarted", $"{serverName}: SQL Server Agent service is running again"), cancellationToken);
        }
    }

    /// <summary>How far back the Agent alert setup looks for a firing that told no operator (#6874).</summary>
    internal static readonly TimeSpan AgentAlertSetupWindow = TimeSpan.FromHours(24);

    /// <summary>
    /// The server's Agent alerts for the last <see cref="AgentAlertSetupWindow"/> (#6874), or null when there is no FRESH capture:
    /// none in the window, or the newest is older than the collection-stale window. A lagging feed is the collection-stopped
    /// alert's to report, so it neither fires nor clears this one.
    /// </summary>
    internal async Task<AgentAlertRead?> ReadAgentAlertSetupAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        var now = _utcNow();
        var read = await ReadWithOneRetryAsync(
            token => DarlingAgentAlertReader.ReadAsync(
                postgres, serverId, now - AgentAlertSetupWindow, now, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds, token),
            serverId, AgentAlertSetupReadName, cancellationToken);
        if (!read.HasCapture)
        {
            return null;
        }

        var newest = DateTime.SpecifyKind(read.NewestCapture!.Value, DateTimeKind.Utc);
        return now - newest < SettingsStaleWindow ? read : null;
    }

    /// <summary>
    /// Edge-applies "Agent Alert Gaps" (#6874) from the instance status <see cref="AgentAlertStatus.Evaluate"/> gives the newest
    /// Agent alert capture. Shaped like <see cref="ApplyAgentNotRunningAsync"/>: fires once when a gap appears, re-fires after the
    /// cooldown while it stands, and writes one "Agent Alert Gaps Cleared" history row when the status is ok again. A null
    /// <paramref name="read"/> (no fresh capture) judges nothing and leaves the standing state alone. Off unless the
    /// <c>agent_alert_gaps_enabled</c> setting is on, and gated on the master alerts switch.
    /// </summary>
    internal async Task ApplyAgentAlertSetupAsync(
        int serverId, string serverName, AgentAlertRead? read, CancellationToken cancellationToken, int? sweepGeneration = null,
        bool severeErrorCoverage = false)
    {
        if (IsStaleSweep(serverId, sweepGeneration) || !_settings.AlertsEnabled || !_agentAlertSetupEnabled() || read is null)
        {
            return;
        }

        var key = Key(serverId);
        var now = _utcNow();
        var status = AgentAlertStatus.Evaluate(read.Alerts, severeErrorCoverage);
        if (status.Gaps.Count > 0)
        {
            _activeAgentAlertGaps[key] = true;
            await SeedStandingStateAsync(_lastAgentAlertGapAlert, key, key, key, AgentAlertSetupMetric, cancellationToken);
            var decision = DecideStateAlert(_lastAgentAlertGapAlert, key, AgentAlertSetupMetric, key, now, out var refire);
            if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
            {
                _lastAgentAlertGapAlert[key] = now;
                var gapText = string.Join(" ", status.Gaps.Select(g => g.Alerts.Count > 0 ? $"{g.Message} ({string.Join(", ", g.Alerts)})" : g.Message));
                var delivery = await FireAsync(
                    key, serverName, AgentAlertSetupMetric, "Gaps", "Complete",
                    detail: StateRepeatNote(decision, refire) + "The SQL Server Agent alerts on this server have gaps. " + gapText +
                        " A server without these alerts says nothing when the engine reports corruption or a fatal error.",
                    severity: AlertSeverityLevel.Warning,
                    shortMessage: $"SQL Server Agent alerts have {CountText.Plural(status.Gaps.Count, "gap")}: {string.Join(", ", status.Gaps.Select(g => g.Code))}",
                    numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                    cancellationToken);
                if (IsStaleSweep(serverId, sweepGeneration))
                {
                    return;
                }

                NoteStateSend(AgentAlertSetupMetric, key, delivery);
            }
        }
        else if (SawStateClear(AgentAlertSetupMetric, key) && _activeAgentAlertGaps.TryRemove(key, out var was) && was)
        {
            EndStateAlert(_lastAgentAlertGapAlert, key, AgentAlertSetupMetric, key);
            await RecordResolutionAsync(new AlertResolution(
                key, serverName, AgentAlertSetupMetric,
                "Agent Alert Gaps Cleared", $"{serverName}: the SQL Server Agent alerts have no gaps"), cancellationToken);
        }
    }

    /// <summary>
    /// The server's newest database protection capture (#6873), or null when there is no FRESH one: none within
    /// <see cref="DatabaseProtectionBands.CaptureFreshness"/>. A lagging feed is the collection-stopped alert's to report, so it
    /// neither fires nor clears these alerts.
    /// </summary>
    internal async Task<DatabaseProtectionRead?> ReadDatabaseProtectionAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        var now = _utcNow();
        var read = await ReadWithOneRetryAsync(
            token => DarlingDatabaseProtectionReader.ReadAsync(
                postgres, serverId, now - DatabaseProtectionBands.CaptureFreshness, now, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds, token),
            serverId, DatabaseProtectionReadName, cancellationToken);
        return read.HasCapture ? read : null;
    }

    /// <summary>
    /// Edge-applies "Backup Overdue", "Log Backup Overdue" and "CHECKDB Overdue" (#6873) from the newest capture, judged by
    /// <see cref="DatabaseProtectionBands.OverdueFacts"/> (the one judgment: a platform-managed database, a native-only database's backups, a database that is not online and a
    /// SIMPLE-recovery log are never overdue). One alert per server and metric names every overdue database in its detail. Shaped like
    /// <see cref="ApplyAgentNotRunningAsync"/>: fires once when something becomes overdue, re-fires after the cooldown while it stands, and
    /// writes one "Cleared" history row when nothing is. A null <paramref name="read"/> (no fresh capture) judges nothing and leaves the
    /// standing state alone. Each alert is off unless its own setting is on, and all are gated on the master alerts switch.
    /// </summary>
    internal async Task ApplyDatabaseProtectionAsync(
        int serverId, string serverName, DatabaseProtectionRead? read, CancellationToken cancellationToken, int? sweepGeneration = null)
    {
        if (IsStaleSweep(serverId, sweepGeneration) || !_settings.AlertsEnabled || read is null || read.NewestCapture is null)
        {
            return;
        }

        var capturedAt = DateTime.SpecifyKind(read.NewestCapture.Value, DateTimeKind.Utc);
        /* #7611: each database is judged against its own ages (database override, server override, global value), so the detail names each one's. */
        var serverKey = Key(serverId);
        var resolver = new DatabaseProtectionThresholdResolver(
            _protectionThresholds(), (wire, database, global) => _resolveThreshold(wire, serverKey, database, global));
        var overdue = DatabaseProtectionBands.OverdueFacts(read.Databases, capturedAt, resolver.ForDatabase);
        if (_backupOverdueEnabled())
        {
            await ApplyOverdueMetricAsync(serverId, serverName, BackupOverdueMetric, DatabaseProtectionBands.KindFullBackup, overdue,
                "last full backup",
                " A database without a recent full backup cannot be restored to a recent point.", sweepGeneration, cancellationToken);
        }

        if (_logBackupOverdueEnabled())
        {
            await ApplyOverdueMetricAsync(serverId, serverName, LogBackupOverdueMetric, DatabaseProtectionBands.KindLogBackup, overdue,
                "last log backup",
                " Point-in-time recovery stops at the last log backup, and the log cannot be reused until one runs.", sweepGeneration, cancellationToken);
        }

        if (_checkDbOverdueEnabled())
        {
            await ApplyOverdueMetricAsync(serverId, serverName, CheckDbOverdueMetric, DatabaseProtectionBands.KindCheckDb, overdue,
                "last good CHECKDB",
                " Corruption can sit unnoticed and be copied into every backup taken meanwhile.", sweepGeneration, cancellationToken);
        }
    }

    /// <summary>The most overdue databases one Backup, Log Backup or CHECKDB Overdue alert names; the rest are counted ("and N more").</summary>
    internal const int OverdueDetailDatabases = 10;

    private async Task ApplyOverdueMetricAsync(
        int serverId, string serverName, string metric, string kind, IReadOnlyList<DatabaseProtectionOverdue> overdue,
        string factName, string consequence, int? sweepGeneration, CancellationToken cancellationToken)
    {
        var key = Key(serverId);
        var stateKey = StateRetryKey(metric, key);
        var now = _utcNow();
        /* #7202: the oldest first, a database never backed up or checked (no age) before any dated one, so the names the alert
           carries are the worst ones. OrderBy is stable, so equal ages keep the read's order. */
        var items = overdue.Where(o => o.Kind == kind).OrderBy(o => o.Age.HasValue).ThenByDescending(o => o.Age).ToList();
        if (items.Count > 0)
        {
            _activeDatabaseProtection[stateKey] = true;
            await SeedStandingStateAsync(_lastDatabaseProtectionAlert, stateKey, key, key, metric, cancellationToken);
            var decision = DecideStateAlert(_lastDatabaseProtectionAlert, stateKey, metric, key, now, out var refire);
            if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
            {
                _lastDatabaseProtectionAlert[stateKey] = now;
                /* #7202: capped like Identity Capacity. A server with hundreds of overdue databases would otherwise
                   put every one in the detail, and a Teams card past its ~28 KB ceiling is rejected on every repeat. */
                /* #7611: one age for every listed database reads as before ("older than 7 days"). Databases on different ages name their own
                   ("Sales (90 minutes old, limit 30 minutes)"), and the alert's threshold text says the range. */
                var limits = items.Select(i => i.Threshold ?? DatabaseProtectionThresholds.Default.FullBackup).Distinct().OrderBy(l => l).ToList();
                var mixed = limits.Count > 1;
                string Limit(TimeSpan l) => DatabaseProtectionThresholdResolver.LimitText(kind, l);
                var threshold = mixed ? $"{Limit(limits[0])} to {Limit(limits[^1])}, set per database" : Limit(limits[0]);
                var names = string.Join(", ", items.Take(OverdueDetailDatabases).Select(i =>
                        mixed && i.Threshold is { } own ? i.Text[..^1] + ", limit " + Limit(own) + ")" : i.Text)) +
                    (items.Count > OverdueDetailDatabases
                        ? string.Create(CultureInfo.InvariantCulture, $", and {items.Count - OverdueDetailDatabases} more")
                        : string.Empty);
                /* #8865: a CHECKDB that found errors is overdue whatever its age, so "older than" alone would misread it. */
                var lateness = items.Any(i => i.State == DatabaseProtectionBands.ErrorsFound)
                    ? $"The {factName} is older than {threshold}, or CHECKDB found errors,"
                    : $"The {factName} is older than {threshold}";
                var delivery = await FireAsync(
                    key, serverName, metric, string.Create(CultureInfo.InvariantCulture, $"{items.Count} overdue"), $"older than {threshold}",
                    detail: StateRepeatNote(decision, refire) + $"{lateness} on {CountText.Plural(items.Count, "database")}: {names}." + consequence,
                    severity: AlertSeverityLevel.Warning,
                    shortMessage: string.Create(CultureInfo.InvariantCulture, $"{metric}: {CountText.Plural(items.Count, "database")}") + " - " + string.Join(", ", items.Take(5).Select(i => i.Database)) +
                        (items.Count > 5 ? ", ..." : string.Empty),
                    numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                    cancellationToken);
                if (IsStaleSweep(serverId, sweepGeneration))
                {
                    return;
                }

                NoteStateSend(metric, key, delivery);
            }
        }
        else if (SawStateClear(metric, stateKey) && _activeDatabaseProtection.TryRemove(stateKey, out var was) && was)
        {
            EndStateAlert(_lastDatabaseProtectionAlert, stateKey, metric, key);
            await RecordResolutionAsync(new AlertResolution(
                key, serverName, metric,
                metric + " Cleared", $"{serverName}: no database has an overdue {factName}"), cancellationToken);
        }
    }

    /// <summary>
    /// The 100 percent bar is the mute: a user sets a database's (or server's) warning bar to 100 to quiet it, and sets the critical bar to 100 to quiet
    /// only the critical page. The days-left grade (#8818) honors it the same way, so a muted bar is never raised by days. A days grade that would
    /// land on a muted bar drops to the next bar that is not muted. The tool and the cards keep the true band: only the alert is quieted.
    /// </summary>
    internal static IdentityBand MutedGrade(IdentityBand graded, double percent, int warning, int critical)
    {
        if (graded.Reason != IdentityCapacityMath.ReasonDays)
        {
            return graded;
        }

        if (warning >= 100)
        {
            return IdentityCapacityMath.Grade(percent, null, warning, critical);
        }

        if (graded.Band == IdentityCapacityMath.BandCritical && critical >= 100)
        {
            var byPercent = IdentityCapacityMath.Grade(percent, null, warning, critical);
            return byPercent.Band == IdentityCapacityMath.BandWarning ? byPercent : new IdentityBand(IdentityCapacityMath.BandWarning, IdentityCapacityMath.ReasonDays);
        }

        return graded;
    }

    /// <summary>The scans the Identity Capacity alert judges: seven days, the window <c>get_identity_capacity</c> reads by default, so a database
    /// the pass budget has not reached again keeps the answer of its last scan.</summary>
    internal static readonly TimeSpan IdentityCapacityWindow = TimeSpan.FromHours(168);

    /// <summary>Longest list of columns the alert's detail names before it says how many more there are.</summary>
    internal const int IdentityCapacityDetailColumns = 10;

    /// <summary>
    /// The newest scan of each database in the last <see cref="IdentityCapacityWindow"/> (#6875), or null when no database was scanned in it.
    /// A database is judged by its own newest marker. The narrow read: this runs every sweep per server and judges only the columns, so it
    /// skips the listing of databases waiting or skipped that <see cref="DarlingIdentityCapacityReader.ReadAsync"/> adds.
    /// </summary>
    internal async Task<IdentityCapacityRead?> ReadIdentityCapacityAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        var now = _utcNow();
        var read = await ReadWithOneRetryAsync(
            token => DarlingIdentityCapacityReader.ReadNewestScansAsync(
                postgres, serverId, DatabaseFilter.All, now - IdentityCapacityWindow, now, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds, logger: _logger, cancellationToken: token),
            serverId, IdentityCapacityReadName, cancellationToken);
        /* #10247: a read whose every scanned database was left out (set OFFLINE, or dropped) still judged them, and judged them clean, so an open
           alert for them clears. A window with no scan at all judges nothing. */
        return read.HasScan || read.Omitted.Count > 0 ? read : null;
    }

    /// <summary>
    /// Edge-applies "Identity Capacity" (#6875) from <see cref="ReadIdentityCapacityAsync"/>. A column is judged by the same percent and the same
    /// <see cref="IdentityCapacityMath.Grade"/> the tool and the Viewer use, against the percent bars that apply to its server and
    /// database (a threshold override replaces the global bar for that scope, the critical bar never below the warning bar) and the fixed days-left bars
    /// (#8818: under 30 days is warning, under 7 critical, the worse grade wins, and no days grade without a rate). Fires once when a column
    /// reaches a bar, again when the worst band rises from warning to critical, re-fires after the cooldown while one stands, and writes one
    /// "Identity Capacity Cleared" history row when no column is at a bar any more. A null <paramref name="read"/> judges nothing. Off unless the
    /// <c>identity_capacity_enabled</c> setting is on, and gated on the master alerts switch. A column an Identity Capacity exclusion covers (#10154) is
    /// not judged: the read marks it, and the alert skips it.
    /// </summary>
    internal async Task ApplyIdentityCapacityAsync(
        int serverId, string serverName, IdentityCapacityRead? read, CancellationToken cancellationToken, int? sweepGeneration = null)
    {
        if (IsStaleSweep(serverId, sweepGeneration) || !_settings.AlertsEnabled || !_identityCapacityEnabled() || read is null)
        {
            return;
        }

        var key = Key(serverId);
        var now = _utcNow();
        var globalWarning = Math.Clamp(_identityCapacityWarningPercent(), 1, 100);
        var globalCritical = Math.Clamp(_identityCapacityCriticalPercent(), globalWarning, 100);
        var hits = new List<(IdentityColumnFact Column, double Percent, string Band, string? Reason, int Warning, int Critical)>();
        foreach (var column in read.Columns)
        {
            /* #10154: an excluded column is managed by hand (gaps reused with IDENTITY_INSERT, the negative side in use), so its percent does not say
               the table is running out. It is not judged, so a server whose only column at a bar is excluded clears. */
            if (column.PercentUsed is not double percent || column.IsExcluded)
            {
                continue;
            }

            var warning = Math.Clamp(_resolveThreshold(DarlingThresholdKeys.IdentityCapacityWarning, key, column.DatabaseName, globalWarning), 1, 100);
            var critical = Math.Max(warning, Math.Clamp(_resolveThreshold(DarlingThresholdKeys.IdentityCapacityCritical, key, column.DatabaseName, globalCritical), 1, 100));
            /* #8818: the percent grade against this scope's bars and the days-left grade against the fixed days bars, the worse winning. */
            var graded = MutedGrade(IdentityCapacityMath.Grade(percent, column.Exhaustion?.DaysLeft, warning, critical), percent, warning, critical);
            if (graded.Band != IdentityCapacityMath.BandOk)
            {
                hits.Add((column, percent, graded.Band, graded.Reason, warning, critical));
            }
        }

        if (hits.Count > 0)
        {
            /* The worst first: critical before warning, then the fullest. A column banded on days can be less full than one banded on percent. */
            hits.Sort((a, b) => IdentityCapacityMath.Rank(b.Band).CompareTo(IdentityCapacityMath.Rank(a.Band)) is var byBand and not 0 ? byBand : b.Percent.CompareTo(a.Percent));
            var isCritical = hits.Any(h => h.Band == IdentityCapacityMath.BandCritical);
            _activeIdentityCapacity[key] = true;
            await SeedStandingStateAsync(_lastIdentityCapacityAlert, key, key, key, IdentityCapacityMetric, cancellationToken, ranked: true);
            var decision = DecideStateAlert(_lastIdentityCapacityAlert, key, IdentityCapacityMetric, key, now, out var refire, severityRank: isCritical ? 2 : 1);
            if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
            {
                _lastIdentityCapacityAlert[key] = now;
                var worst = hits[0];
                var worstBar = worst.Band == IdentityCapacityMath.BandCritical ? worst.Critical : worst.Warning;
                var worstOnDays = worst.Reason == IdentityCapacityMath.ReasonDays && worst.Column.Exhaustion is not null;
                var worstDays = worstOnDays ? worst.Column.Exhaustion!.Value.DaysLeft : 0;
                var worstDaysBar = worst.Band == IdentityCapacityMath.BandCritical ? IdentityCapacityMath.CriticalDays : IdentityCapacityMath.WarningDays;
                var lines = hits.Take(IdentityCapacityDetailColumns).Select(h =>
                    $"{h.Column.DatabaseName}.{h.Column.SchemaName}.{h.Column.TableName}.{h.Column.ColumnName}: {h.Percent.ToString("F1", CultureInfo.InvariantCulture)}% used ({h.Band}{(h.Reason == IdentityCapacityMath.ReasonDays ? " on days left" : "")}), " +
                    (h.Column.Exhaustion is { } e
                        ? $"about {e.DaysLeft.ToString("F0", CultureInfo.InvariantCulture)} days to exhaustion."
                        : "days to exhaustion unknown."));
                var more = hits.Count > IdentityCapacityDetailColumns ? $" And {hits.Count - IdentityCapacityDetailColumns} more." : "";
                var delivery = await FireAsync(
                    key, serverName, IdentityCapacityMetric,
                    worstOnDays ? $"{worstDays.ToString("F1", CultureInfo.InvariantCulture)} days" : $"{worst.Percent.ToString("F1", CultureInfo.InvariantCulture)}%",
                    worstOnDays ? $"{worstDaysBar.ToString("F0", CultureInfo.InvariantCulture)} days" : $"{worstBar.ToString(CultureInfo.InvariantCulture)}%",
                    detail: StateRepeatNote(decision, refire) +
                        $"{CountText.Plural(hits.Count, "identity column")} on this server {(hits.Count == 1 ? "is" : "are")} near the end of {(hits.Count == 1 ? "its" : "their")} type. An identity column that runs out stops every insert into its table. " +
                        string.Join(" ", lines) + more,
                    severity: isCritical ? AlertSeverityLevel.Critical : AlertSeverityLevel.Warning,
                    shortMessage: $"{CountText.Plural(hits.Count, "identity column")} near the end of {(hits.Count == 1 ? "its" : "their")} type, fullest {worst.Column.DatabaseName}.{worst.Column.TableName}.{worst.Column.ColumnName} at {worst.Percent.ToString("F1", CultureInfo.InvariantCulture)}% used",
                    numericCurrentValue: worstOnDays ? worstDays : worst.Percent,
                    numericThresholdValue: worstOnDays ? worstDaysBar : worstBar,
                    cancellationToken);
                if (IsStaleSweep(serverId, sweepGeneration))
                {
                    return;
                }

                NoteStateSend(IdentityCapacityMetric, key, delivery);
            }
        }
        else if (SawStateClear(IdentityCapacityMetric, key) && _activeIdentityCapacity.TryRemove(key, out var was) && was)
        {
            EndStateAlert(_lastIdentityCapacityAlert, key, IdentityCapacityMetric, key);
            await RecordResolutionAsync(new AlertResolution(
                key, serverName, IdentityCapacityMetric,
                "Identity Capacity Cleared", $"{serverName}: no identity column is at its warning bar"), cancellationToken);
        }
    }

    /* ---------------- connection lost / restored (connect-edge driven) ---------------- */

    /// <summary>
    /// Applies a connect-attempt outcome for one server and fires the connection edge. Called from the
    /// loop's <see cref="DarlingWorker.TryConnectAsync"/> success (online) and failure (offline) branches.
    /// The per-server state machine fires "Server Unreachable" only on a genuine online→offline transition
    /// and "Server Restored" only on offline→online — a repeated failed reconnect (offline→offline) does
    /// NOT re-fire, and the first-ever outcome (Unknown→online/offline) is a silent baseline, mirroring the
    /// Dashboard's skip-first-check. Both edges are FULL alerts (email/webhook, Dashboard parity — the
    /// restore is not a silent resolution). State is tracked even while alerts are disabled so re-enabling
    /// resumes from the correct baseline; only delivery is gated — on the master switch AND the V20
    /// connection-change notify toggle (<see cref="DarlingAlertSettings.NotifyConnectionChanges"/>).
    /// The delivery portion is failure-isolated (a throwing mute-check can't propagate out of the un-guarded
    /// sweep loop and stop the fleet); the state machine advances first, so isolation never corrupts the edge.
    /// </summary>
    public async Task ApplyConnectionOutcomeAsync(
        int serverId, string serverName, bool online, string? error, CancellationToken cancellationToken)
    {
        /* #4795: the server's generation, read before anything else. A send to a dead mail host can take 30
           seconds to fail, and a removal lands on another thread while it does. The state advanced below went with
           the removal, and whatever the send's answer would write when it returns (the down stamp, the retry due
           time) would land on the registration that takes the server's place, which has the same id: it is a hash
           of the storage name. Both delivery branches check the generation after their send. Removal and add both
           bump it, so a send that spans either is stale. */
        var generation = GenerationOf(serverId);
        var key = Key(serverId);
        var previous = _connectionState.TryGetValue(key, out var s) ? s : ConnectionState.Unknown;
        _connectionState[key] = online ? ConnectionState.Online : ConnectionState.Offline;

        /* Record that collection is now possible for this server this run — arms the consecutive-failure arm
           of the collection-stopped check (tracked regardless of the alerts switch, so re-enabling has a
           correct baseline). The staleness arm needs no arming: see JudgeCollectionStopped. */
        if (online)
        {
            _hasBeenOnline[key] = true;

            /* #4795: an online observation ends the outage, and with it any retry still pending for a down alert
               that no channel delivered. Cleared here rather than inside the delivery gate below so a restore
               seen while alerts were off cannot leave the old outage's due time to fire a StillDown in the next. */
            _connectionRetries.Clear(key);
        }

        /* The shared policy (#1659) replaces the inline edge machine: same edge-only semantics by default,
           plus the two OPT-INs — announce a server already down on its first-ever attempt, and re-announce a
           standing outage every N minutes. One definition with Lite (ConnectionAlertPolicy), the
           SqlErrorClassification discipline. */
        /* #4732: the clock is read once, and that reading is both the policy's "now" and the "now" the retry's due
           time is clamped against, so a backward clock step cannot leave the still-down retry waiting out the step. */
        var nowUtc = _utcNow();
        var decision = ConnectionAlertPolicy.Decide(
            previousOnline: previous switch
            {
                ConnectionState.Online => true,
                ConnectionState.Offline => false,
                _ => null,
            },
            online,
            _notifyConnectionDownAtStartup(),
            _connectionRefireMinutes() is int refire && refire > 0 ? TimeSpan.FromMinutes(refire) : null,
            /* #4732: a stamp ahead of the clock (it stepped back) is replaced by this reading, not waited out. */
            LastFiredStamp.TryGet(_lastConnectionDownAlertUtc, key, nowUtc, out var lastDown) ? lastDown : null,
            nowUtc,
            _connectionRetries.DueUtc(key, nowUtc));

        /* Delivery is gated on the master switch AND the connection-change notify toggle (V20); the state
           machine above already advanced, so toggling either off then back on resumes from the correct
           baseline rather than replaying a stale edge — the same "track always, deliver conditionally"
           posture the master switch already had. (The re-fire clock is stamped only on DELIVERY, below, so a
           suppressed decision does not consume the window.) */
        if (!_settings.AlertsEnabled || !_notifyConnectionChanges())
        {
            return;
        }

        /* Isolate the DELIVERY portion (the state machine already advanced above, so wrapping only the fire can
           never corrupt the edge). FireAsync's pre-deliver mute-check seam (_isAlertMuted → a mute rule's
           Matches()) is NOT internally isolated, and this method is called straight from the un-guarded sweep
           loop (DarlingWorker.TryConnectAsync) — whose OWN catch RE-CALLS this with online:false — so a throwing
           mute-check here would propagate out of that catch and stop collection for the whole fleet. Same
           isolation the sibling self-alerts use (EvaluateStoreAlertsAsync / EvaluateDiskPressureAsync).
           Cancellation still propagates. */
        try
        {
            if (decision == ConnectionAlertDecision.Restored)
            {
                /* Severity null → the shared AlertSeverity map renders "Server Restored" green/RESOLVED. */
                await FireAsync(
                    key, serverName, "Server Restored", "Online", "Online",
                    detail: $"{serverName}: connection restored",
                    severity: null,
                    shortMessage: "connection restored",
                    /* "Online" both sides. */
                    numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                    cancellationToken);
                /* #4795: the removal already dropped this server's down stamp. Clearing it now would clear the
                   stamp of a registration that took its place and went down while this notice was sending. */
                if (IsStaleSweep(serverId, generation))
                {
                    return;
                }

                _lastConnectionDownAlertUtc.TryRemove(key, out _);
            }
            else if (decision is ConnectionAlertDecision.Lost
                     or ConnectionAlertDecision.AlreadyDownAtFirstSight
                     or ConnectionAlertDecision.StillDown)
            {
                /* Every down flavor delivers under the SAME "Server Unreachable" metric name — downstream
                   automation (the #1659 reporter's webhook-driven auto-heal loop) matches on it, and a
                   re-fire exists precisely to re-trigger that match. The detail says which flavor. */
                var reason = string.IsNullOrWhiteSpace(error) ? "Connection failed" : error!;
                /* #4795: with re-fire off a StillDown can only be the retry of an alert no channel delivered, and
                   "re-alerting every 0 min" would be false. With re-fire on the text stays as it was. */
                var detail = decision switch
                {
                    ConnectionAlertDecision.AlreadyDownAtFirstSight =>
                        $"Already unreachable when monitoring started: {reason}",
                    ConnectionAlertDecision.StillDown when _connectionRefireMinutes() <= 0 =>
                        $"Still unreachable (the previous alert reached no channel, so it is sent again): {reason}",
                    ConnectionAlertDecision.StillDown =>
                        $"Still unreachable (re-alerting every {_connectionRefireMinutes()} min): {reason}",
                    _ => reason,
                };
                var delivery = await FireAsync(
                    key, serverName, "Server Unreachable", reason, "Online",
                    detail: detail,
                    severity: AlertSeverityLevel.Critical,
                    shortMessage: reason,
                    /* #1881: the value is the DRIVER'S error message, whose numbers are error codes and
                       timeouts ("Login timeout expired", "error 10060"). Whatever the parser found in one
                       was never a measurement of this server's reachability. */
                    numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                    cancellationToken);
                /* #4795: the server was removed (or removed and added again) while this was sending. What the
                   answer would record, the down stamp and a retry due time, belongs to the registration that was
                   forgotten, and Forget has cleared both already. Written now, they would make the next
                   registration's still-down pass send "the previous alert reached no channel" for an alert it
                   never had, or hold back the announcement its re-fire is about to make. */
                if (IsStaleSweep(serverId, generation))
                {
                    return;
                }

                _lastConnectionDownAlertUtc[key] = _utcNow();
                NoteRetrySend(_connectionRetries, key, "Server Unreachable", delivery);
            }
            /* None → steady state or silent baseline. */
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: the DELIVERY path, not a condition read. */
            _logger?.LogError(ex, "[{Server}] Connection-change self-alert delivery failed: {Message}", serverName, ex.Message);
        }
    }

    /* ---------------- Availability Group health (#991, store-polled) ---------------- */

    /* The readings, the AgSyncJudgement outcome and the pure decisions (IsFailover, DecideConnection,
       DecideSuspension, JudgeSync) all moved to PerformanceMonitor.Common.AgAlertPolicy so Lite judges by
       the identical rules (#1696). What stays here is what is genuinely Darling-shaped: the per-grain edge
       STATE, the store reads, the cooldown, and delivery through the shared deliverer. */

    /// <summary>
    /// Edge-applies the two REPLICA-grain AG conditions from the latest snapshot — "AG Failover" (role_desc
    /// changed since the previous sweep) and "AG Replica Disconnected"/"AG Replica Reconnected"
    /// (connected_state_desc crossed DISCONNECTED). Both are pure transitions per ag+replica, and the FIRST
    /// sighting of a replica is a silent BASELINE (the <c>ConnectionAlertPolicy</c> discipline): a service that
    /// starts up must not page "failover" simply because it has never seen the role before, nor "disconnected"
    /// for a replica that was already down when monitoring began — a genuine change from a known state is the
    /// signal. A NULL state string is skipped rather than treated as a transition, so WSFC quorum loss (which
    /// nulls the catalog views wholesale) cannot spray alerts for every replica at once.
    /// Gated on the master alerts switch AND <c>notify_ag_health</c>, the sibling gate shape
    /// <see cref="ApplyCaptureDownAsync"/> uses for its blocking/deadlock opt-in. Testable directly with a
    /// recording deliverer + a controllable clock.
    /// </summary>
    /// <param name="sweepGeneration">#4795: the <see cref="GenerationOf"/> the sweep captured before it started
    /// reading. When it is given and the server has been forgotten since, the reading belongs to a server that is
    /// gone, so this claims no group and delivers nothing. Null (the default) evaluates whatever it is handed.</param>
    internal async Task ApplyAgReplicaHealthAsync(
        int serverId,
        string serverName,
        IReadOnlyList<AgReplicaReading> replicas,
        CancellationToken cancellationToken,
        int? sweepGeneration = null)
    {
        if (!_settings.AlertsEnabled || !_notifyAgHealth())
        {
            return;
        }

        foreach (var replica in replicas)
        {
            /* #4795: checked per replica, not once, because the loop waits on each delivery and the removal can
               land in between; the next replica would otherwise claim the group for a server that is gone. */
            if (IsStaleSweep(serverId, sweepGeneration))
            {
                return;
            }

            /* #1696 fleet-side de-dup: one monitored server judges each AG, so a fully-monitored 3-node AG
               reports a failover ONCE instead of once per node that can see it. A server with a strictly
               better vantage takes over — a secondary yielding to the primary, whose view is the only
               complete one. The state key drops serverId for the same reason: whoever is authoritative
               reads and writes the SAME edge state, so authority moving cannot re-baseline and lose an
               alert, and cannot double-fire one either. */
            if (!IsAuthoritativeFor(serverId, replica.AgName, replicas))
            {
                continue;
            }

            var key = AgReplicaKey(replica.AgName, replica.ReplicaServerName);

            /* --- 1. Failover: the role changed since we last looked. --- */
            if (!string.IsNullOrEmpty(replica.RoleDesc))
            {
                _agReplicaRole.TryGetValue(key, out var previousRole);
                bool failover = AgAlertPolicy.IsFailover(previousRole, replica.RoleDesc);

                /* #4795: a failover is an edge, and the role marker moves to the new role before the send. When
                   every channel failed the marker goes back to the prior role (below), so the next sweep sees the
                   change again; until the failed-send delay is up the marker is left alone and the edge held back,
                   so a lasting channel failure is tried at 1, 2, 4 ... minutes rather than on every sweep. */
                var failoverRetryKey = AgRetryKey(AgFailoverMetric, key);
                bool failoverHeld = failover && _agRetries.RetryPending(failoverRetryKey, _utcNow());
                if (!failoverHeld)
                {
                    _agReplicaRole[key] = replica.RoleDesc;
                }

                if (!failover)
                {
                    _agRetries.Clear(failoverRetryKey);
                }

                /* #3653 A5 asked whether this edge should also forget the server's delta baselines
                   (_deltas.ClearServer), and the answer is no, deliberately. Two reasons, both about WHICH
                   server. First, this edge fires from the AUTHORITATIVE vantage for the AG (#1696 de-dup above),
                   which is a monitored connection that can SEE the role change — not necessarily the one whose
                   counters moved; `serverId` here names the observer. Second, a role change is a fact about a
                   replica, not about which instance a connection reaches: a registration pointed at a node
                   directly keeps reading that node's cumulative DMVs through the failover, the counters are
                   continuous, and forgetting them would throw one honest interval away on every replica of the
                   AG at the moment the charts matter most. The registration that DOES change instance — one
                   pointed at the listener — reports a different @@SERVERNAME and sqlserver_start_time after the
                   failover, and that pair is what the identity-epoch carrier (CpuUtilizationCollector ->
                   ServerEpoch) compares every minute against the persisted one; the forget happens there, on
                   the server whose counters actually moved, and this edge stays an alert about a role. */
                if (failover && !failoverHeld)
                {
                    var failoverDelivery = await FireAsync(
                        Key(serverId), serverName, AgFailoverMetric, replica.RoleDesc, previousRole!,
                        detail: $"Availability Group '{replica.AgName}': replica {replica.ReplicaServerName} changed " +
                            $"role from {previousRole} to {replica.RoleDesc}. A role change is either a failover somebody " +
                            "performed or an automatic one the cluster performed after a health-check timeout. If nobody " +
                            "initiated it, the previous primary had a problem worth finding. Confirm the new primary is the " +
                            "node you want serving the workload, check the WSFC cluster log for the failover reason, and " +
                            "verify that backups, index maintenance and integrity checks run against the new primary.",
                        severity: AlertSeverityLevel.Warning,
                        shortMessage: $"{replica.ReplicaServerName} in AG {replica.AgName} changed role from " +
                            $"{previousRole} to {replica.RoleDesc}",
                        /* Role descs both sides ("SECONDARY" -> "PRIMARY"). */
                        numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                        cancellationToken);
                    if (NoteRetrySend(_agRetries, failoverRetryKey, AgFailoverMetric, failoverDelivery))
                    {
                        /* IsFailover is true only with a known prior role, so this puts back a real value. */
                        _agReplicaRole[key] = previousRole!;
                    }
                }
            }

            /* --- 2. Disconnected / reconnected. --- */
            if (!string.IsNullOrEmpty(replica.ConnectedStateDesc))
            {
                _agReplicaConnectedState.TryGetValue(key, out var previousState);

                /* #1696 (V37): "AG Replica Disconnected" was a pure edge, so a replica that stayed
                   disconnected for a week announced it ONCE. The #1659 treatment: re-announce every N
                   minutes while it is still down (0 = off, the shipped default, so nothing starts
                   re-alerting on upgrade). Re-fires deliver under the SAME metric name, because webhook
                   automation keyed on it is exactly what a re-fire exists to re-trigger.

                   #2426 moved the combined decision into the shared policy rather than leaving it as an
                   expression here: Lite grew the same knob, and the parts with sharp corners — a re-fire
                   must not double up with the edge that just fired, and an unrecognized state string must
                   not count as down — are precisely the parts that drift when written twice. What stays
                   here is what is genuinely this app's: the stamp, and the delivery it is stamped on. */
                int refireMinutes = _agDisconnectRefireMinutes();
                var disconnectRetryKey = AgRetryKey(AgReplicaDisconnectedMetric, key);
                /* #4732: one clock reading is the policy's "now" and the "now" the retry's due time is clamped against. */
                var nowUtc = _utcNow();
                var connection = AgAlertPolicy.DecideConnection(
                    previousState,
                    replica.ConnectedStateDesc,
                    refireMinutes > 0 ? TimeSpan.FromMinutes(refireMinutes) : null,
                    /* #4732: a stamp ahead of the clock (it stepped back) is replaced by this reading, not waited out. */
                    LastFiredStamp.TryGet(_lastAgDisconnectAlert, key, nowUtc, out var lastDown) ? lastDown : (DateTime?)null,
                    nowUtc,
                    _agRetries.DueUtc(disconnectRetryKey, nowUtc));
                _agReplicaConnectedState[key] = replica.ConnectedStateDesc;

                bool stillDisconnected = connection == AgConnectionDecision.StillDisconnected;

                if (connection == AgConnectionDecision.Disconnected || stillDisconnected)
                {
                    /* #2426: the re-fire says so in the DETAIL, not only in the short message. ShortMessage is
                       the interactive toast body and reaches neither the history row nor the email —
                       DarlingAlertDeliverer forwards DetailText — so an operator opening Alert Detail on the
                       sixth re-announcement read text byte-identical to the first notice, which is precisely
                       the "a week-long outage reads like a blip" problem this knob exists to end. The
                       connection re-fire above already bakes it into detail; this is its AG twin, worded to
                       match Lite's so the two SKUs' history rows say the same thing. */
                    /* #4795: with re-fire off a still-disconnected decision can only be the retry of an alert no
                       channel delivered, and "re-alerting every 0 min" would be false. */
                    var opening = stillDisconnected
                        ? refireMinutes <= 0
                            ? $"Availability Group '{replica.AgName}': replica {replica.ReplicaServerName} is STILL " +
                                "DISCONNECTED from the primary (the previous alert reached no channel, so it is sent again)."
                            : $"Availability Group '{replica.AgName}': replica {replica.ReplicaServerName} is STILL " +
                                $"DISCONNECTED from the primary (re-alerting every {refireMinutes.ToString(CultureInfo.InvariantCulture)} min)."
                        : $"Availability Group '{replica.AgName}': replica {replica.ReplicaServerName} is DISCONNECTED " +
                            "from the primary.";

                    var disconnectDelivery = await FireAsync(
                        Key(serverId), serverName, AgReplicaDisconnectedMetric, replica.ConnectedStateDesc, "CONNECTED",
                        detail: opening +
                            " A disconnected replica receives no log at all, so it falls " +
                            "further behind every second and cannot be failed over to without losing whatever the primary " +
                            "has committed since. If it is a synchronous-commit replica, the primary also loses its " +
                            "automatic-failover partner. Check the replica's SQL Server service, the availability endpoint " +
                            "(TCP 5022 by default) and its firewall rule, the WSFC quorum, and the network between the nodes.",
                        severity: AlertSeverityLevel.Critical,
                        shortMessage: stillDisconnected
                            ? $"{replica.ReplicaServerName} in AG {replica.AgName} is STILL disconnected from the primary"
                            : $"{replica.ReplicaServerName} in AG {replica.AgName} is disconnected from the primary",
                        /* Connected-state descs both sides ("DISCONNECTED" against "CONNECTED"). */
                        numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                        cancellationToken,
                        /* The pair's incident identity rides BOTH edges, so a PagerDuty resolve lands on the
                           same per-replica key the firing's trigger opened: a single "AG:replica" member (not
                           two) so it can't be set half-way. Trailing optional, so every other FireAsync call
                           site (and the tests that pin them) stays untouched. */
                        context: new AlertContext { AgReplicaIdentity = $"{replica.AgName}:{replica.ReplicaServerName}" });

                    /* Stamped on DELIVERY, never on the decision: an alert suppressed by the master switch
                       must not consume the re-fire window (the #1659 discipline). #4795: nor one no channel
                       delivered — that alert is due again after the failed-send delay (the tracker, which also
                       holds it back until then), and the window opens on the send that gets through. */
                    if (!NoteRetrySend(_agRetries, disconnectRetryKey, AgReplicaDisconnectedMetric, disconnectDelivery))
                    {
                        _lastAgDisconnectAlert[key] = _utcNow();
                    }
                }
                else if (connection == AgConnectionDecision.Reconnected)
                {
                    /* Severity null → the shared AlertSeverity map renders the reconnect green/RESOLVED, the same
                       treatment "Server Restored" gets on the connect edge. */
                    await FireAsync(
                        Key(serverId), serverName, AgReplicaReconnectedMetric, replica.ConnectedStateDesc, "CONNECTED",
                        detail: $"Availability Group '{replica.AgName}': replica {replica.ReplicaServerName} is connected " +
                            "to the primary again. It is still behind by whatever accumulated while it was gone. Watch the " +
                            "send and redo queues until they drain before you count it as a failover target again.",
                        severity: null,
                        shortMessage: $"{replica.ReplicaServerName} in AG {replica.AgName} reconnected",
                        numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                        cancellationToken,
                        /* Same incident identity as the firing, on both edges: the pair is one incident. */
                        context: new AlertContext { AgReplicaIdentity = $"{replica.AgName}:{replica.ReplicaServerName}" });
                    _lastAgDisconnectAlert.TryRemove(key, out _);

                    /* #4795: the notice is not retried, and the outage it closes has nothing left to retry. */
                    _agRetries.Clear(disconnectRetryKey);
                }
            }
        }
    }

    /// <summary>
    /// Applies the two DATABASE-grain AG conditions from the latest snapshot, per ag+database+replica:
    /// <list type="bullet">
    /// <item><b>AG Database Suspended</b> — a pure <c>is_suspended</c> false→true transition (first sighting is
    /// a silent baseline), carrying <c>suspend_reason_desc</c>. Recovery writes one "AG Data Movement Resumed"
    /// history row, the sibling conditions' recovery shape.</item>
    /// <item><b>AG Sync Fell Behind</b> — a standing CONDITION rather than an edge, so it takes the evaluator's
    /// active-flag + <see cref="CooldownElapsed"/> idiom: fire once when a database starts breaching, re-fire
    /// only after the alert cooldown while it keeps breaching, and write one "AG Sync Recovered" row when it
    /// catches up. Each database tracks independently, so a second database falling behind fires on its own
    /// merits instead of hiding behind the first.</item>
    /// </list>
    /// Recovery fires only for a database this sweep MEASURED as caught up (see
    /// <see cref="AgSyncJudgement"/>) — never merely for one that stopped breaching, which is also what a
    /// suspend or a quorum-loss NULL looks like. Gated on the master alerts switch AND <c>notify_ag_health</c>.
    /// <para>State for a replica or database that disappears from the snapshot entirely (removed from the AG)
    /// is deliberately left in place rather than swept: an absent row is no signal, the same as a stale one,
    /// and <see cref="Forget"/> clears everything when the server leaves the monitored set.</para>
    /// Testable directly with a recording deliverer + a controllable clock.
    /// </summary>
    /// <param name="sweepGeneration">#4795: as on <see cref="ApplyAgReplicaHealthAsync"/>: given and out of date,
    /// this claims no group and delivers nothing.</param>
    internal async Task ApplyAgDatabaseHealthAsync(
        int serverId,
        string serverName,
        IReadOnlyList<AgDatabaseReading> databases,
        CancellationToken cancellationToken,
        int? sweepGeneration = null)
    {
        if (!_settings.AlertsEnabled || !_notifyAgHealth())
        {
            return;
        }

        var now = _utcNow();
        int lagThresholdSeconds = _agLagAlertSeconds();
        long redoThresholdKb = _agRedoQueueAlertKb();
        var measuredCaughtUp = new HashSet<string>(StringComparer.Ordinal);

        foreach (var database in databases)
        {
            /* #4795: checked per database, for the same reason as the replica grain's loop. */
            if (IsStaleSweep(serverId, sweepGeneration))
            {
                return;
            }

            /* Same #1696 de-dup as the replica grain: without it a fully-monitored 3-node AG reports the
               same database's lag once per node. */
            if (!IsAuthoritativeFor(serverId, database.AgName))
            {
                continue;
            }

            var key = AgDatabaseKey(database.AgName, database.DatabaseName, database.ReplicaServerName);

            /* --- 3. Data movement suspended (edge). --- */
            if (database.IsSuspended is bool suspended)
            {
                bool seen = _agDatabaseSuspended.TryGetValue(key, out var wasSuspended);
                var suspension = AgAlertPolicy.DecideSuspension(seen ? wasSuspended : null, suspended);

                /* #4795: the same put-back-and-hold as the failover edge above. The suspended marker moves
                   before the send; when every channel failed it goes back to the prior value, and until the
                   failed-send delay is up it is left alone and the edge held back. */
                var suspendedRetryKey = AgRetryKey(AgDatabaseSuspendedMetric, key);
                bool suspensionHeld = suspension == AgSuspensionDecision.Suspended
                    && _agRetries.RetryPending(suspendedRetryKey, now);
                if (!suspensionHeld)
                {
                    _agDatabaseSuspended[key] = suspended;
                }

                if (suspension != AgSuspensionDecision.Suspended)
                {
                    _agRetries.Clear(suspendedRetryKey);
                }

                if (suspension == AgSuspensionDecision.Suspended && !suspensionHeld)
                {
                    var suspendReason = string.IsNullOrWhiteSpace(database.SuspendReasonDesc)
                        ? "no reason reported"
                        : database.SuspendReasonDesc!;
                    var suspendedDelivery = await FireAsync(
                        Key(serverId), serverName, AgDatabaseSuspendedMetric, suspendReason, "SYNCHRONIZING",
                        detail: $"Availability Group '{database.AgName}': data movement for database " +
                            $"{database.DatabaseName} on replica {database.ReplicaServerName} is SUSPENDED " +
                            $"({suspendReason}). While movement is suspended the secondary receives nothing AND the " +
                            "primary cannot truncate its transaction log, so the primary's log grows until its disk " +
                            "fills. This is a primary-side outage risk, not just a secondary-side one. Fix the " +
                            "underlying cause, then resume it with ALTER DATABASE " +
                            $"[{database.DatabaseName}] SET HADR RESUME.",
                        severity: AlertSeverityLevel.Warning,
                        shortMessage: $"Data movement for {database.DatabaseName} in AG {database.AgName} is " +
                            $"suspended ({suspendReason})",
                        /* suspend_reason_desc against "SYNCHRONIZING". */
                        numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                        cancellationToken,
                        context: AgDatabaseContext(database, ("Suspend Reason", suspendReason)));
                    if (NoteRetrySend(_agRetries, suspendedRetryKey, AgDatabaseSuspendedMetric, suspendedDelivery))
                    {
                        RestoreMarker(_agDatabaseSuspended, key, seen ? wasSuspended : (bool?)null);
                    }
                }
                else if (suspension == AgSuspensionDecision.Resumed)
                {
                    await RecordResolutionAsync(new AlertResolution(
                        Key(serverId), serverName, AgDatabaseSuspendedMetric,
                        "AG Data Movement Resumed",
                        $"{serverName}: data movement for {database.DatabaseName} in AG {database.AgName} on replica " +
                        $"{database.ReplicaServerName} has resumed"), cancellationToken);
                }
            }

            /* --- 4. Sync fell behind (standing condition). --- */
            var judgement = AgAlertPolicy.JudgeSync(database, lagThresholdSeconds, redoThresholdKb, out var behindReason);
            if (judgement == AgSyncJudgement.CaughtUp)
            {
                measuredCaughtUp.Add(key);
            }
            else if (judgement == AgSyncJudgement.Behind)
            {
                _activeAgSyncBehind[key] = true;
                /* #7068: seeded from the newest open row whose context names this AG, database and replica, and closed only by a
                   recovery that names them too: two databases behind on one server each stay quiet from their own row. */
                await SeedStandingStateAsync(
                    _lastAgSyncBehindAlert, key, key, Key(serverId), AgSyncFellBehindMetric, cancellationToken,
                    ownsRow: context => AgAlertContexts.OwnsSyncFire(context, database.AgName, database.DatabaseName, database.ReplicaServerName),
                    ownsClear: clear => AgAlertContexts.OwnsSyncClear(clear.DetailText, database.AgName, database.DatabaseName, database.ReplicaServerName));
                /* #5493: a state alert (see ApplyCaptureDownAsync); the grain's stamp is the AG database's key. */
                var syncDecision = DecideStateAlert(_lastAgSyncBehindAlert, key, AgSyncFellBehindMetric, key, now, out var syncRefire);
                if (syncDecision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
                {
                    _lastAgSyncBehindAlert[key] = now;
                    var delivery = await FireAsync(
                        Key(serverId), serverName, AgSyncFellBehindMetric, behindReason, "caught up",
                        detail: StateRepeatNote(syncDecision, syncRefire) + behindReason + " A secondary that trails the primary is a data-loss window: an " +
                            "automatic failover cannot complete until it catches up, and a forced failover throws away " +
                            "everything still queued. Look at the network throughput between the replicas, the " +
                            "secondary's redo thread (it is single-threaded per database on older versions and is " +
                            "easily starved by CPU or storage latency on the secondary), and whether something on the " +
                            "primary (an index rebuild, a bulk load, a long transaction) is generating log faster " +
                            "than the secondary can consume it. Read the figures for what they measure: the lag " +
                            "seconds are how STALE the secondary's last hardened log is, not how much data is queued " +
                            "behind it, so on a quiet group a large value can simply mean nothing has been written " +
                            "recently. While data movement is suspended the redo queue is frozen at its last reading, " +
                            "and log_send_queue_size, the actual backlog measure, reports nothing at all.",
                        severity: AlertSeverityLevel.Warning,
                        shortMessage: behindReason,
                        /* #1881: JudgeSync's reason is prose that breaches on EITHER lag seconds OR redo-queue
                           KB, so the number the parser lifted out of it meant seconds on some rows and
                           kilobytes on others — and on an AG or database whose name carries a digit
                           ("Sales2024"), neither. #1846 already classified this metric state-only for exactly
                           that reason; this is the write side finally agreeing with it. */
                        numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                        cancellationToken,
                        context: AgDatabaseContext(database));
                    NoteStateSend(AgSyncFellBehindMetric, key, delivery);
                }
            }
        }

        /* Recovery is driven off the databases this sweep MEASURED as caught up — never off "everything tracked
           that did not breach". Those are different sets, and the difference is the bug: a lagging database that
           becomes SUSPENDED, or whose columns go NULL under quorum loss, stops breaching without recovering, so
           the looser rule would announce "has caught up with the primary" in the same sweep that reports it
           suspended. Iterating the measured set also makes cross-server resolution structurally impossible —
           every key in it came from THIS server's snapshot — rather than something a prefix check has to catch. */
        foreach (var key in measuredCaughtUp)
        {
            SawStateClear(AgSyncFellBehindMetric, key);
            EndStateAlert(_lastAgSyncBehindAlert, key, AgSyncFellBehindMetric, key);
            if (_activeAgSyncBehind.TryRemove(key, out _))
            {
                await RecordResolutionAsync(new AlertResolution(
                    Key(serverId), serverName, AgSyncFellBehindMetric,
                    "AG Sync Recovered",
                    $"{serverName}: {DescribeAgDatabaseKey(key)} has caught up with the primary"), cancellationToken);
            }
        }
    }

    /// <summary>
    /// The link grain of the distributed availability group alerts (#12342): "Distributed AG Link Disconnected" and "Distributed AG
    /// Link Not Healthy", each a standing condition per link (DAG + member AG) with a recovery row. Only the authoritative server for
    /// a DAG judges it (<see cref="IsDagAuthoritativeFor(int, string, IReadOnlyList{DagLinkReading})"/>), so the global primary's
    /// and the forwarder's views of one link alert once. A NULL or unrecognized state neither fires nor clears. The disconnect alert
    /// repeats on <c>ag_disconnect_refire_minutes</c>, the AG disconnect setting (0 = once per outage). Gated on the master alerts
    /// switch and <c>notify_ag_health</c>.
    /// </summary>
    internal async Task ApplyDagLinkHealthAsync(
        int serverId,
        string serverName,
        IReadOnlyList<DagLinkReading> links,
        CancellationToken cancellationToken,
        int? sweepGeneration = null)
    {
        if (!_settings.AlertsEnabled || !_notifyAgHealth())
        {
            return;
        }

        foreach (var link in links)
        {
            if (IsStaleSweep(serverId, sweepGeneration))
            {
                return;
            }

            if (!IsDagAuthoritativeFor(serverId, link.DagName, links))
            {
                continue;
            }

            var key = DagAlertPolicy.LinkKey(link.DagName, link.MemberAgName);
            var now = _utcNow();

            /* --- 1. Disconnected. --- */
            if (!string.IsNullOrEmpty(link.ConnectedStateDesc))
            {
                if (DagAlertPolicy.IsDisconnected(link.ConnectedStateDesc))
                {
                    _activeDagDisconnected[key] = true;
                    var decision = DecideStateAlert(
                        _lastDagDisconnectAlert, key, DagLinkDisconnectedMetric, key, now, out var refire,
                        refireMinutesOverride: Math.Max(0, _agDisconnectRefireMinutes()));
                    if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
                    {
                        _lastDagDisconnectAlert[key] = now;
                        bool still = decision == ConnectionAlertDecision.StillDown;
                        var delivery = await FireAsync(
                            Key(serverId), serverName, DagLinkDisconnectedMetric, link.ConnectedStateDesc!, "CONNECTED",
                            detail: DagAlertPolicy.DisconnectDetail(link, DagAlertPolicy.DisconnectOpening(link, still, refire)),
                            severity: AlertSeverityLevel.Critical,
                            shortMessage: DagAlertPolicy.DisconnectShort(link, still),
                            numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                            cancellationToken,
                            context: DagContext(link.DagName, link.MemberAgName));
                        NoteStateSend(DagLinkDisconnectedMetric, key, delivery);
                    }
                }
                else
                {
                    SawStateClear(DagLinkDisconnectedMetric, key);
                    EndStateAlert(_lastDagDisconnectAlert, key, DagLinkDisconnectedMetric, key);
                    if (_activeDagDisconnected.TryRemove(key, out _))
                    {
                        await RecordResolutionAsync(new AlertResolution(
                            Key(serverId), serverName, DagLinkDisconnectedMetric,
                            DagAlertPolicy.LinkReconnectedMetric,
                            $"{serverName}: {DagAlertPolicy.ReconnectedDetail(key)}"), cancellationToken);
                    }
                }
            }

            /* --- 2. Synchronization health. --- */
            var health = DagAlertPolicy.JudgeHealth(link.SynchronizationHealthDesc);
            if (health == DagHealthJudgement.Unhealthy)
            {
                _activeDagNotHealthy[key] = true;
                var decision = DecideStateAlert(_lastDagNotHealthyAlert, key, DagLinkNotHealthyMetric, key, now, out var refire);
                if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
                {
                    _lastDagNotHealthyAlert[key] = now;
                    var delivery = await FireAsync(
                        Key(serverId), serverName, DagLinkNotHealthyMetric, link.SynchronizationHealthDesc!, "HEALTHY",
                        detail: DagAlertPolicy.NotHealthyDetail(link, decision == ConnectionAlertDecision.StillDown, refire),
                        severity: AlertSeverityLevel.Warning,
                        shortMessage: DagAlertPolicy.NotHealthyShort(link),
                        numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                        cancellationToken,
                        context: DagContext(link.DagName, link.MemberAgName));
                    NoteStateSend(DagLinkNotHealthyMetric, key, delivery);
                }
            }
            else if (health == DagHealthJudgement.Healthy)
            {
                SawStateClear(DagLinkNotHealthyMetric, key);
                EndStateAlert(_lastDagNotHealthyAlert, key, DagLinkNotHealthyMetric, key);
                if (_activeDagNotHealthy.TryRemove(key, out _))
                {
                    await RecordResolutionAsync(new AlertResolution(
                        Key(serverId), serverName, DagLinkNotHealthyMetric,
                        DagAlertPolicy.LinkHealthyMetric,
                        $"{serverName}: {DagAlertPolicy.HealthyAgainDetail(key)}"), cancellationToken);
                }
            }
        }
    }

    /// <summary>
    /// The database grain of the distributed availability group alerts (#12342): "Distributed AG Lag" fires when the worst database
    /// <c>secondary_lag_seconds</c> on a link reaches <c>ag_lag_alert_seconds</c>, the AG lag threshold (300 by default, 0 = off), and
    /// recovers once the link is measured under it. Only the newest snapshot counts, and one server judges each DAG: this defers to the
    /// incumbent the link grain chose, or claims the group at the weakest vantage when nothing has.
    /// </summary>
    internal async Task ApplyDagLagAsync(
        int serverId,
        string serverName,
        IReadOnlyList<DagLagReading> databases,
        CancellationToken cancellationToken,
        int? sweepGeneration = null)
    {
        if (!_settings.AlertsEnabled || !_notifyAgHealth())
        {
            return;
        }

        int threshold = _agLagAlertSeconds();
        var now = _utcNow();
        foreach (var group in databases.GroupBy(d => DagAlertPolicy.LinkKey(d.DagName, d.MemberAgName), StringComparer.Ordinal))
        {
            if (IsStaleSweep(serverId, sweepGeneration))
            {
                return;
            }

            var first = group.First();
            if (!IsDagAuthoritativeFor(serverId, first.DagName))
            {
                continue;
            }

            var key = group.Key;
            var judgement = DagAlertPolicy.JudgeLag(group, threshold, out var worst);
            if (judgement == AgSyncJudgement.Behind)
            {
                _activeDagLag[key] = true;
                var decision = DecideStateAlert(_lastDagLagAlert, key, DagLagMetric, key, now, out var refire);
                if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
                {
                    _lastDagLagAlert[key] = now;
                    var reason = DagAlertPolicy.LagReason(worst, threshold);
                    var delivery = await FireAsync(
                        Key(serverId), serverName, DagLagMetric, reason, "caught up",
                        detail: DagAlertPolicy.LagDetail(reason, decision == ConnectionAlertDecision.StillDown, refire),
                        severity: AlertSeverityLevel.Warning,
                        shortMessage: reason,
                        numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                        cancellationToken,
                        context: DagContext(first.DagName, first.MemberAgName, ("Database", worst.DatabaseName)));
                    NoteStateSend(DagLagMetric, key, delivery);
                }
            }
            else if (judgement == AgSyncJudgement.CaughtUp)
            {
                SawStateClear(DagLagMetric, key);
                EndStateAlert(_lastDagLagAlert, key, DagLagMetric, key);
                if (_activeDagLag.TryRemove(key, out _))
                {
                    await RecordResolutionAsync(new AlertResolution(
                        Key(serverId), serverName, DagLagMetric,
                        DagAlertPolicy.LagRecoveredMetric,
                        $"{serverName}: {DagAlertPolicy.LagRecoveredDetail(key)}"), cancellationToken);
                }
            }
        }
    }

    private static AlertContext DagContext(string dagName, string memberAgName, params (string, string)[] extras)
    {
        var fields = new List<(string, string)>
        {
            ("Distributed Availability Group", dagName),
            ("Member Availability Group", memberAgName),
        };
        fields.AddRange(extras);
        var context = new AlertContext();
        context.Details.Add(new AlertDetailItem { Heading = dagName, Fields = fields });
        return context;
    }

    /// <summary>Whether <paramref name="serverId"/> judges <paramref name="dagName"/> right now (#12342): the first server to report it
    /// claims it, a strictly better vantage (the global primary) takes over, and a tie keeps the incumbent, as for an AG.</summary>
    private bool IsDagAuthoritativeFor(int serverId, string dagName, IReadOnlyList<DagLinkReading> snapshot)
    {
        var vantage = DagAlertPolicy.ClassifyVantage(snapshot, dagName);
        var claimed = _dagAuthority.AddOrUpdate(
            dagName,
            _ => (serverId, vantage),
            (_, current) => current.ServerId == serverId
                ? (serverId, vantage)
                : (vantage > current.Vantage ? (serverId, vantage) : current));

        return claimed.ServerId == serverId;
    }

    /// <summary>The database-grain check: defers to the incumbent the link grain chose, or claims at the weakest vantage.</summary>
    private bool IsDagAuthoritativeFor(int serverId, string dagName)
    {
        var claimed = _dagAuthority.GetOrAdd(dagName, _ => (serverId, AgVantage.Remote));
        return claimed.ServerId == serverId;
    }

    /// <summary>The server's newest <c>dag_link_states</c> snapshot and its time (#12342). Rows with no DAG or member name are dropped, as
    /// the AG reads drop rows they cannot key.</summary>
    internal async Task<(DateTime? CollectionTimeUtc, IReadOnlyList<DagLinkReading> Links)> ReadLatestDagLinkStatesAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        var rows = await DarlingDagLinkReader.GetLinkStatesAsync(postgres, serverId, _utcNow(), cancellationToken);
        DateTime? newest = null;
        var links = new List<DagLinkReading>();
        foreach (var row in rows)
        {
            newest = newest is null || row.CollectionTime > newest ? row.CollectionTime : newest;
            if (row.DagName is null || row.MemberAgName is null)
            {
                continue;
            }

            links.Add(new DagLinkReading(
                row.DagName, row.MemberAgName, row.RoleDesc, row.ConnectedStateDesc, row.SynchronizationHealthDesc,
                row.IsLocal, row.LastConnectErrorDescription));
        }

        return (newest, links);
    }

    /// <summary>The server's newest <c>dag_link_db_states</c> snapshot and its time (#12342).</summary>
    internal async Task<(DateTime? CollectionTimeUtc, IReadOnlyList<DagLagReading> Databases)> ReadLatestDagDatabaseStatesAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        var rows = await DarlingDagLinkReader.GetLinkDatabaseStatesAsync(postgres, serverId, _utcNow(), cancellationToken);
        DateTime? newest = null;
        var databases = new List<DagLagReading>();
        foreach (var row in rows)
        {
            newest = newest is null || row.CollectionTime > newest ? row.CollectionTime : newest;
            if (row.DagName is null || row.MemberAgName is null || row.DatabaseName is null)
            {
                continue;
            }

            databases.Add(new DagLagReading(
                row.DagName, row.MemberAgName, row.DatabaseName, row.SecondaryLagSeconds, row.IsSuspended, row.IsLocal));
        }

        return (newest, databases);
    }

    /// <summary>The #2109 discrete-facts context for a database-scoped AG alert — the shared
    /// builder keyed off the reading, so the fact names cannot drift from Lite's.</summary>
    private static AlertContext AgDatabaseContext(AgDatabaseReading database, params (string, string)[] extras)
        => AgAlertContexts.ForDatabase(database.DatabaseName, database.AgName, database.ReplicaServerName, extras);

    /// <summary>The prefix every AG state key for one server starts with — the scope for
    /// <see cref="Forget"/> and for the per-server recovery sweep.</summary>
    /* AG edge state is keyed by the AG GRAIN ALONE, deliberately without the serverId (#1696). An AG is one
       object no matter how many of its nodes we monitor, so whichever server is authoritative reads and
       writes the same state — which is what makes authority able to move (a secondary yielding to the
       primary) without re-baselining and losing an alert, or double-firing one. */
    private static string AgReplicaKey(string agName, string replicaServerName) =>
        agName + AgKeySeparator + replicaServerName;

    private static string AgDatabaseKey(string agName, string databaseName, string replicaServerName) =>
        agName + AgKeySeparator + databaseName + AgKeySeparator + replicaServerName;

    /// <summary>
    /// Whether <paramref name="serverId"/> is the server that judges <paramref name="agName"/> right now.
    /// The first server to report an AG claims it; a server with a STRICTLY better vantage takes over, so a
    /// secondary's one-row self-view yields to the primary's complete one as soon as the primary is
    /// monitored. Ties keep the incumbent, so authority does not oscillate between equally-placed nodes.
    /// </summary>
    private bool IsAuthoritativeFor(int serverId, string agName, IReadOnlyList<AgReplicaReading> snapshot)
    {
        var vantage = AgAlertPolicy.ClassifyVantage(snapshot, agName);
        var claimed = _agAuthority.AddOrUpdate(
            agName,
            _ => (serverId, vantage),
            (_, current) => current.ServerId == serverId
                ? (serverId, vantage)
                : (vantage > current.Vantage ? (serverId, vantage) : current));

        return claimed.ServerId == serverId;
    }

    /// <summary>
    /// The database-grain check. The replica grain runs first in the same sweep and has normally already
    /// decided who owns this AG, so this defers to the incumbent rather than re-classifying. When nothing has
    /// claimed the AG — the replica-grain snapshot was missing or stale while the database one is fresh — the
    /// caller claims it at the weakest vantage, so the group is still judged by SOMEBODY rather than by
    /// nobody. Judging once from a poor vantage beats silence; that is the direction that keeps alerts.
    /// </summary>
    private bool IsAuthoritativeFor(int serverId, string agName)
    {
        var claimed = _agAuthority.GetOrAdd(agName, _ => (serverId, AgVantage.Remote));
        return claimed.ServerId == serverId;
    }

    /// <summary>Renders a database-grain AG key back into prose for a recovery message. The key is built here
    /// and never escaped, so this is a straight positional split; an unexpected shape degrades to the raw key
    /// rather than throwing inside a recovery write.</summary>
    private static string DescribeAgDatabaseKey(string key)
    {
        var parts = key.Split(AgKeySeparator);
        return parts.Length == 3
            ? $"database {parts[1]} in AG {parts[0]} on replica {parts[2]}"
            : key;
    }

    /* ---------------- store disk pressure (fleet-level, polled) ---------------- */

    /// <summary>
    /// Pure disk-pressure decision at the SHIPPED defaults: the store volume is under pressure when its
    /// FREE space is below <see cref="DiskFreeWarnPercent"/> of the volume total AND below
    /// <see cref="DiskFreeWarnFloorGb"/> absolute (#3528 — see the floor constant for the composition).
    /// No I/O, so it pins directly. A non-positive total is treated as "can't tell" (false — the caller
    /// also guards this).
    /// <para><paramref name="percentFree"/> is the measurement the alert is ABOUT, handed back so the fire
    /// site can store it as a real numeric instead of leaving the history store to find it again by
    /// scanning <paramref name="reason"/> for digits (#1881). It is computed whenever the total is usable,
    /// including when the volume is comfortable and the answer is false — the caller only uses it on the
    /// firing path, but returning a number that is 0 for "no pressure" and 0 for "a full volume" would put
    /// the one dangerous ambiguity this metric must never have back into the signature.</para>
    /// </summary>
    internal static bool IsDiskPressure(long freeBytes, long totalBytes, out string reason, out double percentFree)
        => IsDiskPressure(freeBytes, totalBytes, DiskFreeWarnPercent, DiskFreeWarnFloorGb, out reason, out percentFree);

    /// <summary>#2107: the percent-only form — floor disabled, kept for the tests that pin the percent
    /// edge on its own. The sweep calls the two-knob overload below.</summary>
    internal static bool IsDiskPressure(long freeBytes, long totalBytes, double warnPercent, out string reason, out double percentFree)
        => IsDiskPressure(freeBytes, totalBytes, warnPercent, 0.0, out reason, out percentFree);

    /// <summary>#3528: the configurable form — the sweep passes the store-backed
    /// <c>SelfDiskFreeWarnPercent</c> AND <c>SelfDiskFreeWarnGb</c> (0 = no floor).</summary>
    internal static bool IsDiskPressure(long freeBytes, long totalBytes, double warnPercent, double floorGb, out string reason, out double percentFree)
    {
        if (totalBytes <= 0)
        {
            reason = "";
            percentFree = 0;
            return false;
        }

        percentFree = (double)freeBytes / totalBytes * 100.0;
        double freeGb = freeBytes / (1024.0 * 1024.0 * 1024.0);
        if (percentFree < warnPercent && (floorGb <= 0 || freeGb < floorGb))
        {
            reason = $"The monitor store's disk volume has only {percentFree.ToString("0.#", CultureInfo.InvariantCulture)}% free ({FormatGb(freeBytes)} of {FormatGb(totalBytes)}).";
            return true;
        }

        reason = "";
        return false;
    }

    /// <summary>
    /// The isolating entry point the worker's disk-pressure sweep calls — the fleet-level twin of
    /// <see cref="EvaluateStoreAlertsAsync"/> for the store-polled conditions. Wraps
    /// <see cref="ApplyDiskPressureAsync"/> in the SAME failure isolation the sibling store-alerts use, so a
    /// throwing seam — most notably the pre-deliver mute check (<c>_isAlertMuted</c> → a mute rule's
    /// <c>Matches</c>), which unlike Deliver/RecordResolution is NOT internally isolated — can never propagate
    /// out of the (otherwise un-guarded) collection sweep loop and stop collection for the whole fleet.
    /// Cancellation still propagates.
    /// </summary>
    public async Task EvaluateDiskPressureAsync(
        long? freeBytes, long? totalBytes, long? storeSizeBytes, CancellationToken cancellationToken,
        bool storeSizeEstimated = false)
    {
        try
        {
            await ApplyDiskPressureAsync(freeBytes, totalBytes, storeSizeBytes, cancellationToken, storeSizeEstimated);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: this method is handed its evidence as parameters and
               performs no store read — the catch covers the apply/deliver half. The reads that FEED it are counted
               at their own sites in DarlingWorker. */
            _logger?.LogError(ex, "Store disk-pressure self-alert failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Edge-applies the fleet-level Store Disk Pressure condition from a store-volume sample: fire once on
    /// entry, re-fire only after the alert cooldown while it persists, and write ONE "Store Disk Pressure
    /// Resolved" history row on recovery (mirrors the per-server conditions' edge shape). Gated on the master
    /// alerts switch. NO-OPS when free/total are null — a remote BYO store whose volume the service can't see —
    /// so it never false-alarms; the managed store's own volume is what it exists to protect.
    /// <paramref name="storeSizeBytes"/> is the last size the hourly self-metrics sweep recorded — context
    /// for the alert text only, never the trigger, which is why the sentence it renders names the sample
    /// rather than claiming the current byte count (#3199). <paramref name="storeSizeEstimated"/> (#6245) is that
    /// row's <c>size_estimated</c>: true when the figure is the hourly catalog estimate, which the sentence then marks
    /// "~" and "(estimate)" like every other place that shows the store size.
    /// Internal (tested directly, like the sibling Apply methods); the worker calls the isolating
    /// <see cref="EvaluateDiskPressureAsync"/>. Testable directly with a recording deliverer + a controllable clock.
    /// </summary>
    internal async Task ApplyDiskPressureAsync(
        long? freeBytes, long? totalBytes, long? storeSizeBytes, CancellationToken cancellationToken,
        bool storeSizeEstimated = false)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        /* Can't determine the store volume's free space (remote BYO store, or the drive was not ready) — no
           signal, so neither fire nor clear a standing alert. */
        if (freeBytes is not long free || totalBytes is not long total || total <= 0)
        {
            return;
        }

        var now = _utcNow();
        /* #2107/#3528: store-backed thresholds (clamped on read); the constants remain only as the
           shipped defaults. */
        double warnPercent = _settings.SelfDiskFreeWarnPercent;
        double floorGb = _settings.SelfDiskFreeWarnGb;
        bool pressure = IsDiskPressure(free, total, warnPercent, floorGb, out var reason, out var percentFree);

        if (pressure)
        {
            _activeDiskPressure[DiskKey] = true;

            /* #2101: a standing breach at an UNCHANGED level must not re-notify every cooldown — a
               store volume parked at 7% free is one condition, not a condition per 15 minutes. The
               same #754 worsening gate the target-server volume alert runs behind: fire on entry,
               re-fire only when free% has dropped at least the margin below the last-alerted level
               (still cooldown-limited), one resolution on recovery. This is THE self-alert with a
               real measurement, which is what makes the gate fit here and deliberately NOT on the
               state-only siblings (Collection Stopped / Agent Not Running / Capture Down) — those
               have no level to worsen, and since #5489/#5493 they are state alerts that send one alert per
               occurrence (ConnectionAlertPolicy), not a per-cooldown reminder. */
            double? lastAlertedPercent =
                _lastAlertedDiskPressurePercent.TryGetValue(DiskKey, out var lastPct) ? lastPct : (double?)null;
            if (LowDiskAlertGate.ShouldAlert(percentFree, lastAlertedPercent)
                && CooldownElapsed(_lastDiskPressureAlert, DiskKey, now))
            {
                _lastDiskPressureAlert[DiskKey] = now;
                _lastAlertedDiskPressurePercent[DiskKey] = percentFree;
                /* Names the sample rather than claiming currency: the size is the self-metrics series'
                   newest whole-store row, not a live measurement (#3199 — measuring it live cost a
                   filesystem walk on the collection loop's serial thread every five minutes, 3,177 ms of
                   a 5 s bound on a 225 GiB store). "currently" would be a claim this value cannot make.
                   The word "hourly" is deliberately absent too: that is the sweep's CADENCE, and measured
                   gaps in the series run past it, so naming it here would imply an age the row does not
                   carry. */
                var storeText = storeSizeBytes is long size
                    ? $" The store measured {(storeSizeEstimated ? "~" : "")}{FormatGb(size)}{(storeSizeEstimated ? " (estimate)" : "")} at its last self-metrics sample."
                    : "";
                var delivery = await FireAsync(
                    StoreKey(DiskKey), _storeLabel, DiskPressureMetric, reason,
                    /* #3528: the threshold string names BOTH gates when the floor is active, so the history
                       row's threshold column states the condition that actually fired. */
                    floorGb > 0
                        ? $"{warnPercent.ToString("0.#", CultureInfo.InvariantCulture)}% free and under {floorGb.ToString("0.#", CultureInfo.InvariantCulture)} GB"
                        : $"{warnPercent.ToString("0.#", CultureInfo.InvariantCulture)}% free",
                    detail: reason + storeText + " When the store volume fills, collection and every write stop " +
                        "for the WHOLE fleet, and a headless service has no dashboard to warn you. Free space on the " +
                        "store volume, shorten retention (config_collector_schedules), enable TimescaleDB compression, " +
                        "or move the store to a larger disk.",
                    severity: AlertSeverityLevel.Critical,
                    shortMessage: reason,
                    /* #1881: THE ONE SELF-ALERT WITH A REAL MEASUREMENT, and the one metric
                       AlertMetricClassifier.IsStateOnly must never list — percent-free is genuinely what
                       this alert is about, and a genuine 0 means a FULL volume. It stored the right number
                       before only because its sentence happens to reach the percent first; passing it
                       explicitly means an operator's volume path ("D2:\\") can no longer get there first,
                       and the stored value stops depending on prose word order. The threshold is a real
                       bound too, which is what separates this metric from every sibling above. */
                    numericCurrentValue: percentFree, numericThresholdValue: warnPercent,
                    cancellationToken);
                if (AfterSelfFire(DiskPressureMetric, _lastDiskPressureAlert, DiskKey, now, SharedCooldown, delivery))
                {
                    /* #4795: the worsening gate's last-alerted level was advanced before the send. Put it back, so the
                       retry still sees this level as worse than the last one that was reported. */
                    RestoreMarker(_lastAlertedDiskPressurePercent, DiskKey, lastAlertedPercent);
                }
            }
        }
        else if (_activeDiskPressure.TryRemove(DiskKey, out var was) && was)
        {
            _lastAlertedDiskPressurePercent.TryRemove(DiskKey, out _);
            await RecordResolutionAsync(new AlertResolution(
                StoreKey(DiskKey), _storeLabel, DiskPressureMetric,
                DiskPressureResolvedMetric, "Monitor store volume free space recovered"), cancellationToken);
        }
    }

    /* ---------------- store growth (fleet-level, polled hourly, #9000) ---------------- */

    /// <summary>The fixed key for the fleet-level Store Growth edge (not a real server); non-numeric so the deliverer's #1236 int.TryParse
    /// override no-ops on it, like <see cref="DiskKey"/>.</summary>
    private const string GrowthKey = "store-growth";

    /// <summary>The alert metric name the Store Growth edge fires under (#9000). A WEBHOOK AUTOMATION KEY like its siblings and keyed on by the
    /// triage map, so it is a const and must stay stable across releases. Its value in GB is the mean size over the last 24 hours less the
    /// mean over the 24 hours before.</summary>
    internal const string StoreGrowthMetric = "Store Growth";

    /// <summary>The resolution title the recovery edge records into <c>config_alert_log.metric_name</c>; the triage map aliases it back to
    /// <see cref="StoreGrowthMetric"/>.</summary>
    internal const string StoreGrowthResolvedMetric = "Store Growth Resolved";

    /// <summary>A standing breach alerts again only when its growth reaches this multiple of the growth the last alert reported (and the shared
    /// cooldown has run out). The condition reads a 24 hour window, so one spike stays true for a day.</summary>
    internal const double StoreGrowthWorseningFactor = 1.25;

    /// <summary>A day's size is a 24-hour mean, so one step in size keeps raising the growth for the 24 hours after it (from a 24th of the
    /// step to the whole step, #10789). For this long after an alert names a line, that line's growth only raises its reported marker, and
    /// its worsening test starts from the highest growth of that day. One step pages once.</summary>
    internal static readonly TimeSpan StoreGrowthSettleWindow = TimeSpan.FromHours(24);

    /// <summary>What an alert reported for one line (#10871): the highest growth it counts as reported, and when an alert last named it.
    /// <see cref="Crossed"/> is true once the line crossed while the alert stands: an open line, which the climb check does not uncross
    /// (#10897). It goes back to false at the first reading that judges the line neither crossed nor held, while the growth and the time
    /// stay. The store line is named by every alert, so a mark alone does not make it open.</summary>
    private readonly record struct StoreGrowthMark(double GrowthBytes, DateTime ReportedAt, bool Crossed = false);

    private readonly Func<StoreGrowthSettings> _storeGrowthSettings;
    private readonly ConcurrentDictionary<string, bool> _activeStoreGrowth = new();
    private readonly ConcurrentDictionary<string, DateTime> _lastStoreGrowthAlert = new();

    /// <summary>One mark per line an alert named (#10871), keyed by <see cref="StoreGrowthMarkKey"/>: the store line, named by every
    /// alert's text, and each object that crossed. In memory like the other self-alert markers, so a restart starts the alert afresh.</summary>
    private readonly ConcurrentDictionary<string, StoreGrowthMark> _storeGrowthMarks = new();

    private static string StoreGrowthMarkKey(StoreGrowthLine line) => StoreGrowthJudge.LineKey(line.IsStore, line.Name, line.Kind);

    /// <summary>
    /// The entry point the worker's hourly check calls. Skips the read when the master alerts switch or the Store Growth switch is off, reads
    /// the store once (<see cref="StoreGrowthReader"/>), and hands the reading to <see cref="ApplyStoreGrowthAsync"/> in the same failure
    /// isolation the disk-pressure sweep has. A FAILED read changes no state. <paramref name="freeBytes"/> is the store volume's free space
    /// when the service can see it (null for a remote store), and only adds the days until the volume is full to the text.
    /// </summary>
    public async Task EvaluateStoreGrowthAsync(NpgsqlDataSource postgres, long? freeBytes, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled || !_storeGrowthSettings().Enabled)
        {
            return;
        }

        StoreGrowthReading reading;
        var readClock = Stopwatch.StartNew();
        try
        {
            reading = await StoreGrowthReader.ReadAsync(postgres, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger?.LogDebug(ex, "store growth self-alert read failed after {ElapsedMs} ms", readClock.ElapsedMilliseconds);
            _readFailures?.RecordReadFailure(null, "store growth self-alert", readClock.ElapsedMilliseconds);
            return;
        }

        try
        {
            await ApplyStoreGrowthAsync(reading, freeBytes, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* Not counted as a swallowed read: the read above succeeded, this catch covers the apply/deliver half. */
            _logger?.LogError(ex, "Store growth self-alert failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Edge-applies the fleet-level Store Growth condition (#9000) from one reading. Each line an alert names (the store line, and every object
    /// that crossed) keeps its own mark (#10871). An alert is sent when a crossed line is new (no mark) or, after its
    /// <see cref="StoreGrowthSettleWindow"/>, has grown to <see cref="StoreGrowthWorseningFactor"/> times its mark, and the shared cooldown has
    /// run out. Only the store line and the objects the text lists (<see cref="StoreGrowthVerdict.Listed"/>) can send it. Inside a line's
    /// window its growth only raises its mark, so one step pages once while a listed object the alert did not name still pages. A line that
    /// crossed while the alert stands is open, and the judge keeps it crossed while it grows two days running over its line (#10897), so the
    /// last day's climb check starts a below-high alert and does not end one. A line stays open only while each reading judges it crossed
    /// or held: the first that judges it neither ends it, though another line keeps the alert standing. The first reading with the store line judged against a typical day and no line crossed or held clears the state and, when the
    /// alert had fired, writes ONE "Store Growth Resolved" row. A null reading is a read that failed, a reading whose store line cannot be
    /// judged (the last 24 hours or the 24 hours before have too few hourly samples) is a missing day, a store line with no typical day is an
    /// unknown rate, and a line held for a day before with no growth value or for an unknown rise is an unknown rate: nothing changes, except
    /// that a line judged neither crossed nor held is no longer open, on a missing store-line day too (#10911). Internal so it pins directly
    /// with a recording deliverer and a controllable clock.
    /// </summary>
    internal async Task ApplyStoreGrowthAsync(StoreGrowthReading? reading, long? freeBytes, CancellationToken cancellationToken)
    {
        var growthSettings = _storeGrowthSettings();
        if (!_settings.AlertsEnabled || !growthSettings.Enabled || reading is null)
        {
            return;
        }

        var now = _utcNow();
        /* #10897: a line that crossed on the standing alert stays crossed while it grows two days running, so the alert ends when that
           growth ends, not when the last day's climb check fails. */
        var open = new HashSet<string>(_storeGrowthMarks.Where(m => m.Value.Crossed).Select(m => m.Key));
        var verdict = StoreGrowthJudge.Judge(reading, growthSettings, open);

        /* #10897: open means crossed on the alert still standing, at this reading. A marked line judged neither crossed nor held has ended
           its growth two days running, so it is no longer open, while its growth and its time stay for the settle window and the 25 percent
           rule. A held line and a line with no verdict keep their state. Each line is judged on its own samples, so this runs before the
           store-line check below: an object that ends on a day the store line cannot be judged is no longer open either (#10911). It runs
           before the send, so a failed send's rollback restores the marks as this left them. */
        foreach (var key in verdict.Ended ?? Array.Empty<string>())
        {
            if (_storeGrowthMarks.TryGetValue(key, out var endedMark) && endedMark.Crossed)
            {
                _storeGrowthMarks[key] = endedMark with { Crossed = false };
            }
        }

        if (verdict.Store is null)
        {
            /* The store line has no growth value for the last day: the last 24 hours or the 24 hours before have fewer than
               StoreGrowthJudge.MinDaySamples hourly samples (a restart, skipped sweeps). That is a missing reading, not a recovery.
               No resolution and no alert. Every mark keeps its growth and its time, and a line judged ended is no longer open (above). */
            return;
        }

        if (!verdict.Crossed)
        {
            if (verdict.Store.BaselineBytes is null)
            {
                /* The store line has fewer than StoreGrowthJudge.MinBaselineDays daily changes in the 14 days before, so no line can be judged
                   against a typical day. An unknown rate is not the usual rate: no resolution, and a standing alert keeps its state. */
                return;
            }

            if (verdict.Held)
            {
                /* #10871: a line below an older high would cross but its day before (48 to 72 hours back) has too few hourly samples to give
                   a growth, or (#10897) it grew two days running and a span of its last day's rise has too few samples. An unknown rate is
                   not the usual rate: no resolution, no alert, and every mark keeps its growth and its time. A held line stays open, and
                   another line judged neither crossed nor held is no longer open (above). */
                return;
            }

            _storeGrowthMarks.Clear();
            if (_activeStoreGrowth.TryRemove(GrowthKey, out var was) && was)
            {
                await RecordResolutionAsync(new AlertResolution(
                    StoreKey(GrowthKey), _storeLabel, StoreGrowthMetric,
                    StoreGrowthResolvedMetric, "The store and its objects are growing at their usual rate again"), cancellationToken);
            }

            return;
        }

        _activeStoreGrowth[GrowthKey] = true;
        var headline = verdict.Store is { Crossed: true } storeLine ? storeLine : verdict.Objects[0];
        /* The store line is named by every alert's text, crossed or not, and every crossed object is marked, the ones past the listed five
           too, so an object the text leaves out does not count as new at every cooldown. Only the store line and the listed objects can
           make a page: the text lists no object past the five, so a page one of them set off would show no cause. */
        var named = new List<StoreGrowthLine> { verdict.Store };
        named.AddRange(verdict.Objects);
        var listed = new HashSet<string>(verdict.Listed.Select(StoreGrowthMarkKey)) { StoreGrowthMarkKey(verdict.Store) };
        var fresh = false;
        foreach (var line in named)
        {
            var key = StoreGrowthMarkKey(line);
            if (!_storeGrowthMarks.TryGetValue(key, out var mark))
            {
                fresh |= line.Crossed && listed.Contains(key);
                continue;
            }

            if (line.Crossed && !mark.Crossed)
            {
                /* A line named before it crossed (the store line, on an object's page) is open from the first reading it crosses. */
                mark = mark with { Crossed = true };
                _storeGrowthMarks[key] = mark;
            }

            if (now >= mark.ReportedAt && now - mark.ReportedAt < StoreGrowthSettleWindow)
            {
                /* The day mean is still taking in what the alert reported for this line: the same event, so its mark rises and it is not
                   a reason to send. */
                if (line.GrowthBytes > mark.GrowthBytes)
                {
                    _storeGrowthMarks[key] = mark with { GrowthBytes = line.GrowthBytes };
                }

                continue;
            }

            fresh |= line.Crossed && listed.Contains(key) && line.GrowthBytes >= mark.GrowthBytes * StoreGrowthWorseningFactor;
        }

        if (!fresh)
        {
            return;
        }

        if (!CooldownElapsed(_lastStoreGrowthAlert, GrowthKey, now))
        {
            return;
        }

        _lastStoreGrowthAlert[GrowthKey] = now;
        /* Every line the alert names takes the growth it reports (never below its mark) and a settle window from now. The priors come back
           if every channel fails. */
        var priorMarks = new List<(string Key, StoreGrowthMark? Mark)>();
        foreach (var line in named)
        {
            var key = StoreGrowthMarkKey(line);
            StoreGrowthMark? prior = _storeGrowthMarks.TryGetValue(key, out var mark) ? mark : null;
            priorMarks.Add((key, prior));
            _storeGrowthMarks[key] = new StoreGrowthMark(Math.Max(prior?.GrowthBytes ?? line.GrowthBytes, line.GrowthBytes), now, line.Crossed || prior is { Crossed: true });
        }

        var floorGb = headline.IsStore ? growthSettings.StoreFloorGb : growthSettings.ObjectFloorGb;
        var shortMessage = BuildStoreGrowthShortMessage(verdict);
        var delivery = await FireAsync(
            StoreKey(GrowthKey), _storeLabel, StoreGrowthMetric,
            currentValue: StoreGrowthReader.FormatGb(headline.GrowthBytes),
            thresholdValue: BuildStoreGrowthThreshold(verdict, floorGb),
            detail: BuildStoreGrowthDetail(verdict, freeBytes),
            severity: AlertSeverityLevel.Warning,
            shortMessage: shortMessage,
            numericCurrentValue: headline.GrowthBytes / (1024.0 * 1024.0 * 1024.0),
            numericThresholdValue: floorGb,
            cancellationToken);
        if (AfterSelfFire(StoreGrowthMetric, _lastStoreGrowthAlert, GrowthKey, now, SharedCooldown, delivery))
        {
            /* #4795, as on disk pressure: the marks moved before the send. Put each back so the retry still counts as new or worse, and
               each settle window back so it does not hold the retry. */
            foreach (var (key, prior) in priorMarks)
            {
                RestoreMarker(_storeGrowthMarks, key, prior);
            }
        }
    }

    /// <summary>The alert's threshold text. A crossed line on the page that is open and not known to climb (<see cref="StoreGrowthLine.Kept"/>)
    /// is not still climbing, so the text then says two days running only (#10897).</summary>
    internal static string BuildStoreGrowthThreshold(StoreGrowthVerdict verdict, int floorGb)
    {
        var multiple = StoreGrowthJudge.BaselineMultiple.ToString("0.#", CultureInfo.InvariantCulture);
        var kept = verdict.Store is { Crossed: true, Kept: true } || verdict.Listed.Any(o => o.Kept);
        var running = kept ? "two days running" : "two days running and still climbing";
        return floorGb > 0
            ? $"{multiple} times its own baseline and at least {floorGb.ToString(CultureInfo.InvariantCulture)} GB a day, at a new 14-day high, or {running}"
            : $"{multiple} times its own baseline, at a new 14-day high, or {running}";
    }

    private static string DescribeStoreGrowthLine(StoreGrowthLine line) =>
        $"{line.Name} grew {StoreGrowthReader.FormatGb(line.GrowthBytes)} against a typical {StoreGrowthReader.FormatGb(line.BaselineBytes ?? 0)}";

    /// <summary>The headline of the alert: the store's growth when it crossed, then the largest object. No em dashes and no semicolons.</summary>
    internal static string BuildStoreGrowthShortMessage(StoreGrowthVerdict verdict)
    {
        var parts = new List<string>();
        if (verdict.Store is { Crossed: true } store)
        {
            parts.Add($"The store's mean size grew {StoreGrowthReader.FormatGb(store.GrowthBytes)} in a day against a typical {StoreGrowthReader.FormatGb(store.BaselineBytes ?? 0)}");
        }

        if (verdict.Objects.Count > 0)
        {
            parts.Add(DescribeStoreGrowthLine(verdict.Objects[0]));
        }

        return string.Join(". Largest object: ", parts) + ".";
    }

    /// <summary>The alert text. No em dashes and no semicolons: it is public text.</summary>
    internal static string BuildStoreGrowthDetail(StoreGrowthVerdict verdict, long? freeBytes)
    {
        var text = new StringBuilder();
        if (verdict.Store is { } store)
        {
            if (store.GrowthBytes > 0)
            {
                text.Append(CultureInfo.InvariantCulture,
                    $"The store's mean size over the last 24 hours is {StoreGrowthReader.FormatGb(store.GrowthBytes)} above its mean over the 24 hours before. ");
            }
            else
            {
                text.Append("The store's mean size over the last 24 hours is no higher than over the 24 hours before. ");
            }

            if (store.BaselineBytes is long baseline)
            {
                text.Append(CultureInfo.InvariantCulture, $"Its typical day over the 14 days before is {StoreGrowthReader.FormatGb(baseline)}. ");
            }
            else
            {
                text.Append(CultureInfo.InvariantCulture, $"It has no typical day yet: fewer than {StoreGrowthJudge.MinBaselineDays} daily changes in the 14 days before. ");
            }
            if (freeBytes is long free && store.GrowthBytes > 0)
            {
                if (verdict.TakingIn || store.NotSteady)
                {
                    /* #10868: a crossed line on the page is taking in a change, so the store's growth holds the part taken in so far and free
                       space over it is not a count of days. #10915: free space over the store's growth is a count of days only when the
                       store's own last day is a known steady climb, although an object pages. A finished step (#10881, #10900), a step
                       still being taken in, an unknown rise or a held line (#10897) and a store held level are not, and none of them is
                       named as a change being taken in. */
                    var why = verdict.TakingIn
                        ? "while a day mean is still taking in a change"
                        : "because the store's growth over its last day is not shown to be a steady daily rate";
                    text.Append(CultureInfo.InvariantCulture,
                        $"The store volume has {StoreGrowthReader.FormatGb(free)} free. The days until it is full are left out {why}. ");
                }
                else
                {
                    var days = free / (double)store.GrowthBytes;
                    text.Append(CultureInfo.InvariantCulture,
                        $"The store volume has {StoreGrowthReader.FormatGb(free)} free. At that rate it is full in about {days.ToString("0.#", CultureInfo.InvariantCulture)} days. ");
                }
            }
        }

        if (verdict.Objects.Count > 0)
        {
            text.Append("Objects at a new high, or growing two days running, at least 3 times faster than their own typical day: ");
            text.Append(string.Join(", ", verdict.Listed.Select(DescribeStoreGrowthLine)));
            text.Append(". ");
        }

        if (verdict.TakingIn)
        {
            var names = new List<string>();
            if (verdict.Store is { Crossed: true, TakingIn: true })
            {
                names.Add("the store");
            }

            names.AddRange(verdict.Listed.Where(o => o.TakingIn).Select(o => o.Name));
            /* No start time: a day before that was usual can still hold the first hours of a slow ramp, so the change may have begun up to
               about 36 hours back (#10871). */
            text.Append(CultureInfo.InvariantCulture,
                $"Still taking in a change: {string.Join(", ", names)}. A day's size is the mean of its hourly samples, so a change shows in full only a day after it, and until then its growth is the part taken in so far, not a daily rate. ");
        }

        text.Append("Find what is writing more than before. Shorten retention (config_collector_schedules), enable TimescaleDB compression, or move the store to a larger disk.");
        return text.ToString();
    }

    /* ---------------- store autovacuum behind (fleet-level, polled hourly — #7368) ---------------- */

    /// <summary>The fixed key for the fleet-level Store Autovacuum Behind edge (not a real server); non-numeric so the
    /// deliverer's #1236 int.TryParse override no-ops on it, like <see cref="DiskKey"/>.</summary>
    private const string AutovacuumKey = "autovacuum";

    /// <summary>The alert metric name the Store Autovacuum Behind edge fires under (#7368). A WEBHOOK AUTOMATION KEY like its
    /// siblings and keyed on by the triage map, so it is a const and must stay stable across releases. Its value is the count of
    /// big tables past the line (a count metric to <c>AlertMetricClassifier</c>).</summary>
    internal const string AutovacuumBehindMetric = "Store Autovacuum Behind";

    /// <summary>The resolution title the recovery edge records into <c>config_alert_log.metric_name</c>; the triage map aliases it back
    /// to <see cref="AutovacuumBehindMetric"/>.</summary>
    internal const string AutovacuumBehindResolvedMetric = "Store Autovacuum Behind Resolved";

    /// <summary>How many hourly reads in a row must find a table over the line before the alert fires, so one large build
    /// that autovacuum catches up on within the hour does not page.</summary>
    internal const int AutovacuumBehindReadsToFire = 2;

    /// <summary>The Store Autovacuum Behind edge: <see cref="_autovacuumBehindReads"/> counts the hourly reads in a row that found a
    /// table over the line, <see cref="_activeAutovacuumBehind"/> is set once the alert has fired. All three are in memory only,
    /// like the disk-pressure edge: a service restart forgets them, so the first read after a restart counts as the first of two
    /// even when the alert was standing before, and a standing alert that clears across a restart records no resolution row.</summary>
    private readonly ConcurrentDictionary<string, int> _autovacuumBehindReads = new();
    private readonly ConcurrentDictionary<string, bool> _activeAutovacuumBehind = new();
    private readonly ConcurrentDictionary<string, DateTime> _lastAutovacuumBehindAlert = new();

    /// <summary>What the last Store Autovacuum Behind alert reported: the count of tables over the line and the worst ratio (0 when the
    /// worst table had no ratio). The worsening gate compares the next reading with it.</summary>
    internal readonly record struct AutovacuumBehindMarker(int Tables, double Ratio);

    private readonly ConcurrentDictionary<string, AutovacuumBehindMarker> _lastAlertedAutovacuumBehind = new();

    /// <summary>The ratio must rise to this multiple of the last reported ratio to count as worse. The read runs hourly and the cooldown
    /// is minutes, so without a gate a standing condition would page every hour for days (the #2101 problem on Store Disk Pressure).
    /// A table is first reported at 3 times its threshold or more, so 1.5 times steps it 3, 4.5, 6.75 and on: a clear step up, where a
    /// table creeping a few percent an hour stays quiet. A larger count of tables over the line is worse at any ratio.</summary>
    internal const double AutovacuumWorseningFactor = 1.5;

    /// <summary>True when <paramref name="reading"/> is worse than what the last alert reported: more tables over the line, or a worst
    /// ratio of <see cref="AutovacuumWorseningFactor"/> times the last one. True when nothing has been reported yet.</summary>
    internal static bool AutovacuumBehindWorsened(StoreAutovacuumReading reading, AutovacuumBehindMarker? last) =>
        last is not { } prior
        || reading.TablesOverLine > prior.Tables
        || (reading.WorstRatio is double ratio && ratio >= prior.Ratio * AutovacuumWorseningFactor);

    /// <summary>
    /// The entry point the worker's hourly autovacuum check calls. Skips the read when the master alerts switch is off, reads the
    /// store once (<see cref="StoreAutovacuumReader"/>), and hands the reading to <see cref="ApplyAutovacuumBehindAsync"/> in the
    /// same failure isolation the disk-pressure sweep has, so a throwing mute seam never reaches the un-guarded sweep loop. A
    /// FAILED read changes no state: it neither counts toward the two reads nor resolves a standing alert. Cancellation propagates.
    /// <paramref name="managedStore"/> only picks which sentence tells the operator where to change a PostgreSQL setting.
    /// </summary>
    public async Task EvaluateAutovacuumBehindAsync(
        NpgsqlDataSource postgres, bool managedStore, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        StoreAutovacuumReading reading;
        var readClock = Stopwatch.StartNew();
        try
        {
            reading = await StoreAutovacuumReader.ReadAsync(postgres, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger?.LogDebug(ex, "store autovacuum self-alert read failed after {ElapsedMs} ms", readClock.ElapsedMilliseconds);
            _readFailures?.RecordReadFailure(null, "store autovacuum self-alert", readClock.ElapsedMilliseconds);
            return;
        }

        try
        {
            await ApplyAutovacuumBehindAsync(reading, managedStore, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* Not counted as a swallowed read: the read above succeeded, this catch covers the apply/deliver half. */
            _logger?.LogError(ex, "Store autovacuum self-alert failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Edge-applies the fleet-level Store Autovacuum Behind condition (#7368) from one hourly reading. A reading with a table over the
    /// line counts as one read toward <see cref="AutovacuumBehindReadsToFire"/>. The alert fires on the second such read in a row and
    /// re-fires while the condition stands only when it is worse than what the last alert reported (see
    /// <see cref="AutovacuumBehindWorsened"/>) and the shared cooldown has run out. The first read that finds no table over the line clears
    /// the count and, when the alert had fired, writes ONE "Store Autovacuum Behind Resolved" row. A null reading is a read that
    /// failed: nothing changes. Gated on the master alerts switch. Internal so it pins directly with a recording deliverer and a
    /// controllable clock.
    /// </summary>
    internal async Task ApplyAutovacuumBehindAsync(
        StoreAutovacuumReading? reading, bool managedStore, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled || reading is null)
        {
            return;
        }

        var now = _utcNow();
        if (!reading.IsBehind)
        {
            _autovacuumBehindReads.TryRemove(AutovacuumKey, out _);
            _lastAlertedAutovacuumBehind.TryRemove(AutovacuumKey, out _);
            if (_activeAutovacuumBehind.TryRemove(AutovacuumKey, out var was) && was)
            {
                await RecordResolutionAsync(new AlertResolution(
                    StoreKey(AutovacuumKey), _storeLabel, AutovacuumBehindMetric,
                    AutovacuumBehindResolvedMetric,
                    "No table with over 1,000,000 live rows is past 3 times its analyze threshold any more"), cancellationToken);
            }

            return;
        }

        var reads = _autovacuumBehindReads.AddOrUpdate(AutovacuumKey, 1, static (_, n) => n < int.MaxValue ? n + 1 : n);
        if (reads < AutovacuumBehindReadsToFire)
        {
            return;
        }

        _activeAutovacuumBehind[AutovacuumKey] = true;
        AutovacuumBehindMarker? lastReported =
            _lastAlertedAutovacuumBehind.TryGetValue(AutovacuumKey, out var marker) ? marker : null;
        if (!AutovacuumBehindWorsened(reading, lastReported)
            || !CooldownElapsed(_lastAutovacuumBehindAlert, AutovacuumKey, now))
        {
            return;
        }

        _lastAutovacuumBehindAlert[AutovacuumKey] = now;
        _lastAlertedAutovacuumBehind[AutovacuumKey] = new AutovacuumBehindMarker(reading.TablesOverLine, reading.WorstRatio ?? 0);
        var shortMessage = BuildAutovacuumShortMessage(reading);
        var delivery = await FireAsync(
            StoreKey(AutovacuumKey), _storeLabel, AutovacuumBehindMetric,
            currentValue: reading.TablesOverLine.ToString(CultureInfo.InvariantCulture),
            thresholdValue: "0",
            detail: BuildAutovacuumDetail(reading, managedStore),
            severity: AlertSeverityLevel.Warning,
            shortMessage: shortMessage,
            numericCurrentValue: reading.TablesOverLine,
            numericThresholdValue: 0,
            cancellationToken);
        if (AfterSelfFire(AutovacuumBehindMetric, _lastAutovacuumBehindAlert, AutovacuumKey, now, SharedCooldown, delivery))
        {
            /* #4795, as on disk pressure: the marker moved before the send. Put it back so the retry still counts as worse. */
            RestoreMarker(_lastAlertedAutovacuumBehind, AutovacuumKey, lastReported);
        }
    }

    /// <summary>The closing sentence of the managed-store advice on the autovacuum cost limit (#11520). On a Windows store the service
    /// writes the cost delay and limit itself, so the sentence says where an operator's lines win. No em dash and no semicolon.</summary>
    private static readonly string ManagedVacuumThrottleSentence =
        "On a Windows store the service writes " + PerformanceMonitor.Common.WindowsVacuumTick.CostDelaySetting + " and "
        + PerformanceMonitor.Common.WindowsVacuumTick.CostLimitSetting + " to darling-managed.conf, and a line of yours below the include or in ALTER SYSTEM wins over it. "
        + "The service does not manage autovacuum_max_workers, so there is nothing for it in darling.json, and darling-managed.conf is rewritten on every start.";

    private static string FormatAutovacuumRatio(double ratio) =>
        ratio.ToString("0.#", CultureInfo.InvariantCulture);

    /// <summary>"23.7 times its threshold", or "its analyze threshold is 0" for a worst table whose threshold works out to 0, which
    /// has no ratio to quote.</summary>
    private static string DescribeAutovacuumWorst(StoreAutovacuumReading reading, string thresholdWord) =>
        reading.WorstRatio is double ratio
            ? $"at {FormatAutovacuumRatio(ratio)} times its {thresholdWord}"
            : $"whose {thresholdWord} is 0";

    internal static string BuildAutovacuumShortMessage(StoreAutovacuumReading reading) =>
        string.Create(CultureInfo.InvariantCulture,
            $"autovacuum is {(reading.AutovacuumOn ? "behind" : "off and behind")} on {reading.TablesOverLine} big {(reading.TablesOverLine == 1 ? "table" : "tables")}, worst {reading.WorstTable} {DescribeAutovacuumWorst(reading, "analyze threshold")}");

    /// <summary>The alert text. No em dashes and no semicolons: it is public text.</summary>
    internal static string BuildAutovacuumDetail(StoreAutovacuumReading reading, bool managedStore)
    {
        var text = new StringBuilder();
        text.Append(CultureInfo.InvariantCulture,
            $"{reading.TablesOverLine} {(reading.TablesOverLine == 1 ? "table" : "tables")} with over 1,000,000 live rows {(reading.TablesOverLine == 1 ? "is" : "are")} past 3 times the autoanalyze threshold on two hourly reads in a row. ");
        text.Append(CultureInfo.InvariantCulture,
            $"The worst is {reading.WorstTable} {DescribeAutovacuumWorst(reading, "threshold")} (autovacuum starts at 1 time). ");
        if (!reading.AutovacuumOn)
        {
            text.Append("Autovacuum is off on the store, so nothing is analyzing these tables. ");
        }

        text.Append(CultureInfo.InvariantCulture,
            $"{reading.WorkersInUse} of {reading.MaxWorkers} autovacuum workers are running. ");
        if (reading.LongestWorkerSeconds is double age && reading.LongestWorkerTable is { } workerTable)
        {
            text.Append(CultureInfo.InvariantCulture,
                $"The longest has been on {workerTable} for {StoreAutovacuumReader.FormatAge(age)}. ");
        }
        else if (reading.LongestWorkerSeconds is double ageOnly)
        {
            text.Append(CultureInfo.InvariantCulture,
                $"The longest has been running for {StoreAutovacuumReader.FormatAge(ageOnly)}. Its table is not shown because the store login cannot read other sessions' query text. ");
        }
        else if (reading.LongestWorkerTable is { } tableOnly)
        {
            text.Append(CultureInfo.InvariantCulture, $"The longest is on {tableOnly}. ");
        }
        else if (reading.WorkersInUse > 0)
        {
            text.Append("The longest worker's age and table are not shown because the store login cannot read other sessions' details. ");
        }

        text.Append("Tables without fresh statistics make the planner misjudge row counts, and a bad estimate shows up as a slow query or a sort that spills. ");
        if (!reading.AutovacuumOn)
        {
            text.Append("Turn autovacuum back on: set autovacuum = on, which takes a reload. Raising the worker count does nothing while it is off. ");
            text.Append(managedStore
                ? "On the managed store, set it with ALTER SYSTEM or add a line below the include line in postgresql.conf. The service does not manage this setting, so there is nothing for it in darling.json, and darling-managed.conf is rewritten on every start."
                : "Change it on the store's PostgreSQL.");
            return text.ToString();
        }

        text.Append("Raise autovacuum_vacuum_cost_limit and autovacuum_max_workers. ");
        text.Append(reading.ServerVersionNum >= 180000
            ? "On PostgreSQL 18 both take a reload, and autovacuum_max_workers can go up to autovacuum_worker_slots without a restart. "
            : "autovacuum_vacuum_cost_limit takes a reload, and autovacuum_max_workers takes a restart on this PostgreSQL version. ");
        /* #11520: a Windows server sleeps a delay below the timer tick a whole tick, so the cost limit and delay overstate the rate. */
        if (reading.SleepsATick)
        {
            text.Append(PerformanceMonitor.Common.WindowsVacuumTick.StoreNote);
        }

        text.Append(managedStore
            ? "On the managed store, set them with ALTER SYSTEM or add lines below the include line in postgresql.conf. " + ManagedVacuumThrottleSentence
            : "Change them on the store's PostgreSQL.");
        return text.ToString();
    }

    /* ---------------- store vacuum stalled (fleet-level, polled hourly, #8950) ---------------- */

    /// <summary>The fixed key for the fleet-level Store Vacuum Stalled edge (not a real server); non-numeric so the deliverer's
    /// #1236 int.TryParse override no-ops on it, like <see cref="AutovacuumKey"/>.</summary>
    private const string VacuumStalledKey = "vacuum-stalled";

    /// <summary>The alert metric name the Store Vacuum Stalled edge fires under (#8950). A WEBHOOK AUTOMATION KEY like its siblings
    /// and keyed on by the triage map, so it is a const and must stay stable across releases. Its value is the count of store
    /// tables behind on autovacuum or repeatedly cancelled (a count metric to <c>AlertMetricClassifier</c>).</summary>
    internal const string VacuumStalledMetric = "Store Vacuum Stalled";

    /// <summary>The resolution title the recovery edge records into <c>config_alert_log.metric_name</c>; the triage map aliases it back
    /// to <see cref="VacuumStalledMetric"/>.</summary>
    internal const string VacuumStalledResolvedMetric = "Store Vacuum Stalled Resolved";

    /// <summary>How many hourly reads in a row must find a stalled table before the alert fires. A table that crossed its start point
    /// minutes before a read counts as behind when its last vacuum is over a day old, and autovacuum usually reaches it well inside
    /// the hour, so one read is not enough.</summary>
    internal const int VacuumStalledReadsToFire = 2;

    /// <summary>The Store Vacuum Stalled edge, in memory only like <see cref="_autovacuumBehindReads"/> and its siblings: a service
    /// restart forgets them, so the first read after a restart counts as the first of two, and a standing alert that clears across a
    /// restart records no resolution row.</summary>
    private readonly ConcurrentDictionary<string, int> _vacuumStalledReads = new();
    private readonly ConcurrentDictionary<string, bool> _activeVacuumStalled = new();
    private readonly ConcurrentDictionary<string, DateTime> _lastVacuumStalledAlert = new();

    /// <summary>What the last Store Vacuum Stalled alert reported: the tables behind and the tables repeatedly cancelled. The
    /// worsening gate compares the next reading with it.</summary>
    internal readonly record struct VacuumStalledMarker(int Behind, int Cancelled);

    private readonly ConcurrentDictionary<string, VacuumStalledMarker> _lastAlertedVacuumStalled = new();

    /// <summary>True when <paramref name="reading"/> is worse than what the last alert reported: more tables behind or more tables
    /// repeatedly cancelled. True when nothing has been reported yet. The hours behind and the cancel counts grow on their own while
    /// the condition stands, so they never count as worse.</summary>
    internal static bool VacuumStalledWorsened(StoreVacuumStalledReading reading, VacuumStalledMarker? last) =>
        last is not { } prior
        || reading.TablesBehind > prior.Behind
        || reading.TablesRepeatedlyCancelled > prior.Cancelled;

    /// <summary>
    /// The entry point the worker's hourly autovacuum check calls. Skips the read when the master alerts switch is off, reads the
    /// store's autovacuum progress once (<see cref="DarlingStoreTableHealthReader.GetVacuumAsync"/>, bounded by the MCP read
    /// deadline), and hands the reading to <see cref="ApplyVacuumStalledAsync"/>. A FAILED read changes no state: it neither counts
    /// toward the two reads nor resolves a standing alert. Cancellation propagates.
    /// </summary>
    public async Task EvaluateVacuumStalledAsync(
        NpgsqlDataSource postgres, bool managedStore, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        StoreVacuumStalledReading reading;
        var readClock = Stopwatch.StartNew();
        try
        {
            var asOf = _utcNow();
            reading = StoreVacuumStalledReading.From(
                await DarlingStoreTableHealthReader.GetVacuumAsync(postgres, asOf, cancellationToken), asOf);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            _logger?.LogDebug(ex, "store vacuum stalled self-alert read failed after {ElapsedMs} ms", readClock.ElapsedMilliseconds);
            _readFailures?.RecordReadFailure(null, "store vacuum stalled self-alert", readClock.ElapsedMilliseconds);
            return;
        }

        try
        {
            await ApplyVacuumStalledAsync(reading, managedStore, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* Not counted as a swallowed read: the read above succeeded, this catch covers the apply/deliver half. */
            _logger?.LogError(ex, "Store vacuum stalled self-alert failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Edge-applies the fleet-level Store Vacuum Stalled condition (#8950) from one hourly reading. A reading with a stalled table
    /// counts as one read toward <see cref="VacuumStalledReadsToFire"/>. The alert fires on the second such read in a row and re-fires
    /// while the condition stands only when it is worse than what the last alert reported (<see cref="VacuumStalledWorsened"/>) and
    /// the shared cooldown has run out. The first read that finds no stalled table clears the count and, when the alert had fired,
    /// writes ONE "Store Vacuum Stalled Resolved" row. A null reading is a read that failed: nothing changes. Gated on the master
    /// alerts switch. Internal so it pins directly with a recording deliverer and a controllable clock.
    /// </summary>
    internal async Task ApplyVacuumStalledAsync(
        StoreVacuumStalledReading? reading, bool managedStore, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled || reading is null)
        {
            return;
        }

        var now = _utcNow();
        if (!reading.IsStalled)
        {
            _vacuumStalledReads.TryRemove(VacuumStalledKey, out _);
            _lastAlertedVacuumStalled.TryRemove(VacuumStalledKey, out _);
            if (_activeVacuumStalled.TryRemove(VacuumStalledKey, out var was) && was)
            {
                await RecordResolutionAsync(new AlertResolution(
                    StoreKey(VacuumStalledKey), _storeLabel, VacuumStalledMetric,
                    VacuumStalledResolvedMetric,
                    string.Create(CultureInfo.InvariantCulture,
                        $"No store table is behind on autovacuum or has had it cancelled {DarlingStoreTableHealthReader.RepeatedCancelMinimum} or more times in 24 hours any more")),
                    cancellationToken);
            }

            return;
        }

        var reads = _vacuumStalledReads.AddOrUpdate(VacuumStalledKey, 1, static (_, n) => n < int.MaxValue ? n + 1 : n);
        if (reads < VacuumStalledReadsToFire)
        {
            return;
        }

        _activeVacuumStalled[VacuumStalledKey] = true;
        VacuumStalledMarker? lastReported =
            _lastAlertedVacuumStalled.TryGetValue(VacuumStalledKey, out var marker) ? marker : null;
        if (!VacuumStalledWorsened(reading, lastReported)
            || !CooldownElapsed(_lastVacuumStalledAlert, VacuumStalledKey, now))
        {
            return;
        }

        _lastVacuumStalledAlert[VacuumStalledKey] = now;
        _lastAlertedVacuumStalled[VacuumStalledKey] = new VacuumStalledMarker(reading.TablesBehind, reading.TablesRepeatedlyCancelled);
        var delivery = await FireAsync(
            StoreKey(VacuumStalledKey), _storeLabel, VacuumStalledMetric,
            currentValue: reading.TablesStalled.ToString(CultureInfo.InvariantCulture),
            thresholdValue: "0",
            detail: BuildVacuumStalledDetail(reading, managedStore),
            severity: AlertSeverityLevel.Warning,
            shortMessage: BuildVacuumStalledShortMessage(reading),
            numericCurrentValue: reading.TablesStalled,
            numericThresholdValue: 0,
            cancellationToken);
        if (AfterSelfFire(VacuumStalledMetric, _lastVacuumStalledAlert, VacuumStalledKey, now, SharedCooldown, delivery))
        {
            /* #4795, as on the autovacuum-behind edge: the marker moved before the send. Put it back so the retry still counts as worse. */
            RestoreMarker(_lastAlertedVacuumStalled, VacuumStalledKey, lastReported);
        }
    }

    private static string StalledTables(int count) =>
        string.Create(CultureInfo.InvariantCulture, $"{count} {(count == 1 ? "table" : "tables")}");

    private static string StalledTimes(long count) =>
        string.Create(CultureInfo.InvariantCulture, $"{count} {(count == 1 ? "time" : "times")}");

    /// <summary>"last vacuumed 31 h ago", or "with no vacuum on record" for a table with a part never vacuumed since the statistics began.
    /// No hours for that one: the statistics can be older than the time they give (they survive a clean restart) and a part can be newer
    /// (a chunk made since), so no figure is true of both.</summary>
    private static string DescribeVacuumBehind(StoreVacuumStalledReading reading) =>
        reading.WorstBehindNeverVacuumed
            ? "with no vacuum on record"
            : $"last vacuumed {StoreVacuumStalledReading.FormatHours(reading.WorstBehindHours ?? 0)} ago";

    internal static string BuildVacuumStalledShortMessage(StoreVacuumStalledReading reading)
    {
        var text = new StringBuilder($"autovacuum is stalled on {StalledTables(reading.TablesStalled)}");
        if (reading.TablesBehind > 0 && reading.WorstBehindTable is { } behind)
        {
            text.Append(CultureInfo.InvariantCulture,
                $", {reading.TablesBehind} behind (worst {behind}, {DescribeVacuumBehind(reading)})");
        }

        if (reading.TablesRepeatedlyCancelled > 0 && reading.WorstCancelledTable is { } cancelled)
        {
            text.Append(CultureInfo.InvariantCulture,
                $", {reading.TablesRepeatedlyCancelled} cancelled repeatedly (worst {cancelled}, {StalledTimes(reading.WorstCancels)} in 24 hours)");
        }

        return text.ToString();
    }

    /// <summary>The alert text. No em dashes and no semicolons: it is public text.</summary>
    internal static string BuildVacuumStalledDetail(StoreVacuumStalledReading reading, bool managedStore)
    {
        var text = new StringBuilder();
        text.Append(CultureInfo.InvariantCulture,
            $"Autovacuum is stalled on {StalledTables(reading.TablesStalled)} in the store on two hourly reads in a row. ");
        if (reading.TablesBehind > 0 && reading.WorstBehindTable is { } behind)
        {
            text.Append(CultureInfo.InvariantCulture,
                $"{StalledTables(reading.TablesBehind)} {(reading.TablesBehind == 1 ? "has" : "have")} dead or inserted rows past the point where autovacuum starts and no vacuum in 24 hours. ");
            text.Append(CultureInfo.InvariantCulture, $"The worst is {behind}, {DescribeVacuumBehind(reading)}. ");
        }

        if (reading.TablesRepeatedlyCancelled > 0 && reading.WorstCancelledTable is { } cancelled)
        {
            text.Append(CultureInfo.InvariantCulture,
                $"{StalledTables(reading.TablesRepeatedlyCancelled)} had autovacuum cancelled {DarlingStoreTableHealthReader.RepeatedCancelMinimum} or more times in 24 hours. ");
            text.Append(CultureInfo.InvariantCulture, $"The worst is {cancelled}, cancelled {StalledTimes(reading.WorstCancels)}");
            text.Append(reading.WorstLastCancel is DateTime last
                ? string.Create(CultureInfo.InvariantCulture, $", last at {last:yyyy-MM-dd HH:mm} UTC. ")
                : ". ");
            text.Append("A cancelled autovacuum stops before it finishes the table, and the next one starts the table again. PostgreSQL cancels one when another session waits on a lock that conflicts with it, such as ALTER TABLE, TRUNCATE, DROP, LOCK TABLE or a TimescaleDB job that compresses or drops chunks. The store log has the lines around each cancel. ");
        }

        text.Append("Store Health in the Viewer and on the web page, and the get_store_table_health tool, list these tables first, with the store's autovacuum settings and write budget. ");
        if (reading.TablesRepeatedlyCancelled > 0)
        {
            text.Append("Move the job that takes the lock away from the times autovacuum works on the table, or run VACUUM on the table after the job. ");
        }

        if (reading.TablesBehind > 0)
        {
            text.Append("When every autovacuum worker is busy, raise autovacuum_vacuum_cost_limit and autovacuum_max_workers, or run VACUUM on the table at a quiet hour. ");
            text.Append("autovacuum_vacuum_cost_limit takes a reload, and autovacuum_max_workers takes a restart before PostgreSQL 18. ");
            /* #11520: this read has no platform or delay, so the sentence carries its own condition. */
            text.Append(PerformanceMonitor.Common.WindowsVacuumTick.ConditionalNote);
            text.Append(managedStore
                ? "On the managed store, set them with ALTER SYSTEM or add lines below the include line in postgresql.conf. " + ManagedVacuumThrottleSentence
                : "Change them on the store's PostgreSQL.");
        }

        return text.ToString().TrimEnd();
    }

    /* ---------------- custom-alert-rule health (fleet-level, polled — #3304) ---------------- */

    /// <summary>
    /// Isolating wrapper for the fleet-level custom-alert-rule-health self-alert (#3304), mirroring
    /// <see cref="EvaluateDiskPressureAsync"/>: a throwing seam (e.g. a mute rule's <c>Matches()</c>) is
    /// contained here so it can never stop the worker's fleet-global maintenance pass. The worker calls THIS;
    /// tests call the isolated <see cref="ApplyCustomRuleHealthAsync"/> directly.
    /// </summary>
    public async Task EvaluateCustomRuleHealthAsync(CustomAlertHealthReport report, CancellationToken cancellationToken)
    {
        try
        {
            await ApplyCustomRuleHealthAsync(report, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: this method is handed its evidence (the report)
               as a parameter and performs no store read — the catch covers the apply/deliver half, exactly
               like the sibling store self-alert wrappers. The read that BUILDS the report lives in
               CustomAlertEvaluator, outside this alert-pass census. */
            _logger?.LogError(ex, "Custom-alert rule-health self-alert failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Edge-applies the fleet-level "some custom alert rules are broken or never firing" condition from the
    /// <see cref="CustomAlertHealthReport"/> the <see cref="CustomAlertEvaluator"/> builds: fire once on entry,
    /// again when a rule joins the unhealthy set (naming the new ones, #5493), repeat only per
    /// <c>connection_refire_minutes</c>, and write ONE resolution row when every rule is healthy again (the Collection-Stopped standing-condition edge shape). ONE alert aggregates
    /// ALL unhealthy rules — a <c>pg_*</c> rename can break many at once, and one-alert-per-rule would be an
    /// alert storm. Gated on the master alerts switch. The rule names/errors in the report are ALREADY
    /// newline-stripped + length-capped by the evaluator, and the detail NEVER contains the compiled SQL — only
    /// the rule id/name and the catalog parse error. Internal (tested directly, like the sibling Apply methods)
    /// with a recording deliverer + a controllable clock.
    /// </summary>
    internal async Task ApplyCustomRuleHealthAsync(CustomAlertHealthReport report, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled || report is null)
        {
            return;
        }

        var now = _utcNow();
        if (report.HasIssues)
        {
            _activeCustomRuleHealth[CustomRuleHealthKey] = true;
            await SeedStandingStateAsync(
                _lastCustomRuleHealthAlert, CustomRuleHealthKey, CustomRuleHealthKey, StoreKey(CustomRuleHealthKey), CustomRuleHealthMetric, cancellationToken);

            /* #5493: a state alert (see ApplyCaptureDownAsync): one alert on entry, a repeat only per
               connection_refire_minutes. The CURRENT report is rendered each time it is sent, so a rule that breaks
               later shows up in the next repeat. */
            /* A rule that JOINS the unhealthy set while the alert stands is news: one alert that names the current
               set and says which rules are new. A rule that leaves sends nothing. */
            var currentIds = new HashSet<long>(
                report.BrokenRules.Select(r => r.RuleId).Concat(report.NeverFiringRules.Select(r => r.RuleId)));
            var newRules = new List<CustomAlertRuleHealthIssue>();
            if (_customRuleHealthIds.TryGetValue(CustomRuleHealthKey, out var previousIds)
                && LastFiredStamp.TryGet(_lastCustomRuleHealthAlert, CustomRuleHealthKey, now, out _))
            {
                newRules.AddRange(report.BrokenRules.Concat(report.NeverFiringRules)
                    .Where(r => !previousIds.Contains(r.RuleId)).OrderBy(r => r.RuleId));
                if (newRules.Count > 0)
                {
                    _lastCustomRuleHealthAlert.TryRemove(CustomRuleHealthKey, out _);
                    _stateRetries.Clear(StateRetryKey(CustomRuleHealthMetric, CustomRuleHealthKey));
                }
            }

            _customRuleHealthIds[CustomRuleHealthKey] = currentIds;
            var decision = DecideStateAlert(_lastCustomRuleHealthAlert, CustomRuleHealthKey, CustomRuleHealthMetric, CustomRuleHealthKey, now, out var refire);
            if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
            {
                _lastCustomRuleHealthAlert[CustomRuleHealthKey] = now;
                var (shortMessage, detail) = RenderCustomRuleHealth(report);
                if (newRules.Count > 0)
                {
                    detail = "New since the previous alert were " + string.Join(", ", newRules.Select(r =>
                        string.Create(CultureInfo.InvariantCulture, $"rule {r.RuleId} \"{r.RuleName}\""))) + ". " + detail;
                }

                var delivery = await FireAsync(
                    StoreKey(CustomRuleHealthKey), _storeLabel, CustomRuleHealthMetric,
                    currentValue: report.TotalIssues.ToString(CultureInfo.InvariantCulture),
                    thresholdValue: "0",
                    detail: StateRepeatNote(decision, refire) + detail,
                    severity: AlertSeverityLevel.Warning,
                    shortMessage: shortMessage,
                    /* The count of unhealthy rules is a genuine whole number (AlertMetricClassifier renders it
                       as a count); the healthy bound is 0. */
                    numericCurrentValue: report.TotalIssues,
                    numericThresholdValue: 0,
                    cancellationToken);
                NoteStateSend(CustomRuleHealthMetric, CustomRuleHealthKey, delivery);
            }
        }
        else if (SawStateClear(CustomRuleHealthMetric, CustomRuleHealthKey) && _activeCustomRuleHealth.TryRemove(CustomRuleHealthKey, out var was) && was)
        {
            EndStateAlert(_lastCustomRuleHealthAlert, CustomRuleHealthKey, CustomRuleHealthMetric, CustomRuleHealthKey);
            _customRuleHealthIds.TryRemove(CustomRuleHealthKey, out _);
            await RecordResolutionAsync(new AlertResolution(
                StoreKey(CustomRuleHealthKey), _storeLabel, CustomRuleHealthMetric,
                CustomRuleHealthResolvedMetric,
                "All custom alert rules compile and are firing-eligible again"), cancellationToken);
        }
    }

    /// <summary>
    /// Renders the aggregated health alert's one-line summary and its multi-line <c>detail_text</c> from an
    /// (already-sanitized) report. Each rule occupies its own line led by <c>"- Rule &lt;id&gt;"</c>, which
    /// cannot be read as a mute-context label by <see cref="AlertMuteContext.PopulateFromDetailText"/>; the list
    /// is capped at <see cref="MaxListedUnhealthyRules"/> with a "+N more" tail so one <c>pg_*</c> rename cannot
    /// produce an unbounded body. The compiled SQL is never included — only the rule id/name and the reason.
    /// </summary>
    private static (string ShortMessage, string Detail) RenderCustomRuleHealth(CustomAlertHealthReport report)
    {
        var shortMessage = string.Create(CultureInfo.InvariantCulture,
            $"{report.TotalIssues} custom alert {(report.TotalIssues == 1 ? "rule needs" : "rules need")} attention: {report.BrokenRules.Count} no longer {(report.BrokenRules.Count == 1 ? "compiles" : "compile")}, {report.NeverFiringRules.Count} armed but never {(report.NeverFiringRules.Count == 1 ? "fires" : "fire")}");

        var sb = new StringBuilder();
        sb.Append(shortMessage).Append('.');

        var listed = 0;
        void AppendSection(string heading, IReadOnlyList<CustomAlertRuleHealthIssue> issues)
        {
            if (issues.Count == 0 || listed >= MaxListedUnhealthyRules)
            {
                return;
            }

            sb.Append('\n').Append(heading).Append(':');
            foreach (var issue in issues)
            {
                if (listed >= MaxListedUnhealthyRules)
                {
                    break;
                }

                /* Leading "- Rule <id>" never matches a PopulateFromDetailText label; name/reason are pre-sanitized. */
                sb.Append("\n- Rule ").Append(issue.RuleId.ToString(CultureInfo.InvariantCulture))
                  .Append(" \"").Append(issue.RuleName).Append("\": ").Append(issue.Reason);
                listed++;
            }
        }

        AppendSection("Broken (will not fire)", report.BrokenRules);
        AppendSection("Armed but never fires", report.NeverFiringRules);

        var remaining = report.TotalIssues - listed;
        if (remaining > 0)
        {
            sb.Append("\n+ ").Append(remaining.ToString(CultureInfo.InvariantCulture)).Append(" more (see the service log).");
        }

        return (shortMessage, sb.ToString());
    }

    /* ---------------- external alert delivery (fleet-level, polled — #5654) ---------------- */

    /// <summary>
    /// What the drain gave up on inside <see cref="ExternalAlertsWindow"/>: the store's counts per source and status. The
    /// worker reads them with <c>ExternalAlertStore.CountUndeliveredAsync</c>; a failed read sends no report, so the
    /// standing alert is held rather than resolved on uncertainty.
    /// </summary>
    internal sealed record ExternalAlertsReport(IReadOnlyList<PerformanceMonitor.Darling.Storage.ExternalAlertUndeliveredCount> Counts)
    {
        internal int Total => Counts.Sum(c => c.Count);

        internal int Of(string status) => Counts.Where(c => c.Status == status).Sum(c => c.Count);
    }

    /// <summary>
    /// Isolating wrapper for the external-alert delivery self-alert, mirroring <see cref="EvaluateCustomRuleHealthAsync"/>:
    /// a throwing seam (a mute rule's <c>Matches()</c>) is contained here so it never stops the worker's fleet-global pass.
    /// </summary>
    public async Task EvaluateExternalAlertsAsync(ExternalAlertsReport report, CancellationToken cancellationToken)
    {
        try
        {
            await ApplyExternalAlertsAsync(report, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: the report arrives as a parameter and this method reads
               nothing; the worker's read of the counts records its own failure. */
            _logger?.LogError(ex, "External-alert delivery self-alert failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Edge-applies the "external alerts were not delivered" condition (#5654), the standing-condition shape of
    /// <see cref="ApplyCustomRuleHealthAsync"/>: one alert on entry, a repeat only per <c>connection_refire_minutes</c>
    /// (the current counts are rendered each time), and ONE resolution row, "External Alerts Delivered Again", when the
    /// window holds no expired, interrupted or failed row. Gated on the master alerts switch. The detail names sources
    /// and counts only: a source name is the registered <c>[a-z][a-z0-9_]</c> form, so it carries nothing a submitter chose
    /// freely, and no submitted title, detail or key is repeated.
    /// </summary>
    internal async Task ApplyExternalAlertsAsync(ExternalAlertsReport report, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled || report is null)
        {
            return;
        }

        var now = _utcNow();
        var total = report.Total;
        if (total > 0)
        {
            _activeExternalAlerts[ExternalAlertsKey] = true;
            await SeedStandingStateAsync(
                _lastExternalAlertsAlert, ExternalAlertsKey, ExternalAlertsKey, StoreKey(ExternalAlertsKey), ExternalAlertsUndeliveredMetric, cancellationToken);
            var decision = DecideStateAlert(_lastExternalAlertsAlert, ExternalAlertsKey, ExternalAlertsUndeliveredMetric, ExternalAlertsKey, now, out var refire);
            if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
            {
                _lastExternalAlertsAlert[ExternalAlertsKey] = now;
                var (shortMessage, detail) = RenderExternalAlerts(report);
                var delivery = await FireAsync(
                    StoreKey(ExternalAlertsKey), _storeLabel, ExternalAlertsUndeliveredMetric,
                    currentValue: total.ToString(CultureInfo.InvariantCulture),
                    thresholdValue: "0",
                    detail: StateRepeatNote(decision, refire) + detail,
                    severity: AlertSeverityLevel.Warning,
                    shortMessage: shortMessage,
                    numericCurrentValue: total,
                    numericThresholdValue: 0,
                    cancellationToken);
                NoteStateSend(ExternalAlertsUndeliveredMetric, ExternalAlertsKey, delivery);
            }
        }
        else if (SawStateClear(ExternalAlertsUndeliveredMetric, ExternalAlertsKey) && _activeExternalAlerts.TryRemove(ExternalAlertsKey, out var was) && was)
        {
            EndStateAlert(_lastExternalAlertsAlert, ExternalAlertsKey, ExternalAlertsUndeliveredMetric, ExternalAlertsKey);
            await RecordResolutionAsync(new AlertResolution(
                StoreKey(ExternalAlertsKey), _storeLabel, ExternalAlertsUndeliveredMetric,
                ExternalAlertsDeliveredAgainMetric,
                "No external alert has expired, been interrupted or failed to send in the last hour"), cancellationToken);
        }
    }

    private static (string ShortMessage, string Detail) RenderExternalAlerts(ExternalAlertsReport report)
    {
        var shortMessage = string.Create(CultureInfo.InvariantCulture,
            $"{report.Total} external {(report.Total == 1 ? "alert was" : "alerts were")} not delivered in the last hour: {report.Of("expired")} expired, {report.Of("interrupted")} interrupted, {report.Of("failed")} failed to send");

        var sb = new StringBuilder();
        sb.Append(shortMessage).Append('.');

        var perSource = report.Counts.GroupBy(c => c.SourceName, StringComparer.Ordinal).OrderBy(g => g.Key, StringComparer.Ordinal).ToList();
        foreach (var group in perSource.Take(MaxListedExternalSources))
        {
            /* Leading "- Source" never matches a PopulateFromDetailText label. */
            sb.Append("\n- Source ").Append(group.Key).Append(": ")
              .Append(string.Join(", ", group.OrderBy(c => c.Status, StringComparer.Ordinal).Select(c =>
                  string.Create(CultureInfo.InvariantCulture, $"{c.Count} {c.Status}"))));
        }

        if (perSource.Count > MaxListedExternalSources)
        {
            /* #6700: "1 more source." / "N more sources." */
            var unlisted = perSource.Count - MaxListedExternalSources;
            sb.Append("\n+ ").Append(unlisted.ToString(CultureInfo.InvariantCulture)).Append(unlisted == 1 ? " more source." : " more sources.");
        }

        sb.Append("\nExpired: still queued when its deadline passed. Interrupted: a stopped service had claimed it and it is not sent again. Failed: every channel refused it and the retries ran out.");
        return (shortMessage, sb.ToString());
    }

    /* ---------------- stale mute rules (fleet-level, polled — #3306) ---------------- */

    /// <summary>
    /// Isolating wrapper for the fleet-level stale-mute self-alert (#3306), mirroring
    /// <see cref="EvaluateCustomRuleHealthAsync"/>. The worker calls THIS; tests call the isolated
    /// <see cref="ApplyStaleMuteRulesAsync"/> directly.
    /// </summary>
    public async Task EvaluateStaleMuteRulesAsync(
        IReadOnlyList<MuteRule> rules, CancellationToken cancellationToken)
    {
        try
        {
            await ApplyStaleMuteRulesAsync(rules, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: the rules arrive as a parameter from the live
               MuteRuleService cache and this method performs no store read. */
            _logger?.LogError(ex, "Stale-mute self-alert failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Edge-applies the fleet-level "a mute rule has outlived its reason" condition (#3306): a rule that is
    /// ENABLED, has NO expiry, and was created longer than <see cref="StaleMuteAge"/> ago.
    ///
    /// <para><b>Two exclusions (#7183).</b> A recurring rule with a real bound is skipped, because its schedule
    /// is its bound: it leaves at least an hour of every day unmuted, or skips at least one day of the week
    /// (see <see cref="MuteRecurrence.CoversNearlyEveryHour"/>). A digest rule is skipped too, because it holds
    /// alerts for the daily digest and suppresses nothing. A recurring rule open 23 hours or longer on all seven
    /// days has no real bound, so it is NOT excluded and is reported like a plain open-ended mute.</para>
    ///
    /// <para><b>Why this condition exists at all.</b> A mute is a deliberate blind spot in a monitoring
    /// tool, and nothing else in this product reports that one is there. The only way to discover a mute is
    /// to ask <c>get_mute_rules</c>, which requires already suspecting it — so a mute whose justification
    /// has expired keeps suppressing a now-correct alert, and the symptom is silence. It is #2813's Retention
    /// Held shape one surface over: a correct, deliberate pause that reads as health once made.</para>
    ///
    /// <para><b>All three halves are required.</b> Unbounded alone is not a finding — an operator may mean it,
    /// and the product's own dialog offers "Never". Old alone is not either: a rule with an expiry has a
    /// reviewer built in, namely the expiry. And a disabled rule suppresses nothing, so it is not a blind
    /// spot however old and however unbounded. It is the conjunction — still suppressing, no bound, and past
    /// every bound the product offers — that says the justification was never revisited.</para>
    ///
    /// <para><b>This never deletes or expires a rule.</b> Silent un-muting is its own incident: the channel
    /// this was protecting floods unannounced, which is exactly the outcome a permanent rule was chosen to
    /// avoid. Permanence plus visibility, so the operator decides.</para>
    ///
    /// <para>Severity follows BLAST RADIUS, not age. A rule that constrains nothing
    /// (<see cref="MuteRule.MatchesEveryAlert"/>) suppresses every alert on the store, so the fleet reads
    /// healthy for want of anything being reported — CRITICAL. A rule scoped to a metric, a server or a
    /// pattern hides one signal — WARNING.</para>
    ///
    /// <para>A STANDING condition like Custom Alert Rules Unhealthy: fire once on entry, re-state it while
    /// any rule qualifies, and ONE resolution row when none does. Unlike those siblings it re-states on its
    /// own <see cref="StaleMuteRefire"/> rather than the shared alert cooldown — see there for why a
    /// days-scale fact needs its own, longer interval. Gated on the master alerts switch. Internal
    /// so it pins directly with a recording deliverer and a controllable clock.</para>
    /// </summary>
    internal async Task ApplyStaleMuteRulesAsync(
        IReadOnlyList<MuteRule> rules, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        var now = _utcNow();

        /* Unbounded, in force, and older than every expiry the product offers. Ordered oldest-first so the
           elided tail is the least interesting end.

           "In force" reduces to Enabled here: a rule with no expiry cannot have lapsed, so the expiry test
           that belongs in the general predicate would be dead code in this one — and it reads MuteRule's
           IsExpired, which consults DateTime.UtcNow rather than this evaluator's injected clock. Dropping it
           leaves the whole condition judged on ONE clock, which is what makes the age assertions mean what
           they say. A rule carrying ANY expiry is excluded either way, past or future: a bound is a bound,
           and a rule that has one reviews itself. */
        var stale = new List<MuteRule>();
        foreach (var rule in rules)
        {
            if (rule is null || !rule.Enabled || rule.ExpiresAtUtc.HasValue)
            {
                continue;
            }

            /* #7183: a recurring window (#7040) is bounded by its schedule, so a missing expiry is the design
               and not a forgotten rule. A digest rule (#7083) holds alerts for the daily digest and suppresses
               nothing, so it is no blind spot. Neither belongs in the stale set.

               The exception is a recurring window open 23 hours or longer on all seven days (00:00-23:59 daily,
               or 00:01-00:00 across midnight): the validator only refuses start == end, so it is accepted, and it
               mutes nearly around the clock with no expiry. The schedule is no bound then, so that rule is judged
               like a plain open-ended mute. */
            if (rule.IsDigestAction
                || (rule.IsRecurring
                    && !MuteRecurrence.CoversNearlyEveryHour(rule.RecurDays, rule.RecurStartTime, rule.RecurEndTime)))
            {
                continue;
            }

            if (now - rule.CreatedAtUtc >= StaleMuteAge)
            {
                stale.Add(rule);
            }
        }

        stale.Sort(static (a, b) => a.CreatedAtUtc.CompareTo(b.CreatedAtUtc));

        if (stale.Count == 0)
        {
            if (_activeStaleMute.TryRemove(StaleMuteKey, out var was) && was)
            {
                _lastStaleMuteAlert.TryRemove(StaleMuteKey, out _);
                await RecordResolutionAsync(new AlertResolution(
                    StoreKey(StaleMuteKey), _storeLabel, StaleMuteMetric, StaleMuteResolvedMetric,
                    "No mute rule is suppressing alerts without an expiry any more"), cancellationToken);
            }

            return;
        }

        _activeStaleMute[StaleMuteKey] = true;

        /* Standing condition: fire on entry, re-fire only per StaleMuteRefire while any rule qualifies. The
           CURRENT set is rendered each time, so a rule that ages past the bound later shows up on the next
           re-fire. Its OWN interval rather than the shared CooldownElapsed the siblings use, because the
           fact it reports changes on a scale of days — see StaleMuteRefire. */
        if (LastFiredStamp.TryGet(_lastStaleMuteAlert, StaleMuteKey, now, out var lastFired)
            && now - lastFired < StaleMuteRefire)
        {
            return;
        }

        _lastStaleMuteAlert[StaleMuteKey] = now;
        bool blanket = stale.Exists(static r => r.MatchesEveryAlert);
        var (shortMessage, detail) = RenderStaleMuteRules(stale, now, blanket);

        var delivery = await FireAsync(
            StoreKey(StaleMuteKey), _storeLabel, StaleMuteMetric,
            currentValue: stale.Count.ToString(CultureInfo.InvariantCulture),
            thresholdValue: "0",
            detail: detail,
            severity: blanket ? AlertSeverityLevel.Critical : AlertSeverityLevel.Warning,
            shortMessage: shortMessage,
            /* The count of stale rules is a genuine whole number (AlertMetricClassifier renders it as a
               count); the healthy bound is 0. */
            numericCurrentValue: stale.Count,
            numericThresholdValue: 0,
            cancellationToken,
            context: null,
            /* The ONE condition that decides its own mute rather than asking the shared seam, because the
               seam returns a single boolean over every rule and cannot say which rule answered — see
               FindExplicitMute. Always non-null, so the seam is never consulted for this metric. */
            muted: FindExplicitMute(rules, now) is not null);
        AfterSelfFire(StaleMuteMetric, _lastStaleMuteAlert, StaleMuteKey, now, StaleMuteRefire, delivery);
    }

    /// <summary>
    /// The one mute rule that deliberately silences this alert, or null — the EXPLICIT/incidental split that
    /// gives the condition an off switch without letting it switch itself off (#3348).
    ///
    /// <para><b>Why it cannot just ask the shared seam.</b> <c>_isAlertMuted</c> answers one boolean over
    /// every rule, so it cannot say WHICH rule answered. A rule that constrains nothing matches every alert
    /// on the store, this one included, and it is also the shape with the largest blast radius — so an
    /// affirmative seam answer is as easily a fleet-wide silence as a decision about this condition, and
    /// honoring it would lose the report precisely where it matters most. The surviving history row is the
    /// surface nobody reads without already suspecting the mute, which is the blind spot rather than a fix
    /// for it.</para>
    ///
    /// <para><b>What "explicit" means, and why it is the matcher's own answer rather than an assertion.</b>
    /// The metric dimension is EXACT full-string equality (<see cref="MuteRule.NamesMetric"/>, the same
    /// comparison <see cref="MuteRule.MatchesAt"/> applies) — unlike the four <c>*Pattern</c> dimensions
    /// there is no substring, glob or regex form of a metric constraint. So a rule either spells
    /// <see cref="StaleMuteMetric"/> out or does not constrain metrics at all, and no rule can match this
    /// alert incidentally while looking deliberate. A pattern that happened to cover the name would NOT
    /// count and cannot arise: there is no such shape to write.</para>
    ///
    /// <para><b>Self-suppression stays impossible by construction, not by care.</b> The only input to the
    /// decision is a rule that names this metric, and a blanket rule names nothing — so a blanket mute
    /// cannot reach this decision at all, whatever else it silences. The narrowing is also strictly
    /// one-directional: an explicitly-naming rule still has to pass the FULL matcher against this alert's
    /// real context, so a rule naming the metric but scoped to some monitored server does not suppress a
    /// fleet-level condition whose server is the store's label (<see cref="StoreServerLabel"/>, or the
    /// opted-in <c>peers.storeName</c> — #3500's mute-rule coupling: the context below carries the SAME label
    /// the fired row does, so a rule scoped to either spelling matches exactly the rows that spelling names),
    /// and one carrying a database or wait pattern does not either — this alert has no such dimension to
    /// match.</para>
    ///
    /// <para>Judged on the evaluator's injected clock via <see cref="MuteRule.MatchesAt"/>, so the rule's
    /// expiry is read on the same instant the staleness ages are, and an operator's explicit mute lapses
    /// exactly when its bound says. A muted alert is still RECORDED — the history row lands every re-fire,
    /// naming the very rule that silenced the channels, and <c>get_mute_rules</c> lists it with its reason.
    /// That is the audit trail an operator gets for this decision, and it is what makes the decision
    /// answerable rather than invisible.</para>
    /// </summary>
    private MuteRule? FindExplicitMute(IReadOnlyList<MuteRule> rules, DateTime now)
    {
        var context = new AlertMuteContext
        {
            ServerName = _storeLabel,
            MetricName = StaleMuteMetric
        };

        foreach (var rule in rules)
        {
            if (rule is null || !rule.NamesMetric(StaleMuteMetric))
            {
                continue;
            }

            if (rule.MatchesAt(context, now))
            {
                return rule;
            }
        }

        return null;
    }

    /// <summary>
    /// Renders the stale-mute alert's one-line summary and its multi-line <c>detail_text</c>. Each rule
    /// occupies its own line led by <c>"- Rule &lt;id&gt;"</c>, which cannot be read as a mute-context label
    /// by <see cref="AlertMuteContext.PopulateFromDetailText"/>; the operator-authored reason and the
    /// rendered match summary are newline-stripped and capped through
    /// <see cref="CustomAlertEvaluator.SanitizeDisplayText"/> — the SAME sanitizer #3304 uses — because
    /// either one could otherwise carry a forged label line. The list is capped at
    /// <see cref="MaxListedStaleMuteRules"/> with a "+N more" tail.
    /// </summary>
    private static (string ShortMessage, string Detail) RenderStaleMuteRules(
        List<MuteRule> stale, DateTime nowUtc, bool blanket)
    {
        var oldestDays = (nowUtc - stale[0].CreatedAtUtc).TotalDays;
        var shortMessage = string.Create(CultureInfo.InvariantCulture,
            $"{stale.Count} {(stale.Count == 1 ? "mute rule has" : "mute rules have")} been suppressing alerts with no expiry for over {StaleMuteAge.TotalDays:F0} days (oldest {oldestDays:F0} days)");

        var sb = new StringBuilder();
        sb.Append(shortMessage).Append('.');
        sb.Append(
            blanket
                ? " At least one of them constrains nothing, so it suppresses EVERY alert on this store -"
                  + " this store reads healthy because nothing is being reported, not because nothing is wrong."
                : " Each one hides a specific alert.");
        sb.Append(
            " A mute is a deliberate blind spot and nothing else in this product reports that one exists, so"
            + " the question this alert asks is whether the reason each rule was created for is still true."
            + " Nothing has been un-muted: a silent expiry would flood the delivery channel unannounced,"
            + " which is usually why the rule was made permanent in the first place. Review them with"
            + " get_mute_rules and delete or re-scope the ones whose reason has passed.");

        var listed = 0;
        foreach (var rule in stale)
        {
            if (listed >= MaxListedStaleMuteRules)
            {
                break;
            }

            var ageDays = (nowUtc - rule.CreatedAtUtc).TotalDays;
            var summary = CustomAlertEvaluator.SanitizeDisplayText(rule.Summary, MaxStaleMuteSummaryLength);
            var reason = CustomAlertEvaluator.SanitizeDisplayText(rule.Reason, MaxStaleMuteReasonLength);

            /* Leading "- Rule <id>" never matches a PopulateFromDetailText label; the two operator-authored
               values on the line are sanitized above. */
            sb.Append("\n- Rule ").Append(CustomAlertEvaluator.SanitizeDisplayText(rule.Id, 64))
              .Append(string.Create(CultureInfo.InvariantCulture, $": {ageDays:F0} days old, never expires, matches "))
              .Append(summary.Length == 0 ? "(matches all alerts)" : summary);
            if (reason.Length > 0)
            {
                sb.Append(" [reason: ").Append(reason).Append(']');
            }

            listed++;
        }

        var remaining = stale.Count - listed;
        if (remaining > 0)
        {
            sb.Append("\n+ ").Append(remaining.ToString(CultureInfo.InvariantCulture)).Append(" more (see get_mute_rules).");
        }

        return (shortMessage, sb.ToString());
    }

    /* ---------------- managed store settings needing attention (fleet-level, polled — #4215) ---------------- */

    /// <summary>
    /// What DarlingWorker knows, once per sweep tick, about this managed store's <c>darling-managed.conf</c>
    /// outcome (#4215). <paramref name="IsManagedStore"/> false means a bring-your-own store or a non-Windows host:
    /// nothing here was ever written by this service, so the alert never fires and every other field is
    /// meaningless. <paramref name="UsedLastGoodConf"/> and <paramref name="HandEdited"/> are THIS START's
    /// in-process facts (<see cref="DarlingManagedPostgres.LastStartUsedLastGoodManagedConf"/> and
    /// <see cref="ManagedConfWriteResult.HandEdited"/>) — nothing persists them, so they are re-derived from
    /// the writer every start, the same way <see cref="StoreUpgradeReport"/> already is.
    /// <paramref name="RejectedSettingNames"/> is the one fact that IS store-backed: every
    /// <see cref="HostSettingVerdict.RejectedValue"/> row <c>collect.managed_conf_verdicts</c> (V146) is
    /// currently holding, read fresh each tick since a rejected value fixed by a later start replaces that
    /// row without this process restarting. <c>null</c> means the read FAILED this tick — unknown, not
    /// empty — so the evaluator neither fires nor resolves on this condition alone and instead keeps
    /// whatever the family's rejected-settings state already was (the read's
    /// own worker-side catch used to collapse a failure to an empty list, which made one bad read able to
    /// write a false "Store Settings Resolved" when rejected settings were the only condition standing).
    /// </summary>
    internal sealed record StoreSettingsReport(
        bool IsManagedStore,
        bool UsedLastGoodConf,
        bool HandEdited,
        IReadOnlyList<string>? RejectedSettingNames,
        ManagedConfMigrationOutcome? Verification = null);

    private readonly ConcurrentDictionary<string, bool> _activeStoreSettings = new();
    private readonly ConcurrentDictionary<string, DateTime> _lastStoreSettingsAlert = new();

    /// <summary>The fixed key for the fleet-level store-settings edge (not a real server); non-numeric so the
    /// deliverer's #1236 int.TryParse override no-ops on it, like <see cref="StaleMuteKey"/>.</summary>
    private const string StoreSettingsKey = "storesettings";

    /// <summary>The alert metric name the store-settings self-alert fires under (#4215). A WEBHOOK AUTOMATION
    /// KEY like its siblings, so it is a const and must stay stable across releases. Classified as a count
    /// metric by <c>AlertMetricClassifier</c> (the value is the number of conditions in force).</summary>
    internal const string StoreSettingsMetric = "Store Settings Need Attention";

    /// <summary>The resolution title recorded when none of the four conditions holds any more. Carries a
    /// recognized resolution suffix ("Resolved") so the shared <c>AlertMetricClassifier.IsResolution</c>
    /// styles it green.</summary>
    internal const string StoreSettingsResolvedMetric = "Store Settings Resolved";

    /// <summary>How often a standing store-settings condition re-states itself — the <see cref="StaleMuteRefire"/>
    /// reasoning exactly: none of the four facts moves inside a run (only a restart changes any of them), so
    /// re-stating on the shared per-cycle cooldown would just repeat the same sentence every sweep.</summary>
    internal static readonly TimeSpan StoreSettingsRefire = TimeSpan.FromDays(1);

    /// <summary>
    /// Isolating wrapper for the fleet-level store-settings self-alert (#4215), mirroring
    /// <see cref="EvaluateStaleMuteRulesAsync"/>. The worker calls THIS; tests call the isolated
    /// <see cref="ApplyStoreSettingsAsync"/> directly.
    /// </summary>
    public async Task EvaluateStoreSettingsAsync(StoreSettingsReport report, CancellationToken cancellationToken)
    {
        try
        {
            await ApplyStoreSettingsAsync(report, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: the report is a parameter DarlingWorker already
               built (its one store read, the rejected-verdict list, is isolated at its own call site); this
               method performs no store read of its own. */
            _logger?.LogError(ex, "Store settings self-alert failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Edge-applies the "a managed store's settings need an operator's attention" condition (#4215, plus
    /// #4336's failed-verification condition): fires while any of four independent facts about THIS start holds — <paramref
    /// name="report"/>'s <c>UsedLastGoodConf</c> (the freshly rendered file failed <c>postgres -C</c>
    /// validation, or the write itself failed, and this start ran on the last file that proved it could start
    /// PostgreSQL), <c>HandEdited</c> (an operator's hand edit of <c>darling-managed.conf</c> is kept in
    /// force rather than overwritten), one or more stored verdicts being <see
    /// cref="HostSettingVerdict.RejectedValue"/> (PostgreSQL itself refused a value this host's own formula
    /// derived), or <c>Verification</c>'s <c>Status</c> being <see cref="ManagedConfVerificationStatus.Failed"/>
    /// (the after-write snapshot did not match <c>pg_file_settings</c>, and the backup or previous verified
    /// <c>darling-managed.conf</c> was restored). <see cref="HostSettingVerdict.PendingRestart"/> and
    /// <see cref="HostSettingVerdict.StaleAfterHardwareChange"/> do NOT fire this — a value waiting on a
    /// restart it will cleanly apply, or one merely different from what today's hardware would now derive, is
    /// not evidence anything is WRONG the way a fallback, a kept override or an outright rejection is.
    /// <see cref="ManagedConfVerificationStatus.Unknown"/> does not fire this alone either, by the same rule
    /// as a null <c>RejectedSettingNames</c>.
    ///
    /// <para>Never fires on a bring-your-own store or off Windows (<paramref name="report"/>'s
    /// <c>IsManagedStore</c> false): nothing here was ever written by this service, so there is no fact to
    /// report.</para>
    ///
    /// <para>A STANDING condition like its siblings: fire on entry, re-state per
    /// <see cref="StoreSettingsRefire"/> while any fact still holds — the CURRENT set is rendered every
    /// re-fire, so a rejected value fixed by a later start clears from the very next tick's report — and ONE
    /// resolution when none does. Gated on the master alerts switch. Internal so it pins directly with a
    /// recording deliverer and a controllable clock.</para>
    /// </summary>
    internal async Task ApplyStoreSettingsAsync(StoreSettingsReport report, CancellationToken cancellationToken)
    {
        if (report is null || !_settings.AlertsEnabled || !report.IsManagedStore)
        {
            return;
        }

        var now = _utcNow();
        var reasons = new List<string>();
        if (report.UsedLastGoodConf)
        {
            reasons.Add(
                "this start ran PostgreSQL on the last-good copy of darling-managed.conf because the freshly "
                + "rendered file failed postgres -C validation (or could not be written)");
        }

        if (report.HandEdited)
        {
            reasons.Add("darling-managed.conf is hand-edited, and the edit is being kept in force rather than overwritten");
        }

        /* #4336: a failed verification is a fourth, independent condition. Failed means a
           mismatch was found between the after-snapshot and pg_file_settings and the restore already ran
           (postgresql.conf when a backup path exists, otherwise the previous verified darling-managed.conf).
           This condition always states plainly when Status is Failed; Unknown is handled below with the
           other unknown-read fact. */
        if (report.Verification is { Status: ManagedConfVerificationStatus.Failed } verification)
        {
            var mismatchedList = string.Join(", ", verification.MismatchedKeys);
            var restoredFrom = verification.BackupPath is not null
                ? FormattableString.Invariant($"postgresql.conf was restored from {verification.BackupPath}")
                : "the previous verified darling-managed.conf was restored";
            var runningNote = verification.Step == ManagedConfMigrationStep.B
                ? "; the running server keeps the new values until its next restart"
                : string.Empty;
            reasons.Add(FormattableString.Invariant(
                $"verifying darling-managed.conf failed (step {verification.Step}): {mismatchedList} did not match pg_file_settings; {restoredFrom}{runningNote}"));
        }

        /* #4215, extended to the verification read (#4336): null means the rejected-settings read FAILED this tick, and Verification's
           Status being Unknown means the before/after snapshot itself could not be taken — both UNKNOWN, not
           empty. An unknown condition neither fires nor resolves on its own; it keeps the family's CURRENT
           state and lets the other conditions decide. If any of those is already true, the family is firing
           regardless of what the unknown read says, so fall through to the normal fire/re-state path below
           without ever stating a fact we didn't read. If none is true, there is nothing else to decide this
           tick: return without touching _activeStoreSettings or _lastStoreSettingsAlert, so an active alert
           stays active (no resolve, no stale re-fire) and an inactive family stays inactive (no fire). A
           successful read — including one that comes back empty — always states exactly what it found. */
        var otherConditionsActive = reasons.Count > 0;
        var anyUnknown = report.RejectedSettingNames is null
            || report.Verification?.Status == ManagedConfVerificationStatus.Unknown;

        if (report.RejectedSettingNames is null)
        {
            if (!otherConditionsActive)
            {
                return;
            }
        }
        else if (report.RejectedSettingNames.Count > 0)
        {
            var rejectedList = string.Join(", ", report.RejectedSettingNames);
            reasons.Add(string.Create(CultureInfo.InvariantCulture,
                $"PostgreSQL rejected the managed value for {report.RejectedSettingNames.Count} owned {(report.RejectedSettingNames.Count == 1 ? "setting" : "settings")}: {rejectedList}"));
        }

        if (anyUnknown && reasons.Count == 0)
        {
            return;
        }

        if (reasons.Count == 0)
        {
            if (_activeStoreSettings.TryRemove(StoreSettingsKey, out var was) && was)
            {
                _lastStoreSettingsAlert.TryRemove(StoreSettingsKey, out _);
                await RecordResolutionAsync(new AlertResolution(
                    StoreKey(StoreSettingsKey), _storeLabel, StoreSettingsMetric, StoreSettingsResolvedMetric,
                    "darling-managed.conf started clean, carries no kept-in-force hand edit, and PostgreSQL "
                    + "rejects none of its owned settings"), cancellationToken);
            }

            return;
        }

        _activeStoreSettings[StoreSettingsKey] = true;

        /* Standing condition: fire on entry, re-state only per StoreSettingsRefire while any fact still
           holds — its OWN interval rather than the shared cooldown, the StaleMuteRefire reasoning: none of
           these four facts moves faster than a restart. */
        if (LastFiredStamp.TryGet(_lastStoreSettingsAlert, StoreSettingsKey, now, out var lastFired)
            && now - lastFired < StoreSettingsRefire)
        {
            return;
        }

        _lastStoreSettingsAlert[StoreSettingsKey] = now;

        var detail = string.Join(". ", reasons) + ". Run --check-settings for the full picture.";
        var shortMessage = FormattableString.Invariant($"{reasons.Count} managed-store setting {(reasons.Count == 1 ? "condition needs" : "conditions need")} attention");

        var delivery = await FireAsync(
            StoreKey(StoreSettingsKey), _storeLabel, StoreSettingsMetric,
            currentValue: reasons.Count.ToString(CultureInfo.InvariantCulture),
            thresholdValue: "0",
            detail: detail,
            severity: AlertSeverityLevel.Warning,
            shortMessage: shortMessage,
            /* The count of conditions in force is a genuine whole number; the healthy bound is 0 — the
               "Custom Alert Rules Unhealthy" / "Stale Mute Rules" shape. */
            numericCurrentValue: reasons.Count,
            numericThresholdValue: 0,
            cancellationToken);
        AfterSelfFire(StoreSettingsMetric, _lastStoreSettingsAlert, StoreSettingsKey, now, StoreSettingsRefire, delivery);
    }

    /* ---------------- compression-job self-heal (fleet-level, polled — #1581) ---------------- */

    /// <summary>
    /// The alert metric name the store runtime upgrade fires under (#1706). A WEBHOOK AUTOMATION KEY like
    /// its siblings, so it is a const and must stay stable across releases.
    /// </summary>
    internal const string StoreUpgradeMetric = "Store Runtime Upgrade";

    /// <summary>Fleet-level key, non-numeric so it never collides with a real server_id (the DiskKey shape).</summary>
    private const string StoreUpgradeKey = "storeupgrade";

    /// <summary>
    /// What one service start's store runtime upgrade did — a platform-neutral copy of the Windows-only
    /// bootstrap's outcome, so the alert path does not have to reference a Windows-attributed type.
    /// </summary>
    internal sealed record StoreUpgradeReport(
        bool Succeeded,
        int FromMajor,
        int ToMajor,
        string? FromTimescale,
        string? ToTimescale,
        string? FailedStep,
        string? FailureMessage,
        bool WithoutRollbackCopy,
        /* #3927: what a FAILED upgrade actually put back, read only when Succeeded is false. The two data
           directory flags are exclusive: pg_upgrade's hard-link rename of the old cluster's control file was
           undone, or the directory could not be put back at all. The defaults are the clean revert, which is
           what every failure report meant before these existed. */
        bool RuntimeReverted = true,
        bool ControlFileRestored = false,
        bool DataDirectoryNotRestored = false);

    /// <summary>
    /// Reports the outcome of a store runtime upgrade, ONCE per service start (#1706). Unlike every sibling
    /// condition this is not an edge machine: an upgrade is a discrete event that already happened, so there
    /// is no state to track and nothing to recover from — it is fired at the first opportunity the alert
    /// engine exists and never re-evaluated.
    ///
    /// <para>The timing is forced and worth stating: the store is DOWN while an upgrade runs, so the START of
    /// one can only ever be a log line. Both terminal states happen with a live store — a success on the new
    /// major, a failure back on the old one — which is exactly why the outcome is carried out of the
    /// bootstrap and raised here rather than attempted from inside it.</para>
    /// </summary>
    public async Task EvaluateStoreUpgradeAsync(StoreUpgradeReport report, CancellationToken cancellationToken)
    {
        if (report is null || !_settings.AlertsEnabled)
        {
            return;
        }

        try
        {
            var timescale = string.IsNullOrEmpty(report.ToTimescale)
                ? string.Empty
                : $" TimescaleDB {report.FromTimescale ?? "(none)"} -> {report.ToTimescale}.";

            if (report.Succeeded)
            {
                /* A post-commit bookkeeping failure arrives as Succeeded WITH a message. When it is present
                   the reassuring rollback sentence is not merely incomplete, it is wrong — the retention
                   marker is the very thing that failed — so it is replaced rather than appended to, and the
                   severity escalates to Critical. An operator receiving "upgraded, all tidy" while the log
                   says otherwise is the failure this whole review round was about. */
                var degraded = !string.IsNullOrWhiteSpace(report.FailureMessage);

                var rollback = degraded
                    /* The retention counter is DESIGNED to tolerate a missing marker — the sweep reads an
                       absent counter as 1, so the copy simply ages out one service start later than usual.
                       Saying it never ages out would send an operator to delete a multi-gigabyte directory by
                       hand for no reason. What IS true, and is the actual signal: the countdown cannot
                       advance while whatever blocked the write is still blocking it, because the sweep's own
                       counter write fails the same way. */
                    ? $" BUT post-upgrade bookkeeping did NOT complete: {report.FailureMessage}. The store itself is fine and running on PostgreSQL {report.ToMajor}. This is about cleanup, not data. The retained copy's countdown simply starts on the next service start, so it ages out one start later than usual; it only stays put if whatever blocked the write is still blocking it. Check free disk space on the store volume, clear the underlying problem, and remove the directory by hand only if it is still there after a couple of starts."
                    : report.WithoutRollbackCopy
                        ? " The upgrade ran in hard-link mode, so there is NO rollback copy of the pre-upgrade store. The only way back is a restore from backup."
                        : " The pre-upgrade data directory is kept as a rollback copy for the next couple of service starts, then deleted automatically.";

                await FireAsync(
                    StoreKey(StoreUpgradeKey), _storeLabel, StoreUpgradeMetric,
                    degraded ? $"PostgreSQL {report.ToMajor} (cleanup incomplete)" : $"PostgreSQL {report.ToMajor}",
                    $"PostgreSQL {report.FromMajor}",
                    detail: $"The monitor's own store was upgraded in place from PostgreSQL {report.FromMajor} to {report.ToMajor}.{timescale} " +
                        "Collection was paused for the duration and has resumed. The upgraded store was verified before this alert: server version, " +
                        "TimescaleDB extension version, and a real read of a collector table." + rollback,
                    /* Warning for a clean upgrade — the store was still OFFLINE for minutes and there is a
                       corresponding hole in every collector's history, which is worth attention even though
                       nothing went wrong. CRITICAL when bookkeeping failed, because that one needs somebody
                       to actually go and look. */
                    severity: degraded ? AlertSeverityLevel.Critical : AlertSeverityLevel.Warning,
                    shortMessage: degraded
                        ? $"store upgraded to PostgreSQL {report.ToMajor}, but post-upgrade cleanup did NOT complete"
                        : $"store upgraded to PostgreSQL {report.ToMajor}",
                    /* #1881: both sides are PostgreSQL MAJOR VERSIONS ("PostgreSQL 18" against "PostgreSQL
                       17"), which the history store used to record as this alert's current value and
                       threshold — a column of measurements in which some of the measurements were 18. A
                       version is an identity, not a quantity, and an in-place store upgrade measures
                       nothing; the versions stay in the text, where they read as versions. */
                    numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                    cancellationToken);
                return;
            }

            /* #3927: a failure may claim only what it actually put back. This used to say "reverted ... collecting
               normally, no data was lost, because the pre-upgrade data directory is never modified until the
               upgrade succeeds" for every failure. In hard-link mode that last clause stops being true once
               pg_upgrade begins linking and renames the old cluster's pg_control, and a revert refused under a
               server the upgrade could not stop is not a revert. Each shape states its own facts and nothing
               more. */
            string aftermath;
            string shortAftermath;
            if (report.DataDirectoryNotRestored)
            {
                /* No store starts in this shape, so this text cannot actually reach anyone: the alert engine
                   needs the store. It is written anyway, because a false claim that is only safe while it is
                   unreachable is one refactor away from being delivered. */
                aftermath =
                    "The store CANNOT start on either runtime until its pre-upgrade data directory is put back by hand. The upgrade had changed it " +
                    "(in hard-link mode pg_upgrade renames the old cluster's global\\pg_control to global\\pg_control.old, and a failed directory swap can leave the whole directory under its retained name), " +
                    "and putting it back automatically failed. The data is intact on disk and nothing needs restoring from a backup. The service log's CRITICAL entries name the exact file or directory to move" +
                    (report.RuntimeReverted ? "." : ", and the previous PostgreSQL runtime has to be put back by hand as well.");
                shortAftermath = "the store CANNOT start until its data directory is put back by hand";
            }
            else if (!report.RuntimeReverted)
            {
                /* The one not-reverted shape that can deliver this at all: the service is up, so it attached to a
                   server that was already running, because the binaries it would start itself cannot open the
                   store. The next start has no such server to lean on. */
                aftermath =
                    $"The previous PostgreSQL {report.FromMajor} runtime could NOT be put back, so the service's pg-runtime\\pgsql still holds the PostgreSQL {report.ToMajor} binaries, which cannot open this store. The store's data is intact. " +
                    "Collection is running only because a PostgreSQL server was already running on the store's data directory (most likely the old cluster this upgrade started and could not stop) and the service attached to it. The NEXT service start will fail. " +
                    "Before restarting the service, stop that server, then move pg-runtime\\pgsql aside and move the rescued runtime in pg-runtime-prev\\pgsql into its place. The service log's CRITICAL entries name the exact paths.";
                shortAftermath = "runtime NOT reverted, act before the next restart";
            }
            else
            {
                aftermath =
                    $"The store reverted to PostgreSQL {report.FromMajor} and is collecting normally, and no data was lost" +
                    (report.ControlFileRestored
                        ? ". One thing had to be undone first: the upgrade ran in hard-link mode, and pg_upgrade had already renamed the old cluster's global\\pg_control to global\\pg_control.old, which it does so the old cluster cannot be started while the two share files. That rename was undone before the revert, and the new cluster was never started outside pg_upgrade, so the old cluster is intact. "
                        : ", because the upgrade had not modified the pre-upgrade data directory. ") +
                    "The service will NOT retry this same package automatically, so the store stays on its current major until someone acts. " +
                    "Investigate before the next release: a store that cannot move forward accumulates the version drift this machinery exists to end.";
                shortAftermath = "reverted, still running";
            }

            await FireAsync(
                StoreKey(StoreUpgradeKey), _storeLabel, StoreUpgradeMetric,
                $"PostgreSQL {report.FromMajor} (upgrade failed)", $"PostgreSQL {report.ToMajor}",
                detail: $"The monitor's own store FAILED to upgrade from PostgreSQL {report.FromMajor} to {report.ToMajor}, at step '{report.FailedStep}': {report.FailureMessage} " +
                    aftermath,
                severity: AlertSeverityLevel.Critical,
                shortMessage: $"store upgrade to PostgreSQL {report.ToMajor} FAILED at {report.FailedStep}: {shortAftermath}",
                /* Versions again, on the failure path — see the success branch above. */
                numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: the report is a parameter; no store read happens here. */
            _logger?.LogError(ex, "Store runtime upgrade self-alert failed: {Message}", ex.Message);
        }
    }

    /* ---------------- the gap before this start (#5450) ---------------- */

    /// <summary>
    /// The alert metric name for "the service was not collecting before this start" (#5450). A WEBHOOK
    /// AUTOMATION KEY like its siblings, so it is a const and must stay stable across releases.
    /// </summary>
    internal const string CollectionGapAtStartMetric = "Collection Gap At Start";

    /// <summary>Fleet-level key, non-numeric so it never collides with a real server_id (the DiskKey shape).</summary>
    private const string CollectionGapKey = "collectiongapatstart";

    /// <summary>
    /// The shortest gap that is reported. An ordinary install or upgrade restart takes about one to two
    /// minutes, so 15 never fires on one; a gap this long means the service or its host was down on
    /// purpose or by accident, which is what the alert exists to say. A const, not a setting.
    /// </summary>
    internal static readonly TimeSpan CollectionGapAtStartThreshold = TimeSpan.FromMinutes(15);

    /// <summary>
    /// The newest collection time that was in the store BEFORE this start's first collector wrote, over the
    /// currently ENABLED servers only (#5450). A store whose servers are all disabled or removed reads NULL and
    /// so fires nothing. The fleet sentinel (server_id 0: the daily purge's run record and the oversized-plan
    /// sweep) is excluded naturally, because it is not a configured server. Bounded: one backward probe of
    /// <c>idx_collection_log_time (server_id, collection_time)</c> per server, each stopping at its first row,
    /// so it never scans or sorts the table, on a hypertable or on plain PostgreSQL.
    /// </summary>
    internal const string NewestCollectionTimeSql = $@"
SELECT max(n.collection_time)
FROM config.config_monitored_servers c
CROSS JOIN LATERAL (
    SELECT l.collection_time
    FROM collect.collection_log l
    WHERE l.server_id = c.server_id
    AND   l.{CollectionCycleRow.NotCycleRowSql}
    ORDER BY l.collection_time DESC
    LIMIT 1) n
WHERE c.is_enabled";

    /// <summary>
    /// <paramref name="LastCollectionUtc"/> is read from a <c>timestamp</c> column that is written as UTC, so
    /// Npgsql hands it back with Kind Unspecified; <paramref name="StartUtc"/> is the service process start,
    /// in UTC. The gap is measured from the last collection to the PROCESS start, so a long migration or a
    /// store runtime upgrade after the start is not counted as downtime. Null at the call site (not a report)
    /// when no enabled server had rows.
    /// </summary>
    internal sealed record CollectionGapReport(DateTime LastCollectionUtc, DateTime StartUtc);

    /// <summary>
    /// Raises "Collection Gap At Start" ONCE per service start when the newest pre-start collection is at
    /// least <see cref="CollectionGapAtStartThreshold"/> before the start (#5450). The self-monitor alerts
    /// run inside the service and cannot see its own downtime, but the next start can. An event, not an
    /// edge machine: fired at the first opportunity the alert engine exists and never re-evaluated.
    /// </summary>
    public async Task EvaluateCollectionGapAtStartAsync(CollectionGapReport? report, CancellationToken cancellationToken)
    {
        if (report is null || !_settings.AlertsEnabled)
        {
            return;
        }

        /* A negative gap (a clock step, or a row newer than the start) is under the threshold too. */
        var gap = report.StartUtc - report.LastCollectionUtc;
        if (gap < CollectionGapAtStartThreshold)
        {
            return;
        }

        try
        {
            var minutes = (int)Math.Floor(gap.TotalMinutes);
            var last = report.LastCollectionUtc.ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture);
            var start = report.StartUtc.ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture);
            await FireAsync(
                StoreKey(CollectionGapKey), _storeLabel, CollectionGapAtStartMetric,
                $"{minutes} minutes", $"{(int)CollectionGapAtStartThreshold.TotalMinutes} minutes",
                detail: $"Darling was not collecting from {last} to {start} UTC ({minutes} minutes). " +
                    "Nothing was collected for any server in that window. " +
                    "If this was not a planned stop, check why the service or its host was down.",
                severity: AlertSeverityLevel.Warning,
                shortMessage: $"not collecting for {minutes} minutes before this start",
                numericCurrentValue: minutes, numericThresholdValue: (int)CollectionGapAtStartThreshold.TotalMinutes,
                cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* The report is a parameter; no store read happens here. */
            _logger?.LogError(ex, "Collection gap at start self-alert failed: {Message}", ex.Message);
        }
    }

    /* ---------------- the store's TimescaleDB extension (#3908) ---------------- */

    /// <summary>
    /// Fleet-level key for the store's TimescaleDB extension, beside <see cref="StoreUpgradeKey"/>: the same
    /// metric, a different condition, so a start that upgrades the PostgreSQL major and then cannot move the
    /// extension raises both.
    /// </summary>
    private const string StoreTimescaleKey = "storetimescale";

    /// <summary>
    /// What one service start found about the store's TimescaleDB extension (#3908): the update to the runtime's
    /// version failed (<paramref name="Failed"/>), or the extension is behind that version after start and nothing
    /// moved it. <paramref name="FromVersion"/> is what the store is on, null when it could not be read. A
    /// platform-neutral copy of the Windows-only bootstrap's outcome, like <see cref="StoreUpgradeReport"/>.
    /// </summary>
    internal sealed record StoreTimescaleReport(bool Failed, string? FromVersion, string? ToVersion, string? FailureMessage);

    /// <summary>
    /// Reports a store whose TimescaleDB extension is not the runtime's version (#3908), ONCE per service start,
    /// with the discipline of <see cref="EvaluateStoreUpgradeAsync"/>: a start's outcome is an event, fired when
    /// the alert engine first exists and never re-evaluated. Under the same metric as the major upgrade, because
    /// it is the same family and the same operator action. CRITICAL either way: the store runs and collects, but
    /// on an older extension than the release was built and tested with, and a runtime moves TimescaleDB for a
    /// reason, typically a published advisory against the old version.
    /// </summary>
    public async Task EvaluateStoreTimescaleAsync(StoreTimescaleReport report, CancellationToken cancellationToken)
    {
        if (report is null || !_settings.AlertsEnabled)
        {
            return;
        }

        try
        {
            var from = report.FromVersion is null ? "its current TimescaleDB" : $"TimescaleDB {report.FromVersion}";
            var to = report.ToVersion is null ? "the runtime's TimescaleDB" : $"TimescaleDB {report.ToVersion}";
            var reason = string.IsNullOrWhiteSpace(report.FailureMessage)
                ? string.Empty
                : $" Reason: {report.FailureMessage.Trim().TrimEnd('.')}.";

            var state = report.Failed
                ? $"The store is running and collecting on {from}, whose library this runtime still carries, so nothing is down. The update is retried on the next service start."
                : $"The store is running and collecting on {from}. Nothing moved it this start. It moves the next time this service starts the store itself, before anything can connect; a server started by something else, or one this service adopted, keeps this version until then.";

            await FireAsync(
                StoreKey(StoreTimescaleKey), _storeLabel, StoreUpgradeMetric,
                from, to,
                detail: $"The monitor's own store {(report.Failed ? "could not move" : "has not moved")} from {from} to {to}, the version its runtime ships.{reason} {state} " +
                    "Until it moves, the store runs an older extension than the one this release was built and tested with.",
                severity: AlertSeverityLevel.Critical,
                shortMessage: report.Failed
                    ? $"store {to} update FAILED, still running on {from}"
                    : $"store is on {from}, runtime ships {to}",
                /* Versions are identities, not quantities (#1881): they stay in the text. */
                numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: the report is a parameter; no store read happens here. */
            _logger?.LogError(ex, "Store TimescaleDB self-alert failed: {Message}", ex.Message);
        }
    }

    /* ---------------- collection falling behind (#4732) ---------------- */

    /// <summary>The fixed fleet-level key for the "Collection Falling Behind" edge (not a real server); non-numeric so
    /// the deliverer's #1236 int.TryParse no-ops on it, like <see cref="StaleMuteKey"/>.</summary>
    private const string FleetGateKey = "fleetgate";

    private readonly ConcurrentDictionary<string, bool> _activeFleetGate = new();
    private readonly ConcurrentDictionary<string, DateTime> _lastFleetGateAlert = new();
    private readonly ConcurrentDictionary<string, DateTime> _fleetGateQuietSince = new();

    /// <summary>The metric the fleet-gate self-alert fires under (#4732). A WEBHOOK AUTOMATION KEY like its siblings, a
    /// const, stable across releases. Its numeric columns carry a real measurement: the share of due slots that were
    /// skipped, against the fire threshold.</summary>
    internal const string FleetGateMetric = "Collection Falling Behind";

    /// <summary>The resolution title recorded when the fleet has kept up for a full hour. Carries a recognized resolution
    /// suffix ("Cleared") so <c>AlertMetricClassifier.IsResolution</c> styles it green.</summary>
    internal const string FleetGateClearedMetric = "Collection Falling Behind Cleared";

    /// <summary>Fires when at least this percentage of the slots that came due in the last hour were skipped, and at
    /// least <see cref="FleetGateBehindMinSkipped"/> of them. A constant, not a setting (#4732).</summary>
    internal const int FleetGateBehindPercent = 5;

    /// <summary>The floor under <see cref="FleetGateBehindPercent"/>: a handful of skips on a small fleet is a
    /// hiccup, not a pattern, however large a share of a small hour it makes up.</summary>
    internal const long FleetGateBehindMinSkipped = 20;

    /// <summary>The share the fleet has to stay under to count as caught up: under this percentage of due slots
    /// skipped, for <see cref="FleetGateQuietHold"/>. Well under the fire threshold so a fleet hovering near it
    /// does not flap.</summary>
    internal const int FleetGateQuietPercent = 1;

    /// <summary>How long the last-hour share has to stay under <see cref="FleetGateQuietPercent"/> before the alert
    /// resolves.</summary>
    internal static readonly TimeSpan FleetGateQuietHold = TimeSpan.FromHours(1);

    /// <summary>#5597: the minutes right after the SERVICE starts (once per process: a stall, a clock step, a pause ending and the
    /// memory launch guard's release do not start them again) whose counts the alert leaves out. Every collector comes due at
    /// once then, the gate is a few slots wide, and the first bodies run long (connects, on-load snapshots, catch-up reads), so
    /// slots are skipped on a store that is not behind. Chosen from a large store's service log: the 6 short-window hits were all
    /// inside the first minutes after a start, "skipping relaunch" peaked in the first two 5-minute windows, and the only full
    /// hour over 5% (5.9%) began 4 minutes after a start, where the other 87 full hours were under 1%. A skipped slot is counted
    /// in the minute the run that stepped over it lands, so the alert leaves out the counts recorded before start + 15 minutes
    /// and judges the counts recorded at or after it: a slot due at minute 14 that a run steps over at minute 16 is judged, which
    /// is the safe side (a late run is never hidden by the exemption).</summary>
    internal const int FleetGateStartupMinutes = 15;

    /// <summary>#5597: the fewest minutes after <see cref="FleetGateStartupMinutes"/> the alert needs before it judges at all.
    /// Shorter than that is a handful of ticks, where one slow body decides the share. A store that is behind from its start
    /// fires about <c>FleetGateStartupMinutes + FleetGateMinJudgedMinutes</c> (30) minutes after it, up to about 31: the alert is
    /// evaluated once a minute (up to 1 more), and the start is the sweep loop's first tick, which comes after the host's
    /// "Application started".</summary>
    internal const int FleetGateMinJudgedMinutes = 15;

    /// <summary>
    /// #5597: how many whole minutes (at most the 60 the gate keeps) the alert judges, given how long the service has run
    /// (<see cref="SkipCreditFloor.Uptime"/>, a monotonic clock): the uptime less <see cref="FleetGateStartupMinutes"/>, rounded
    /// down. 0 before the loop has ticked. The text of the alert and the hourly log line name this. The counts it describes are
    /// the ones <see cref="FleetGateStats.SnapshotJudged"/> keeps, which were chosen when they were recorded. One method for the
    /// alert and the Warning level of the hourly log line, so they cannot disagree.
    /// </summary>
    internal static int FleetGateJudgedMinutes(TimeSpan? uptime)
    {
        if (uptime is not { } ran)
        {
            return 0;
        }

        var whole = (ran - TimeSpan.FromMinutes(FleetGateStartupMinutes)).Ticks / TimeSpan.TicksPerMinute;
        return (int)Math.Clamp(whole, 0, FleetGateStats.WindowMinutes);
    }

    /// <summary>
    /// What the fleet collection gate did over the last hour, carried out to the alert sweep (#4732): the collector
    /// slots that ran, the slots that came due and were skipped, how long collection bodies queued for a gate slot,
    /// the gate's width and the instant the hour ends. Built by <c>DarlingWorker.BuildFleetGateReport</c> from
    /// <see cref="FleetGateStats"/>.
    /// </summary>
    internal sealed record FleetGateReport(
        long Run,
        long Skipped,
        long QueueWaits,
        TimeSpan QueueWaitTotal,
        TimeSpan QueueWaitMax,
        int GateWidth,
        DateTime WindowEndUtc,
        int JudgedMinutes = FleetGateStats.WindowMinutes)
    {
        /// <summary>#5597: whether the window the counts cover is long enough to judge: it leaves out the minutes right after
        /// a service start (<see cref="FleetGateStartupMinutes"/>) and needs <see cref="FleetGateMinJudgedMinutes"/> after them. While
        /// it is not, the alert neither fires nor resolves.</summary>
        public bool IsJudged => JudgedMinutes >= FleetGateMinJudgedMinutes;

        /// <summary>Slots that came due in the hour: the ones that ran plus the ones skipped.</summary>
        public long Due => Run + Skipped;

        /// <summary>The share of due slots that were skipped, as a percentage; 0 when nothing came due.</summary>
        public double SkippedPercent => Due == 0 ? 0 : 100.0 * Skipped / Due;

        /// <summary>The fire test: at least <see cref="FleetGateBehindMinSkipped"/> skipped AND at least
        /// <see cref="FleetGateBehindPercent"/> of the due slots. Integer arithmetic, so 5.0% exactly counts and 4.99%
        /// does not.</summary>
        public bool IsBehind => IsJudged && Skipped >= FleetGateBehindMinSkipped && Skipped * 100 >= Due * FleetGateBehindPercent;

        /// <summary>The caught-up test: nothing skipped, or under <see cref="FleetGateQuietPercent"/> of the due slots.</summary>
        public bool IsQuiet => Skipped == 0 || Skipped * 100 < Due * FleetGateQuietPercent;

        public TimeSpan QueueWaitAverage => QueueWaits == 0 ? TimeSpan.Zero : TimeSpan.FromTicks(QueueWaitTotal.Ticks / QueueWaits);
    }

    /// <summary>
    /// The isolating entry point the worker's sweep calls for the "Collection Falling Behind" self-alert (#4732), the
    /// twin of <see cref="EvaluateWebTlsCertificateAsync"/>: wraps <see cref="ApplyFleetGateAsync"/> in the same
    /// failure isolation so a throwing pre-deliver mute check can never propagate out of the collection sweep.
    /// Cancellation still propagates. Returns whether the alert is standing after this evaluation, which the worker
    /// uses to pick the level of its hourly log line; always false while the master alerts switch is off.
    /// </summary>
    public async Task<bool> EvaluateFleetGateAsync(FleetGateReport report, CancellationToken cancellationToken)
    {
        try
        {
            await ApplyFleetGateAsync(report, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: the report is a parameter built from the worker's
               in-memory gate counts, and this method performs no store read. */
            _logger?.LogError(ex, "Fleet gate self-alert failed: {Message}", ex.Message);
        }

        /* With the master switch off ApplyFleetGateAsync returns before it can resolve, so an alert that fired earlier
           keeps its standing flag for as long as the switch stays off. Nothing is standing to anyone then, and the
           worker picks its hourly log line's level from this result: a flag left set kept that line at Warning
           ("falling behind") at 0 slots skipped. Switching alerts back on picks the flag up where it was left. */
        return _settings.AlertsEnabled
            && _activeFleetGate.TryGetValue(FleetGateKey, out var active) && active;
    }

    /// <summary>
    /// Edge-applies the "the collection schedule is falling behind" condition (#4732).
    ///
    /// <para><b>Why this exists.</b> Collectors run on a fixed grid, and a slot that comes due while its run is late is
    /// skipped, not replayed (<see cref="CollectorCadence.NextDue"/>). When the fleet gate cannot keep up with the
    /// schedule (too many servers for the gate width, a slow server holding its body, a store that answers slowly)
    /// that is the only symptom: gaps in the collected series and one Info line, with no count and no alert. This
    /// counts the skipped slots against the slots that ran and warns when the schedule is losing them.</para>
    ///
    /// <para><b>Judges</b> (#5597) only slots counted at or after start + <see cref="FleetGateStartupMinutes"/> minutes, where the
    /// start is the service's own (once per process, never a stall, a clock step, a pause ending or a launch-guard release), over
    /// at most the last hour; while that is shorter than <see cref="FleetGateMinJudgedMinutes"/> it neither fires nor
    /// resolves. Which counts are left out is decided when each slot is recorded, on the monotonic uptime
    /// (<see cref="FleetGateStats.SnapshotJudged"/>), so a wall-clock step in either direction cannot bring a start-up count
    /// into what it judges, and the minutes it names follow the monotonic uptime. A slot is counted in the minute the run
    /// that stepped over it lands; counting it there is the safe side (a slot due at minute 14 that a run steps over at
    /// minute 16 is judged).</para>
    ///
    /// <para><b>Fires</b> when, over the window it judges (the last hour once the start is old enough), at least <see cref="FleetGateBehindMinSkipped"/> slots were skipped
    /// AND they are at least <see cref="FleetGateBehindPercent"/> of the slots that came due. <b>Resolves</b> once the
    /// last-hour share has stayed under <see cref="FleetGateQuietPercent"/> for a full <see cref="FleetGateQuietHold"/>;
    /// a share in between neither re-fires nor resolves, so a fleet hovering near the threshold does not flap.
    /// Thresholds are constants.</para>
    ///
    /// <para>A STANDING condition like its siblings: fire on entry, re-state per the shared cooldown while the share
    /// stays over the fire threshold, one resolution when it is over. Gated on the master alerts switch. Internal so
    /// it pins directly with a recording deliverer and a controllable clock.</para>
    /// </summary>
    internal async Task ApplyFleetGateAsync(FleetGateReport report, CancellationToken cancellationToken)
    {
        if (report is null || !_settings.AlertsEnabled)
        {
            return;
        }

        /* #5597: right after a start the window is too short to judge. Not firing, and not resolving either: a standing alert
           keeps standing, and its quiet clock keeps its place, until there is a window to read. */
        if (!report.IsJudged)
        {
            return;
        }

        var now = _utcNow();
        var standing = _activeFleetGate.TryGetValue(FleetGateKey, out var was) && was;

        if (!standing)
        {
            if (!report.IsBehind)
            {
                SawStateClear(FleetGateMetric, FleetGateKey);
                return;
            }

            await SeedStandingStateAsync(_lastFleetGateAlert, FleetGateKey, FleetGateKey, StoreKey(FleetGateKey), FleetGateMetric, cancellationToken);
            _activeFleetGate[FleetGateKey] = true;
            _fleetGateQuietSince.TryRemove(FleetGateKey, out _);
        }
        else if (report.IsQuiet)
        {
            /* Caught up, but the hour has to be a whole one: the last-hour share is a sliding statistic, so the
               first quiet reading only starts the clock. */
            var quietSince = _fleetGateQuietSince.GetOrAdd(FleetGateKey, now);
            if (now - quietSince < FleetGateQuietHold)
            {
                return;
            }

            _activeFleetGate.TryRemove(FleetGateKey, out _);
            _fleetGateQuietSince.TryRemove(FleetGateKey, out _);
            EndStateAlert(_lastFleetGateAlert, FleetGateKey, FleetGateMetric, FleetGateKey);
            EndSelfHoldEpisode(FleetGateMetric, FleetGateKey);
            await RecordResolutionAsync(new AlertResolution(
                StoreKey(FleetGateKey), _storeLabel, FleetGateMetric, FleetGateClearedMetric,
                $"Collection has kept up with its schedule: under {FleetGateQuietPercent}% of the slots that came due were skipped for the last hour"),
                cancellationToken);
            return;
        }
        else
        {
            _fleetGateQuietSince.TryRemove(FleetGateKey, out _);

            /* Between the two thresholds: still standing, not worth re-stating. */
            if (!report.IsBehind)
            {
                return;
            }
        }

        /* #5493: a state alert (see ApplyCaptureDownAsync): one alert on entry, a repeat only per
           connection_refire_minutes. */
        /* #7086 part 4: the condition pages once it has stood 30 minutes. The episode's first breach writes one held row (no page,
           no stamp, no retry state); the evaluations after it, up to the 30th minute, write nothing. An episode already paged
           (a stamp in memory, or seeded above from a delivered fire in history after a restart) is not held again. */
        var pagedAlready = LastFiredStamp.TryGet(_lastFleetGateAlert, FleetGateKey, now, out _);
        var hold = JudgeSelfHold(FleetGateMetric, FleetGateKey, now, pagedAlready, byEvaluations: false, out var firstOfEpisode);
        /* One send serves both roads: a held fire (the episode's first breach) records the digest row and stamps nothing;
           a page decides on the repeat policy as before and hands its answer to NoteStateSend. */
        var decision = ConnectionAlertDecision.Lost;
        var refire = 0;
        if (hold is not null)
        {
            if (!firstOfEpisode)
            {
                return;
            }
        }
        else
        {
            decision = DecideStateAlert(_lastFleetGateAlert, FleetGateKey, FleetGateMetric, FleetGateKey, now, out refire);
            if (decision is not (ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown))
            {
                return;
            }

            _lastFleetGateAlert[FleetGateKey] = now;
        }

        var (shortMessage, detail, currentValue) = RenderFleetGate(report);
        var delivery = await FireAsync(
            StoreKey(FleetGateKey), _storeLabel, FleetGateMetric,
            currentValue: currentValue,
            thresholdValue: string.Create(CultureInfo.InvariantCulture, $"{FleetGateBehindPercent}% and at least {FleetGateBehindMinSkipped} slots"),
            detail: (hold is null ? StateRepeatNote(decision, refire) : string.Empty) + detail,
            severity: AlertSeverityLevel.Warning,
            shortMessage: shortMessage,
            /* A real measurement: the share of due slots skipped, against the share that fires. */
            numericCurrentValue: Math.Round(report.SkippedPercent, 1), numericThresholdValue: FleetGateBehindPercent,
            cancellationToken,
            hold: hold);
        if (hold is null)
        {
            NoteStateSend(FleetGateMetric, FleetGateKey, delivery);
        }
    }

    /// <summary>Renders the (shortMessage, detail, currentValue) for the "Collection Falling Behind" alert: the counts,
    /// the gate's width and the hour they cover. Pure; pinned by tests.</summary>
    internal static (string ShortMessage, string Detail, string CurrentValue) RenderFleetGate(FleetGateReport report)
    {
        var inv = CultureInfo.InvariantCulture;
        var percent = report.SkippedPercent.ToString("0.#", inv);
        /* #5597: a window shorter than the hour names itself: its minutes and its slots, and that the minutes right after the
           start were left out. */
        var shortHour = report.JudgedMinutes < FleetGateStats.WindowMinutes;
        var shortMessage = shortHour
            ? string.Create(inv, $"collection skipped {report.Skipped:N0} of {report.Due:N0} due slots in the last {report.JudgedMinutes} minutes ({percent}%)")
            : string.Create(inv, $"collection skipped {report.Skipped:N0} of {report.Due:N0} due slots in the last hour ({percent}%)");
        var windowText = shortHour
            ? string.Create(inv, $"In the {report.JudgedMinutes} minutes to {report.WindowEndUtc:yyyy-MM-dd HH:mm} UTC (what was counted in the first {FleetGateStartupMinutes} minutes after the service started is left out, since every collector comes due at once then)")
            : string.Create(inv, $"In the hour to {report.WindowEndUtc:yyyy-MM-dd HH:mm} UTC");
        var detail =
            windowText + string.Create(inv, $" the fleet collection gate (width {report.GateWidth}) ran {report.Run:N0} collector slots and skipped {report.Skipped:N0} ({percent}% of the {report.Due:N0} that came due). ")
            + "A slot that comes due while its server's previous collection body is still running, or while every gate slot is taken, "
            + "is skipped rather than replayed, so those samples were never collected. "
            + string.Create(inv, $"{report.QueueWaits:N0} collection bodies waited for a gate slot, {report.QueueWaitAverage.TotalMilliseconds:N0} ms on average and {report.QueueWaitMax.TotalMilliseconds:N0} ms at the longest. ")
            + string.Create(inv, $"The gate width is the max_concurrent_sweeps setting, and its ceiling of {DarlingWorker.SweepGateCeiling} is tied to the store's connection pool. ")
            + string.Create(inv, $"The alert clears after an hour in which under {FleetGateQuietPercent}% of the due slots were skipped.");
        return (shortMessage, detail, string.Create(inv, $"{percent}% skipped"));
    }

    /* ---------------- web dashboard and MCP TLS certificate expiry (#3514, #5288) ---------------- */

    /// <summary>
    /// What a listener's host knows about its served TLS certificate (the web host's, #3514, or the MCP host's,
    /// #5288), carried out to the worker's alert sweep — a platform-neutral copy of the loaded certificate's
    /// facts so the alert path never touches an X.509 type. The one record serves both listeners; it keeps its
    /// original name because every web caller and test already speaks it.
    /// <paramref name="Configured"/> is false when there is no LAN TLS certificate to watch (loopback-only, no
    /// <c>tls</c> block, or an unusable one); the other fields are meaningful only when it is true.
    /// <paramref name="RefusedNotYetValid"/> is the host's own load-time verdict (#3517): it judged
    /// <paramref name="NotBeforeUtc"/> still ahead of the clock, refused the certificate, and bound loopback-only
    /// — a decision it does not revisit until its next start, which is why it travels as a flag and is never
    /// re-derived here from the date.
    /// <paramref name="LoadRefusal"/> is the host's other load-time verdict (#5288): the configured certificate
    /// could not be loaded at all, so the listener is loopback-only, and the text is why. Null when the
    /// certificate loaded. A report that carries it has no certificate facts: its date and identity fields are
    /// blank and are never read.
    /// </summary>
    internal sealed record WebTlsCertReport(
        bool Configured,
        DateTimeOffset NotBeforeUtc,
        DateTimeOffset NotAfterUtc,
        string Subject,
        string Thumbprint,
        bool RefusedNotYetValid,
        string? LoadRefusal = null);

    /// <summary>
    /// The isolating entry point the worker's sweep calls for the web-dashboard TLS certificate expiry
    /// self-alert (#3514) — the fleet-level twin of <see cref="EvaluateStaleMuteRulesAsync"/>. Wraps
    /// <see cref="ApplyWebTlsCertificateAsync"/> in the same failure isolation the sibling store-alerts use, so
    /// a throwing pre-deliver mute check can never propagate out of the collection sweep. Cancellation still
    /// propagates.
    /// </summary>
    public Task EvaluateWebTlsCertificateAsync(WebTlsCertReport report, CancellationToken cancellationToken) =>
        EvaluateListenerTlsCertificateAsync(TlsListener.Web, report, cancellationToken);

    /// <summary>
    /// The isolating entry point the worker's sweep calls for the MCP endpoint's TLS certificate expiry
    /// self-alert (#5288): the web entry point's twin, with the same failure isolation, over the MCP listener's
    /// own key and metric pair. Cancellation still propagates.
    /// </summary>
    public Task EvaluateMcpTlsCertificateAsync(WebTlsCertReport report, CancellationToken cancellationToken) =>
        EvaluateListenerTlsCertificateAsync(TlsListener.Mcp, report, cancellationToken);

    /// <summary>The one failure-isolating wrapper behind both listeners' entry points (#5288), so the catch
    /// exists once and the two listeners cannot drift in what they swallow.</summary>
    private async Task EvaluateListenerTlsCertificateAsync(
        TlsListener listener, WebTlsCertReport report, CancellationToken cancellationToken)
    {
        try
        {
            await ApplyListenerTlsCertificateAsync(listener, report, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: the report is a parameter from the listener
               host's in-memory TLS certificate state publish (WebTlsCertificateState for the web host,
               McpTlsCertificateState for the MCP host), and this method performs no store read. Two literal
               messages in ONE catch rather than a templated one: the failed-read census reads this catch's
               text, and the web line's formatted message stays byte-identical to what it has always logged.
               The exception rides with each call, so the file log appends " | Type: Message" to that line, and
               the console log also shows the stack. */
            if (listener == TlsListener.Mcp)
            {
                _logger?.LogError(ex, "MCP TLS certificate self-alert failed: {Message}", ex.Message);
            }
            else
            {
                _logger?.LogError(ex, "Web TLS certificate self-alert failed: {Message}", ex.Message);
            }
        }
    }

    /// <summary>The web dashboard's TLS certificate expiry edge (#3514): <see cref="ApplyListenerTlsCertificateAsync"/>
    /// for <see cref="TlsListener.Web"/>. Kept under its original name because every web pin calls it.</summary>
    internal Task ApplyWebTlsCertificateAsync(WebTlsCertReport report, CancellationToken cancellationToken) =>
        ApplyListenerTlsCertificateAsync(TlsListener.Web, report, cancellationToken);

    /// <summary>The MCP endpoint's TLS certificate expiry edge (#5288): <see cref="ApplyListenerTlsCertificateAsync"/>
    /// for <see cref="TlsListener.Mcp"/>. Internal so it pins directly with a recording deliverer and a
    /// controllable clock, like the web twin.</summary>
    internal Task ApplyMcpTlsCertificateAsync(WebTlsCertReport report, CancellationToken cancellationToken) =>
        ApplyListenerTlsCertificateAsync(TlsListener.Mcp, report, cancellationToken);

    /// <summary>
    /// Edge-applies the "a listener's served TLS certificate is expiring" condition: the web dashboard's
    /// (#3514, key <c>webtlscert</c>) or the MCP endpoint's (#5288, key <c>mcptlscert</c>).
    ///
    /// <para><b>One body, two listeners (#5288).</b> The edge rules, the window, the daily re-state and the
    /// severities are identical for both listeners, so there is one implementation and a
    /// <see cref="TlsListenerDescriptor"/> (the local <c>tls</c>) that supplies the only things that differ: the
    /// fleet key, the metric pair and the two nouns in the rendered text. The prose below is written for the web
    /// dashboard, which is where the behaviour was first designed; read "the dashboard" as "the listener" for the
    /// MCP endpoint. A certificate that both listeners serve fires twice and resolves twice, because the two
    /// alerts have their own keys, their own active flags and their own re-state stamps.</para>
    ///
    /// <para><b>Why this exists.</b> When the dashboard is LAN-exposed with a certificate, its expiry was
    /// surfaced only two ways — a startup-log warning inside <see cref="WebTlsCertWarnWindow"/> and the
    /// <c>--status</c> line — both of which require someone to look, on a HEADLESS service that can run for
    /// months without a restart. The certificate is loaded ONCE at start, so as the clock crosses the window
    /// nothing re-fires and the symptom is the dashboard silently dropping to loopback-only the day it lapses.
    /// This re-reads the served certificate's fixed expiry against the evaluator's clock every sweep, so it
    /// warns 30 days out and escalates to Critical once lapsed WITHOUT a restart — the Retention Held /
    /// stale-mute shape: a correct, deliberate posture whose failure reads as silence.</para>
    ///
    /// <para><b>Severity follows what has already happened.</b> Inside the window but not yet lapsed is a
    /// WARNING — the dashboard still serves and there is time to renew. Lapsed is CRITICAL: an expired
    /// certificate fails every TLS handshake, so the LAN dashboard is already unreachable and binds
    /// loopback-only on the next restart.</para>
    ///
    /// <para><b>The not-yet-valid arm (#3517).</b> A certificate whose <c>NotBefore</c> was still ahead when
    /// the host loaded it — a skewed clock, or a certificate minted for a future rotation — is refused by the
    /// host and the dashboard is loopback-only from the start. Its <c>NotAfter</c> is far out, so on the
    /// expiry test alone it read as the healthiest certificate in the fleet and the degrade raised nothing
    /// but a startup log line. This arm fires the SAME family at CRITICAL — the dashboard is exactly as
    /// unreachable as it is when expired — under the same key and metric, so an operator's mute rule and the
    /// deliverer's dedup treat it as the one condition it is: "the configured certificate is not being
    /// served". It fires on the host's carried verdict, NOT on <c>NotBefore</c> against the clock, because
    /// the host does not re-decide when the date passes: it stays loopback-only until it is restarted, and a
    /// date-derived arm would have resolved the alert about a dashboard that was still down.</para>
    ///
    /// <para><b>The load-refusal arm (#5288).</b> A certificate that could not be loaded at all (a changed
    /// password, a key that does not match) leaves the listener loopback-only with nothing to read a date from.
    /// The host says so (<see cref="WebTlsCertReport.LoadRefusal"/>) rather than clearing its state, because a
    /// cleared state is the healthy "no certificate to watch" reading and would resolve a standing expiry alert
    /// under "Renewed" while the endpoint is down. This arm fires the same family at CRITICAL, under the same key
    /// and metric, and on its own re-state stamp so it is raised at once even when an in-window warning was sent
    /// minutes ago. It ignores the date fields entirely, so a blank date can never read as expired.</para>
    ///
    /// <para>A STANDING condition like its siblings: fire on entry, re-state per <see cref="WebTlsCertRefire"/>
    /// while it holds, and ONE resolution when the served certificate is healthy again (renewed past the
    /// window) or TLS is no longer configured — the not-yet-valid arm shares that resolution: the host
    /// re-publishes a usable verdict on its next successful start (a fresh evaluator, so no resolution row is
    /// written, the #3514 in-place-renewal finding), or clears the snapshot when the dashboard is stopped
    /// (the <c>Configured=false</c> arm, which does resolve). Gated on the master alerts switch. Internal so it
    /// pins directly with a recording deliverer and a controllable clock.</para>
    /// </summary>
    internal async Task ApplyListenerTlsCertificateAsync(
        TlsListener listener, WebTlsCertReport report, CancellationToken cancellationToken)
    {
        if (report is null || !_settings.AlertsEnabled)
        {
            return;
        }

        var tls = DescribeTlsListener(listener);
        var now = _utcNow();

        /* The host's verdict, not the clock's: see the method summary. Meaningful only when configured. */
        var refusedNotYetValid = report.Configured && report.RefusedNotYetValid;

        /* The host's other verdict (#5288): the certificate could not be loaded, so there is no date to read. */
        var loadRefusal = report.Configured ? report.LoadRefusal : null;
        var loadRefused = loadRefusal is not null;

        /* Healthy is either "no certificate to watch" or "being served, with more than the warning window
           still to run". The subtraction is DateTime-on-DateTime so it is a pure TimeSpan and never trips the
           DateTimeOffset(...) Kind guard on a test-injected clock. A load refusal is neither. */
        var healthy =
            !report.Configured
            || (!loadRefused && !refusedNotYetValid && report.NotAfterUtc.UtcDateTime - now > WebTlsCertWarnWindow);

        if (healthy)
        {
            if (_activeListenerTlsCert.TryRemove(tls.Key, out var was) && was)
            {
                _lastListenerTlsCertAlert.TryRemove(tls.Key, out _);
                _lastListenerTlsCertAlert.TryRemove(tls.Key + LoadRefusalStampSuffix, out _);
                /* The configured-and-healthy line names BOTH facts the family alerts on — served, and outside
                   the window — because the active alert it clears may have been either arm (#3517): a
                   dashboard toggled off and on within one supervisor tick re-publishes a now-usable
                   certificate before the sweep ever sees the null, so this is the line a cured
                   not-yet-valid refusal resolves with too. */
                await RecordResolutionAsync(new AlertResolution(
                    StoreKey(tls.Key), _storeLabel, tls.ExpiryMetric, tls.RenewedMetric,
                    report.Configured
                        ? $"The {tls.Surface}'s TLS certificate is being served and is outside the expiry window"
                        : $"The {tls.Surface} is no longer serving a TLS certificate to watch"), cancellationToken);
            }

            return;
        }

        _activeListenerTlsCert[tls.Key] = true;

        /* A load refusal keeps its own stamp beside the family's: a standing in-window warning (or a refusal the
           host made earlier) must not hold back the first Critical about a certificate that has just failed to
           load, and the refusal then re-states on its own daily interval like every other arm. */
        var stampKey = loadRefused ? tls.Key + LoadRefusalStampSuffix : tls.Key;

        /* Standing condition: fire on entry, re-state only per WebTlsCertRefire while it holds — its OWN
           interval rather than the shared cooldown, for the StaleMuteRefire reason (a fixed date measured
           against the clock, identical every sweep). */
        if (LastFiredStamp.TryGet(_lastListenerTlsCertAlert, stampKey, now, out var lastFired)
            && now - lastFired < WebTlsCertRefire)
        {
            return;
        }

        _lastListenerTlsCertAlert[stampKey] = now;

        /* No dates exist for a load refusal, and a blank NotAfter would read as expired: never derive it there. */
        var expired = !loadRefused && report.NotAfterUtc.UtcDateTime <= now;
        var (shortMessage, detail, currentValue) =
            RenderListenerTlsCert(tls, report, now, expired, refusedNotYetValid, loadRefusal);

        var delivery = await FireAsync(
            StoreKey(tls.Key), _storeLabel, tls.ExpiryMetric,
            currentValue: currentValue,
            /* The refusal arms have no window to name — the bar they failed is "loads" and "valid now". */
            thresholdValue: loadRefused
                ? "loads at service start"
                : refusedNotYetValid && !expired
                    ? "valid at service start"
                    : $"{Hosting.DarlingWebTls.ExpiryWarningDays} days",
            detail: detail,
            /* Critical for EVERY refusal: expired, not-yet-valid and cannot-load leave the LAN listener equally
               unreachable. */
            severity: expired || refusedNotYetValid || loadRefused ? AlertSeverityLevel.Critical : AlertSeverityLevel.Warning,
            shortMessage: shortMessage,
            /* State-only: an expiry is a date, not a quantity — see WebTlsCertExpiryMetric. */
            numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
            cancellationToken);
        AfterSelfFire(tls.ExpiryMetric, _lastListenerTlsCertAlert, stampKey, now, WebTlsCertRefire, delivery);
    }

    /// <summary>Renders the (shortMessage, detail, currentValue) for a listener's TLS certificate alert. The
    /// subject and thumbprint match the listener host's own startup log line, so an operator can tie the alert to
    /// the certificate it named. The two nouns come from the descriptor (<c>tls</c>): the web text is the same
    /// characters it always was, and the MCP text names the "MCP server" and the "LAN MCP endpoint". Pure but for
    /// the caller's clock; pinned by tests.
    ///
    /// <para>Expired outranks not-yet-valid when both hold (a refused-at-start certificate the process then
    /// outlived): fixing the clock cannot bring an expired certificate back, so that is the fact to lead
    /// with; the not-yet-valid text below is for the case a clock fix or the right certificate plus a restart
    /// actually cures. A load refusal outranks both: it has no dates, so it is rendered from its reason
    /// alone.</para></summary>
    private static (string ShortMessage, string Detail, string CurrentValue) RenderListenerTlsCert(
        TlsListenerDescriptor tls, WebTlsCertReport report, DateTime now, bool expired, bool refusedNotYetValid,
        string? loadRefusal)
    {
        if (loadRefusal is not null)
        {
            /* The reason is the loader's own message: one line, capped, because it lands in the detail text the
               mute pre-fill parses line by line. */
            var reason = CustomAlertEvaluator.SanitizeDisplayText(loadRefusal, MaxTlsLoadRefusalLength);
            var because = reason.Length == 0 ? string.Empty : $" ({reason})";
            var refusedValue = "not loaded; not being served";
            var refusedShort =
                $"{tls.Surface} TLS certificate COULD NOT BE LOADED: {tls.Endpoint} is loopback-only";
            var refusedDetail =
                $"The {tls.Surface}'s configured TLS certificate could not be loaded when the service started{because}, "
                + $"so the host refused to expose the {tls.Endpoint}: it is bound LOOPBACK-ONLY. Unreachable from the "
                + "network, and it will not fall back to plain HTTP. Check the certificate file or files, the password, "
                + "and that the private key matches the certificate, then restart the service so the host loads it again.";
            return (refusedShort, refusedDetail, refusedValue);
        }

        var notAfter = report.NotAfterUtc.UtcDateTime;
        var certRef = $"Certificate: subject {report.Subject}, thumbprint {report.Thumbprint}.";

        if (refusedNotYetValid && !expired)
        {
            var notBefore = report.NotBeforeUtc.UtcDateTime;
            var currentValue = $"not valid until {notBefore:u}; not being served";
            var shortMessage =
                $"{tls.Surface} TLS certificate NOT YET VALID (valid from {notBefore:u}): {tls.Endpoint} is loopback-only";

            /* Two tenses, because the operator reads this on the alert channel at some later hour: while the
               window is still ahead, the clock is the likely culprit and the date is what to check it
               against; once the window has opened, the only thing still wrong is that this process decided
               before it did — and it will not re-decide without a restart, which is the one fact that would
               otherwise surprise them. */
            var clockLine = now < notBefore
                ? $"The window opens {notBefore:u}: if that is in the past by any wall clock you trust, this host's clock "
                  + "is behind; if it is genuinely ahead, the certificate installed is one issued for a future rotation."
                : $"The window opened {notBefore:u}, after the service started. The host judged the certificate once, at load, "
                  + "and stays loopback-only on that verdict until it is restarted.";
            var detail =
                $"The {tls.Surface}'s configured TLS certificate was not yet valid when the service started (not valid "
                + $"until {notBefore:u}), so the host refused to serve it and the {tls.Endpoint} is bound LOOPBACK-ONLY. "
                + $"Unreachable from the network, and it will not fall back to plain HTTP. The token is still required on the loopback listener. {clockLine} Correct the system "
                + "clock or install the currently-valid certificate, then restart the service so the host loads it "
                + $"again. {certRef}";
            return (shortMessage, detail, currentValue);
        }

        if (expired)
        {
            var agoDays = Math.Max(0, (int)Math.Floor((now - notAfter).TotalDays));
            var currentValue = $"expired {notAfter:u}";
            var shortMessage =
                $"{tls.Surface} TLS certificate EXPIRED {notAfter:u} ({agoDays} day{(agoDays == 1 ? string.Empty : "s")} ago)";
            var detail =
                $"The {tls.Surface}'s TLS certificate expired on {notAfter:u}. An expired certificate fails every TLS "
                + $"handshake, so the {tls.Endpoint} is unreachable now and binds loopback-only on the next service restart, with the token still required. "
                + $"Install a renewed certificate and restart the service. {certRef}";
            return (shortMessage, detail, currentValue);
        }

        var days = Math.Max(0, (int)Math.Ceiling((notAfter - now).TotalDays));
        var plural = days == 1 ? string.Empty : "s";
        var current = $"expires {notAfter:u} (in {days} day{plural})";
        var shortMsg = $"{tls.Surface} TLS certificate expires in {days} day{plural} ({notAfter:u})";
        var det =
            $"The {tls.Surface}'s TLS certificate expires on {notAfter:u}, in {days} day{plural}. When it lapses the {tls.Endpoint} "
            + "stops serving (it fails closed to loopback-only with the token still required, never plain HTTP), so renew it and restart the "
            + $"service before then. {certRef}";
        return (shortMsg, det, current);
    }

    /// <summary>
    /// The isolating entry point the worker's hourly store background-job health sweep calls — the
    /// fleet-level twin of <see cref="EvaluateDiskPressureAsync"/>. Wraps
    /// <see cref="ApplyPolicyJobsStuckAsync"/> in the SAME failure isolation the sibling store-alerts use, so
    /// a throwing seam — the pre-deliver mute check, or the caller-supplied re-arm delegate — can never
    /// propagate out of the (otherwise un-guarded) collection sweep loop and stop collection for the whole
    /// fleet. Cancellation still propagates.
    ///
    /// <para>#3816 changed the parameter from the stuck LIST to the whole <see cref="StorePolicyJobHealth"/>
    /// reading, because two of the four things this pass now does are about the jobs that are FINE: the
    /// unconditional census line, and the failure arm over every job's counters.</para>
    /// </summary>
    public async Task EvaluatePolicyJobsAsync(
        StorePolicyJobHealth reading,
        Func<long, Task<bool>> rearmAsync,
        CancellationToken cancellationToken)
    {
        try
        {
            await ApplyPolicyJobsStuckAsync(reading, rearmAsync, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: the reading is a parameter; the read that
               produces it is counted in DarlingWorker.EvaluateCompressionJobHealthAsync. */
            _logger?.LogError(ex, "Store policy-job health self-alert failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// The isolating entry point for the #2136 Store Job Over Cadence check — rides the worker's hourly
    /// compression-job health sweep (same connection, same Timescale gate). Same failure isolation as
    /// <see cref="EvaluatePolicyJobsAsync"/>; cancellation still propagates.
    /// </summary>
    public async Task EvaluateStoreJobCadenceAsync(
        IReadOnlyList<StoreJobCadenceReading> jobs, CancellationToken cancellationToken)
    {
        try
        {
            await ApplyStoreJobCadenceAsync(jobs, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: the readings are a parameter; the read that produces
               them is counted in DarlingWorker.EvaluateCompressionJobHealthAsync. */
            _logger?.LogError(ex, "Store-job cadence self-alert failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Applies the fleet-level Store Job Over Cadence condition (#2136) from the latest job readings: a
    /// background job whose last SUCCESSFUL run consumed at least the warning share of its own schedule
    /// interval is living too close to its ceiling — these runtimes scale SERIALLY with raw volume (the
    /// finalize hash-aggregate runs in one process), so an onboarding wave moves them first, and a job
    /// that outgrows its cadence compounds refresh lag silently. Tiers: WARNING at the store-backed knob
    /// (V57, default 25), CRITICAL fixed at 100 — past 100 the job is still running when its next run is
    /// due, which is no longer "close to" the ceiling but through it. A STANDING condition (the AG Sync
    /// Fell Behind idiom): fire once on breach, re-fire only after the alert cooldown while it persists,
    /// one "Store Job Cadence Recovered" resolution row when a later run comes back under the warning
    /// threshold. A job with no schedule interval or no completed run yet has no cadence to breach and is
    /// skipped without touching its standing state (no signal, the agent-status discipline). Gated on the
    /// master alerts switch. Internal so it pins directly with a recording deliverer + controllable clock.
    ///
    /// <para><b>The remedy names one exception, and does not hedge for everyone else (#3060).</b> "Extend
    /// the job's schedule_interval" is right for a compression or retention policy and actively wrong for a
    /// continuous-aggregate refresh, whose interval is also its <c>end_offset</c> — an operator following it
    /// there alters what the store materializes in order to quiet an alert. The branch is
    /// <see cref="TimescaleSupport.ScheduleIntervalDoublesAsEndOffset"/>, keyed on the policy proc, so the
    /// one family that cannot take the advice is told the lever that does work while the other three keep
    /// the concrete sentence. Softening it for all four instead would have made every alert vaguer to fix
    /// one of them.</para>
    ///
    /// <para><b>The query_stats io hourly has an <c>end_offset</c> of its own (#11477).</b> Its policy (and its
    /// sample-count child's) is answered false by <see cref="TimescaleSupport.ScheduleIntervalDoublesAsEndOffset"/>,
    /// and its advice names that policy's own end offset (<see cref="TimescaleSupport.OwnRefreshEndOffsetOfLabel"/>)
    /// rather than the schedule interval: widening the interval delays each run and leaves the end offset where it
    /// is, so the lever is the same as the other refresh policies' (reduce raw volume or scale the host), for a
    /// different reason.</para>
    /// </summary>
    internal async Task ApplyStoreJobCadenceAsync(
        IReadOnlyList<StoreJobCadenceReading> jobs, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        var now = _utcNow();
        int warnPercent = _storeJobCadenceWarnPercent();

        foreach (var job in jobs)
        {
            if (job.ScheduleIntervalMs <= 0 || job.LastRunDurationMs is not long durationMs)
            {
                continue;
            }

            var key = job.JobId.ToString(CultureInfo.InvariantCulture);
            double percent = 100.0 * durationMs / job.ScheduleIntervalMs;
            var label = string.IsNullOrEmpty(job.JobName) ? $"job {key}" : $"{job.JobName} [{key}]";

            if (percent >= warnPercent)
            {
                _activeJobOverCadence[key] = true;
                await SeedStandingStateAsync(
                    _lastJobOverCadenceAlert, key, key, StoreKey(JobCadenceKeyPrefix + key), JobCadenceMetric, cancellationToken, ranked: true);
                /* #5493: a state alert (see ApplyCaptureDownAsync). */
                var decision = DecideStateAlert(_lastJobOverCadenceAlert, key, JobCadenceMetric, key, now, out var refire,
                    severityRank: percent >= 100.0 ? 2 : 1);
                if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
                {
                    _lastJobOverCadenceAlert[key] = now;
                    bool critical = percent >= 100.0;
                    var delivery = await FireAsync(
                        StoreKey(JobCadenceKeyPrefix + key), _storeLabel, JobCadenceMetric,
                        $"{percent:F0}% of schedule interval", $"{warnPercent}%",
                        detail: StateRepeatNote(decision, refire) + $"Store background {label} last ran for {durationMs / 1000.0:F0}s against a " +
                            $"{job.ScheduleIntervalMs / 1000.0:F0}s schedule interval ({percent:F0}%). " +
                            (critical
                                ? "The job now takes at least as long as its own cadence, so runs back up behind each " +
                                  "other and everything it maintains (continuous-aggregate freshness, compression, " +
                                  "retention) falls further behind every cycle. "
                                : "These runtimes scale with raw data volume, so this is the early warning that the " +
                                  "store is outgrowing its job schedule. An onboarding wave moves this number first. ") +
                            "Compare the job's duration series in collect.store_metrics (object_kind = " +
                            "'background_job') to see the trend, and " +
                            (TimescaleSupport.OwnRefreshEndOffsetOfLabel(job.JobName) is { } ownEndOffset
                                ? "either reduce raw volume or scale the store host. Do NOT widen this job's " +
                                  "schedule_interval: this continuous-aggregate refresh policy has its own " +
                                  $"end_offset ({ownEndOffset}), so widening the interval does not move it, it " +
                                  "only delays when each hour lands. Narrow the refresh window or re-phase the " +
                                  "grid instead."
                            : TimescaleSupport.ScheduleIntervalDoublesAsEndOffset(job.JobName)
                                ? "either reduce raw volume or scale the store host. Do NOT widen this job's " +
                                  "schedule_interval: on a continuous-aggregate refresh policy it is also the " +
                                  "aggregate's end_offset, so widening it changes what the refresh " +
                                  "materializes. A wider still-filling tail is left unmaterialized, and on " +
                                  "the hourly tier the Query Store backfill horizon derived from it shortens " +
                                  "too. Narrow the refresh window or re-phase the grid instead."
                                : "either reduce raw volume, extend the job's schedule_interval deliberately, " +
                                  "or scale the store host."),
                        severity: critical ? AlertSeverityLevel.Critical : AlertSeverityLevel.Warning,
                        shortMessage: $"{label} ran {percent:F0}% of its schedule interval",
                        numericCurrentValue: Math.Round(percent, 1),
                        numericThresholdValue: critical ? 100 : warnPercent,
                        cancellationToken);
                    NoteStateSend(JobCadenceMetric, key, delivery);
                }
            }
            else if (SawStateClear(JobCadenceMetric, key) && _activeJobOverCadence.TryRemove(key, out var was) && was)
            {
                EndStateAlert(_lastJobOverCadenceAlert, key, JobCadenceMetric, key);
                await RecordResolutionAsync(new AlertResolution(
                    StoreKey(JobCadenceKeyPrefix + key), _storeLabel, JobCadenceMetric,
                    "Store Job Cadence Recovered",
                    /* The message names the store through the label too (#3500): an opted-in store's
                       resolution prose must not call it by the constant its own rows no longer carry. */
                    $"{_storeLabel}: {label} is back under {warnPercent}% of its schedule interval"), cancellationToken);
            }
        }
    }

    /// <summary>
    /// The isolating entry point for the #2813 Retention Held check — rides the worker's hourly
    /// compression-job health sweep (same connection, same Timescale gate) like its #2136 sibling. Same
    /// failure isolation as <see cref="EvaluateStoreJobCadenceAsync"/>; cancellation still propagates.
    /// </summary>
    public async Task EvaluateRetentionHoldsAsync(
        IReadOnlyList<RetentionHoldReading> policies, CancellationToken cancellationToken)
    {
        try
        {
            await ApplyRetentionHoldsAsync(policies, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: the policies are a parameter; the read that produces
               them is counted in DarlingWorker.EvaluateCompressionJobHealthAsync. */
            _logger?.LogError(ex, "Retention-held self-alert failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Applies the fleet-level Retention Held condition (#2813): a retention policy the #1680/#1877 coverage
    /// gate has PAUSED, whose tier has as a result grown past its own configured horizon by
    /// the store's configured warning ratio or more.
    ///
    /// <para><b>Both halves are required, and that is the whole design.</b> Paused alone is normal —
    /// <see cref="TimescaleSupport.EnsureRetentionPoliciesAsync"/> deliberately creates every policy paused
    /// (there is no window in which TimescaleDB would not run a new policy's first check immediately), so
    /// alerting on the flag would fire on every fresh store at every start. Over-horizon alone is normal
    /// too: retention drops whole CHUNKS, so a 4-day policy with 1-day chunks legitimately holds ~5 days.
    /// It is the CONJUNCTION that is unambiguous — the gate is holding this policy AND the tier has already
    /// grown well past what it was meant to keep.</para>
    ///
    /// <para><b>Why a ratio and not a hold duration.</b> Nothing records when a policy was paused, so the
    /// duration is not knowable without persisting state. The ratio measures the same thing from the
    /// consequence end and is strictly more useful: it is the number an operator checks by hand, it is what
    /// makes the cost legible, and it self-scales with the horizon so one threshold serves a 4-day raw tier
    /// and a 35-day baseline tier alike.</para>
    ///
    /// <para>Tiers: WARNING at the store's <c>retention_hold_warn_ratio</c>, CRITICAL at its
    /// <c>retention_hold_critical_ratio</c> (#3297, V119), read live through
    /// <see cref="_retentionHoldWarnRatio"/> / <see cref="_retentionHoldCriticalRatio"/> and defaulting to
    /// <see cref="RetentionHoldWarnRatio"/> / <see cref="RetentionHoldCriticalRatio"/> — the production
    /// incident that motivated this sat at 4.5x (18 days held under a 4-day policy for 16 days) and would
    /// have read CRITICAL on the shipped pair. Both are read ONCE per pass, so one pass cannot judge some
    /// policies on the old pair and the rest on a reloaded one. A critical tier set BELOW the warning tier
    /// is not corrected: every fire is then Critical and the Warning tier is empty, which is what setting it
    /// there asks for. A STANDING condition
    /// like Store Job Over Cadence: fire once on breach, re-fire only on the alert cooldown while it
    /// persists, one "Retention Hold Cleared" resolution when the policy arms or the tier comes back under
    /// the warning ratio. A policy with no chunks, no measurable horizon, or an unreadable span has no
    /// ratio and is skipped without touching its standing state — no signal, the agent-status discipline.
    /// Gated on the master alerts switch. Internal so it pins directly with a recording deliverer and a
    /// controllable clock.</para>
    ///
    /// <para><b>This check never acts.</b> It cannot arm a policy, and deliberately so: arming a held
    /// policy drops history its short consumer has not materialized (#7114: the gate checks only the named
    /// consumers, so another tier may hold a copy, but the named one does not), which is exactly what the gate
    /// exists to prevent. The release is a backfill, which is an operator decision; this makes the need for
    /// one visible instead of silent.</para>
    /// </summary>
    internal async Task ApplyRetentionHoldsAsync(
        IReadOnlyList<RetentionHoldReading> policies, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        var now = _utcNow();

        /* #3297: read BOTH tiers ONCE per pass, not per policy. A store reload can hot-swap the settings row
           mid-pass, and re-reading per policy would let one pass judge some policies on the old pair and the
           rest on the new one — a mixed reading no configuration ever held. */
        var warnRatio = _retentionHoldWarnRatio();
        var criticalRatio = _retentionHoldCriticalRatio();

        foreach (var policy in policies)
        {
            var key = policy.JobId.ToString(CultureInfo.InvariantCulture);

            /* No ratio = no signal. An armed policy is the healthy case; a policy with no chunks, no
               horizon, or an unreadable span is unmeasured, not innocent — either way it must not touch
               the standing state, or an unreadable probe would silently "resolve" a real hold. */
            if (policy.OverHorizonRatio is not double ratio)
            {
                if (policy.Armed)
                {
                    await ClearRetentionHoldAsync(key, policy, warnRatio, cancellationToken);
                }

                continue;
            }

            var label = string.IsNullOrEmpty(policy.HypertableName)
                ? $"retention job {key}"
                : $"{policy.HypertableName} retention [{key}]";

            if (!policy.Armed && ratio >= warnRatio)
            {
                _activeRetentionHold[key] = true;
                await SeedStandingStateAsync(
                    _lastRetentionHoldAlert, key, key, StoreKey(RetentionHoldKeyPrefix + key), RetentionHoldMetric, cancellationToken, ranked: true);
                /* #5493: a state alert (see ApplyCaptureDownAsync). */
                var decision = DecideStateAlert(_lastRetentionHoldAlert, key, RetentionHoldMetric, key, now, out var refire,
                    severityRank: ratio >= criticalRatio ? 2 : 1);
                if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
                {
                    _lastRetentionHoldAlert[key] = now;
                    bool critical = ratio >= criticalRatio;
                    double spanDays = (policy.SpanSeconds ?? 0) / 86400.0;
                    var delivery = await FireAsync(
                        StoreKey(RetentionHoldKeyPrefix + key), _storeLabel, RetentionHoldMetric,
                        $"{ratio:F1}x its {policy.DropAfter} horizon", $"{warnRatio:F1}x",
                        detail: StateRepeatNote(decision, refire) + $"Store {label} is HELD PAUSED by the rollup-coverage gate, and the tier now " +
                            $"holds {spanDays:F1} days across {policy.ChunkCount} {(policy.ChunkCount == 1 ? "chunk" : "chunks")} against a configured " +
                            $"{policy.DropAfter} horizon ({ratio:F1}x). " +
                            (critical
                                ? "The tier is now several times its intended depth and still growing, so this " +
                                  "is the dominant and still-compounding contributor to store size. "
                                : "The gate is working as designed - it will not let retention drop history a " +
                                  "rollup has never materialized - but the hold has lasted long enough to cost " +
                                  "real disk. ") +
                            "The policy arms ITSELF once its consumer covers everything raw holds: the coverage " +
                            "gate is re-judged at startup and on the running service's hourly maintenance tick " +
                            "(EnsureRetentionPoliciesAsync), so the remedy is one step: " +
                            RetentionHoldRemedy(OperatingSystem.IsWindows()) + ". The hold then clears by itself within about an " +
                            "hour of the backfill completing. Restart the service only if you want it armed " +
                            "immediately; this alert resolves on the tick after the one that arms it. Do NOT arm " +
                            "the policy by hand: arming drops history that the short consumer named in the service log's " +
                            "'HELD PAUSED' line has " +
                            "not materialized, which is precisely what the gate prevents - and the hourly pass re-holds a " +
                            "hand-armed policy whose coverage is still short. Check the service log for the " +
                            "'HELD PAUSED' line at startup naming every short consumer and the remedy for each " +
                            "(the service fills a small floor gap itself on the hourly pass; a larger one needs the verb), and for the hourly " +
                            "'Retention re-evaluation:' line, whose 'armed this pass' count is the confirmation.",
                        severity: critical ? AlertSeverityLevel.Critical : AlertSeverityLevel.Warning,
                        shortMessage: $"{label} held at {ratio:F1}x its {policy.DropAfter} horizon",
                        numericCurrentValue: Math.Round(ratio, 2),
                        numericThresholdValue: critical ? criticalRatio : warnRatio,
                        cancellationToken);
                    NoteStateSend(RetentionHoldMetric, key, delivery);
                }
            }
            else
            {
                await ClearRetentionHoldAsync(key, policy, warnRatio, cancellationToken);
            }
        }
    }

    /// <summary>Drops one retention hold's standing state and records the resolution, but only if it was
    /// actually standing — so a store where nothing is held writes no resolution rows at all.
    ///
    /// <para><paramref name="warnRatio"/> is handed in rather than read here, and that is the point: the
    /// resolution names the threshold the tier came back under, so reading the seam a second time could
    /// report a ratio that never judged this policy if a store reload landed mid-pass — and a bare constant
    /// would name the shipped default on a store that had tuned it.</para></summary>
    private async Task ClearRetentionHoldAsync(
        string key, RetentionHoldReading policy, double warnRatio, CancellationToken cancellationToken)
    {
        if (!SawStateClear(RetentionHoldMetric, key) || !_activeRetentionHold.TryRemove(key, out var was) || !was)
        {
            return;
        }

        EndStateAlert(_lastRetentionHoldAlert, key, RetentionHoldMetric, key);

        var label = string.IsNullOrEmpty(policy.HypertableName)
            ? $"retention job {key}"
            : $"{policy.HypertableName} retention [{key}]";
        var why = policy.Armed
            ? "is armed again - its consumer now covers everything the tier holds"
            : $"is back under {warnRatio:F1}x its {policy.DropAfter} horizon";

        await RecordResolutionAsync(new AlertResolution(
            StoreKey(RetentionHoldKeyPrefix + key), _storeLabel, RetentionHoldMetric,
            RetentionHoldClearedMetric,
            /* Label rather than the constant for the #3500 reason the cadence recovery gives. */
            $"{_storeLabel}: {label} {why}"), cancellationToken);
    }

    /// <summary>
    /// The isolating entry point for the #4299 Raw Purge Over Horizon check — rides the SAME hourly
    /// pass that already reads <see cref="RetentionHoldReading"/>s (<see cref="EvaluateRetentionHoldsAsync"/>'s
    /// sibling). Same failure isolation.
    /// </summary>
    public async Task EvaluateRawPurgeOverHorizonAsync(
        IReadOnlyList<RawPurgeOverHorizonReading> readings, CancellationToken cancellationToken)
    {
        try
        {
            await ApplyRawPurgeOverHorizonAsync(readings, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: the readings are a parameter; the reads that
               produce them are counted in DarlingWorker.EvaluateCompressionJobHealthAsync. */
            _logger?.LogError(ex, "Raw-purge-over-horizon self-alert failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Applies the fleet-level Raw Purge Over Horizon condition (#4299): for a raw relation whose
    /// <see cref="RetentionHoldReading.OverHorizonRatio"/> breaches the SAME warn/critical ratio pair
    /// <see cref="ApplyRetentionHoldsAsync"/> judges non-raw policies on, this fires whenever the LAST
    /// RECORDED trigger outcome (<see cref="TimescaleSupport.RecordRawLastPurgeOutcomeAsync"/>) is not
    /// <c>"ran"</c> — unconditionally on the recorded reason, WHATEVER <c>darling_armed</c> says, because
    /// <c>darling_armed=true</c> only means the coverage
    /// gate would allow a purge — it says nothing about whether the SEPARATE hourly trigger actually ran one
    /// (a hole, a stale epoch or a run failure can all block it even while armed). This is the gap the
    /// existing Retention Held alert (#2813) cannot close: that check reads only the armed flag, so a raw
    /// relation that is armed but whose trigger keeps failing reports healthy there while staying held here.
    ///
    /// <para>A raw relation with no recorded outcome yet (a store that has not run a Periodic pass since this
    /// build shipped) reads as unmeasured and is skipped without touching standing state — the same
    /// agent-status discipline <see cref="ApplyRetentionHoldsAsync"/> follows for an unreadable span.</para>
    ///
    /// <para>The alert text names the recorded outcome in plain words: "repair pending"
    /// (<c>epoch_stale</c>), "a hole in the range" (<c>hole</c>), "not covered" (<c>not_covered</c>), or
    /// "the purge failed" with the SqlState (<c>run_failed</c>). A STANDING condition, same idiom as Retention
    /// Held: fire once on breach, re-fire only on cooldown while it persists, one clearing resolution when a
    /// LATER record says <c>"ran"</c> AND the ratio is back under the warning tier — both conditions, so a
    /// relation that just ran once but is still numerically over-horizon (retention drops whole chunks; the
    /// first successful run after a long hold does not instantly return to under-horizon) does not falsely
    /// clear. Gated on the master alerts switch. Internal so it pins directly with a recording deliverer and
    /// a controllable clock.</para>
    /// </summary>
    internal async Task ApplyRawPurgeOverHorizonAsync(
        IReadOnlyList<RawPurgeOverHorizonReading> readings, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        var now = _utcNow();
        var warnRatio = _retentionHoldWarnRatio();
        var criticalRatio = _retentionHoldCriticalRatio();

        foreach (var reading in readings)
        {
            var key = reading.JobId.ToString(CultureInfo.InvariantCulture);

            if (reading.LastPurgeReadFailed)
            {
                _readFailures?.RecordReadFailure(null, RawPurgeOverHorizonReadName, 0);
                continue;
            }

            var label = string.IsNullOrEmpty(reading.HypertableName)
                ? $"raw retention job {key}"
                : $"{reading.HypertableName} raw retention [{key}]";

            var overHorizon = reading.OverHorizonRatio is double ratio && ratio >= warnRatio;
            var lastRan = string.Equals(reading.LastPurge?.Outcome, "ran", StringComparison.Ordinal);
            var recordStale = reading.LastPurge is { } rec && now - rec.At > RawPurgeRecordStaleAfter;

            if (overHorizon && (!lastRan || recordStale))
            {
                _activeRawPurgeOverHorizon[key] = true;
                await SeedStandingStateAsync(
                    _lastRawPurgeOverHorizonAlert, key, key, StoreKey(RawPurgeOverHorizonKeyPrefix + key), RawPurgeOverHorizonMetric, cancellationToken, ranked: true);
                /* #5493: a state alert (see ApplyCaptureDownAsync). */
                var decision = DecideStateAlert(_lastRawPurgeOverHorizonAlert, key, RawPurgeOverHorizonMetric, key, now, out var refire,
                    severityRank: reading.OverHorizonRatio!.Value >= criticalRatio ? 2 : 1);
                if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
                {
                    _lastRawPurgeOverHorizonAlert[key] = now;
                    var ratioValue = reading.OverHorizonRatio!.Value;
                    bool critical = ratioValue >= criticalRatio;
                    var reasonText = recordStale
                        ? $"the purge trigger has not recorded a pass since {reading.LastPurge!.At:yyyy-MM-dd HH:mm} UTC"
                        : RawPurgeOutcomeReasonText(reading.LastPurge);
                    var delivery = await FireAsync(
                        StoreKey(RawPurgeOverHorizonKeyPrefix + key), _storeLabel, RawPurgeOverHorizonMetric,
                        $"{ratioValue:F1}x its {reading.DropAfter} horizon", $"{warnRatio:F1}x",
                        detail: StateRepeatNote(decision, refire) + $"Store {label} is {ratioValue:F1}x its configured {reading.DropAfter} horizon, " +
                            $"and the last recorded purge-trigger pass did not run it: {reasonText}. " +
                            (critical
                                ? "The tier is now several times its intended depth and still growing. "
                                : "") +
                            "This is the hourly Periodic trigger's own record, separate from the " +
                            "Retention Held coverage gate: the relation may already read covered and still " +
                            "not be purging if a hole or a run failure keeps blocking the trigger. Check the " +
                            "service log's 'Raw retention purge for' lines for this relation to see the gate " +
                            "the trigger is failing.",
                        severity: critical ? AlertSeverityLevel.Critical : AlertSeverityLevel.Warning,
                        shortMessage: $"{label} over horizon: {reasonText}",
                        numericCurrentValue: Math.Round(ratioValue, 2),
                        numericThresholdValue: critical ? criticalRatio : warnRatio,
                        cancellationToken);
                    NoteStateSend(RawPurgeOverHorizonMetric, key, delivery);
                }
            }
            else if (SawStateClear(RawPurgeOverHorizonMetric, key) && _activeRawPurgeOverHorizon.TryRemove(key, out var was) && was)
            {
                EndStateAlert(_lastRawPurgeOverHorizonAlert, key, RawPurgeOverHorizonMetric, key);
                await RecordResolutionAsync(new AlertResolution(
                    StoreKey(RawPurgeOverHorizonKeyPrefix + key), _storeLabel, RawPurgeOverHorizonMetric,
                    RawPurgeOverHorizonClearedMetric,
                    $"{_storeLabel}: {label} purged successfully and is back under {warnRatio:F1}x its {reading.DropAfter} horizon"), cancellationToken);
            }
        }
    }

    /// <summary>
    /// The isolating entry point for the #5867 Compose Rollup Hours Stuck check: the worker calls it after each compose tick with the
    /// failure record it read (<see cref="QueryStoreComposeStamp.ReadFailuresAsync"/>). Same failure isolation as
    /// <see cref="EvaluateRawPurgeOverHorizonAsync"/>.
    /// </summary>
    public async Task EvaluateComposeHoursStuckAsync(
        IReadOnlyList<QueryStoreComposeStamp.HourFailure> failures, CancellationToken cancellationToken)
    {
        try
        {
            await ApplyComposeHoursStuckAsync(failures, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: the failure record is a parameter; the read that produces it is
               isolated in DarlingWorker.BuildQueryStoreComposeStampAsync. */
            _logger?.LogError(ex, "Compose-rollup-hours-stuck self-alert failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Applies the fleet-level Compose Rollup Hours Stuck condition (#5867): one WARNING while any hour of the Query Store compose
    /// rollup is in backoff (<see cref="QueryStoreComposeStamp.HourFailure.InBackoff"/>: its build has failed
    /// <see cref="QueryStoreComposeStamp.ComposeFailuresBeforeBackoff"/> times in a row, or timed out under the extended timeout, and is now
    /// tried once a day). The alert names how many hours, the oldest, its count and its last reason; <c>get_store_metrics</c> lists
    /// them all. Hours that failed but are still retried every tick do not fire it. A STANDING condition, the Raw Purge Over Horizon
    /// idiom: fire once, re-fire on the cooldown while it persists, one clearing resolution once no hour is in backoff. Gated on the
    /// master alerts switch. Internal so it pins directly with a recording deliverer and a controllable clock.
    /// </summary>
    internal async Task ApplyComposeHoursStuckAsync(
        IReadOnlyList<QueryStoreComposeStamp.HourFailure> failures, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        var now = _utcNow();
        var key = ComposeHoursStuckKey;
        var stuck = failures.Where(f => f.InBackoff).OrderBy(f => f.Hour).ToList();
        if (stuck.Count > 0)
        {
            _activeComposeStuck[key] = true;
            await SeedStandingStateAsync(_lastComposeStuckAlert, key, key, StoreKey(ComposeHoursStuckKeyPrefix + key), ComposeHoursStuckMetric, cancellationToken);
            var decision = DecideStateAlert(_lastComposeStuckAlert, key, ComposeHoursStuckMetric, key, now, out var refire);
            if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
            {
                _lastComposeStuckAlert[key] = now;
                var oldest = stuck[0];
                var reason = string.IsNullOrEmpty(oldest.LastSqlState) ? oldest.LastReason : $"{oldest.LastSqlState}: {oldest.LastReason}";
                var delivery = await FireAsync(
                    StoreKey(ComposeHoursStuckKeyPrefix + key), _storeLabel, ComposeHoursStuckMetric,
                    $"{stuck.Count} {(stuck.Count == 1 ? "hour" : "hours")}", "0 hours",
                    detail: StateRepeatNote(decision, refire) +
                        $"{stuck.Count} {(stuck.Count == 1 ? "hour" : "hours")} of the Query Store compose rollup failed to build {QueryStoreComposeStamp.ComposeFailuresBeforeBackoff} times in a row " +
                        $"(or timed out under the longer timeout) and {(stuck.Count == 1 ? "is" : "are")} now retried once a day. " +
                        $"The oldest is {oldest.Hour:yyyy-MM-dd HH}:00 UTC: {oldest.Failures} {(oldest.Failures == 1 ? "failure" : "failures")}, last reason {reason}, next attempt {oldest.NextAttemptAt:yyyy-MM-dd HH:mm} UTC. " +
                        "get_store_metrics lists every such hour under query_store_compose; the service log's 'Query Store compose rollup: building hour' " +
                        "lines carry each failure.",
                    severity: AlertSeverityLevel.Warning,
                    shortMessage: $"{stuck.Count} Query Store compose {(stuck.Count == 1 ? "hour" : "hours")} retried once a day - {reason}",
                    numericCurrentValue: stuck.Count,
                    numericThresholdValue: 0,
                    cancellationToken);
                NoteStateSend(ComposeHoursStuckMetric, key, delivery);
            }
        }
        else if (SawStateClear(ComposeHoursStuckMetric, key) && _activeComposeStuck.TryRemove(key, out var was) && was)
        {
            EndStateAlert(_lastComposeStuckAlert, key, ComposeHoursStuckMetric, key);
            await RecordResolutionAsync(new AlertResolution(
                StoreKey(ComposeHoursStuckKeyPrefix + key), _storeLabel, ComposeHoursStuckMetric,
                ComposeHoursStuckClearedMetric,
                $"{_storeLabel}: no Query Store compose hour is in daily backoff any more"), cancellationToken);
        }
    }

    /// <summary>Plain-words rendering of a <see cref="RawLastPurgeRecord"/>'s outcome: the alert names the
    /// reason, one of repair pending, a hole, not covered, or a failed run (with SqlState).
    /// <c>null</c> (never recorded yet) reads as "not covered" — the trigger has not recorded a run for this
    /// relation at all, which is the same unmeasured-as-not-covered posture the coverage gate itself takes.</summary>
    private static string RawPurgeOutcomeReasonText(RawLastPurgeRecord? lastPurge) => lastPurge?.Outcome switch
    {
        "epoch_stale" => "repair pending (the materialization-hole repair epoch is stale or missing)",
        "hole" => "a hole was found in the range about to be dropped",
        "not_covered" => "not covered (the coverage sweep measured Short or Unknown for it)",
        "no_chunks" => "no chunks to evaluate",
        "run_failed" => $"the purge failed (SqlState {lastPurge!.SqlState ?? "(none)"})",
        "gate_unknown" => "a successor rollup could not be resolved, so coverage could not be confirmed",
        "gate_error" => "the trigger's own gate check failed; the service log's 'Raw retention purge for' warning names the error",
        _ => "not covered (no purge-trigger pass has recorded an outcome for it yet)",
    };

    /// <summary>
    /// #4391: how old a last-purge record can be before the Raw Purge Over Horizon alert stops trusting a
    /// recorded <c>"ran"</c> outcome to mean the trigger is still running. Twice the hourly store-maintenance
    /// tick the trigger rides on (<see cref="DarlingWorker.TriggerRawPurgeCoreAsync"/>), so one missed tick
    /// does not false-fire but two in a row does: an old <c>"ran"</c> record must not keep the alert quiet
    /// forever once the trigger itself has stopped running.
    /// </summary>
    internal static readonly TimeSpan RawPurgeRecordStaleAfter = TimeSpan.FromHours(2);

    /// <summary>
    /// The isolating entry point for the #4750 Notification Channel Failing check. The counts are the webhook
    /// service's own in-memory tallies, so this performs no store read and the worker runs it on every sweep
    /// tick; failure isolation is the same as the fleet-level siblings (a throw is logged, never propagated)
    /// and cancellation still propagates.
    /// </summary>
    public async Task EvaluateNotificationChannelsAsync(CancellationToken cancellationToken)
    {
        try
        {
            await ApplyNotificationChannelsAsync(cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: the counts are read from memory, not the store. */
            _logger?.LogError(ex, "Notification-channel self-alert failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Applies the fleet-level Notification Channel Failing condition (#4750): a webhook channel that has
    /// failed <see cref="WebhookAlertService.FailingChannelThreshold"/> times in a row. A channel can fail for
    /// weeks while another channel delivers every alert, and until this the only trace was an Error log line
    /// for each of its first three failures and every fiftieth after.
    ///
    /// <para>Each destination (a channel's settings-row destination, and each route's own) is judged on its own by
    /// the shared <see cref="WebhookChannelFailurePolicy"/>: ONE alert when its count first reaches the threshold,
    /// nothing while it stays there or climbs, and ONE <see cref="NotificationChannelRecoveredMetric"/> resolution
    /// row when it is back at 0 or when the destination is gone. An edge, not a standing condition, so there is no
    /// cooldown re-fire: the alert is delivered through the OTHER channels, and the channel that broke cannot carry
    /// its own notice.</para>
    ///
    /// <para><b>Turning the destination off closes the alert.</b> Turning a failing destination off is the expected
    /// response to it, so a destination that is no longer configured resolves as turned off, in words that say so:
    /// the channel did not deliver again. The settings row's destination is gone when the channel is disabled or its
    /// URL or key removed. A route's is gone when the route is deleted, disabled, cannot match, no longer names the
    /// channel, or has the channel off on it (<see cref="NotificationRouter.RouteConfiguresWebhookChannel"/>). A
    /// destination with nothing to send to is never raised. The two resolutions share the metric names.</para>
    ///
    /// <para><b>The text carries no error.</b> It names the channel and the count and points at the service
    /// log for the reason. A webhook error can carry the endpoint's URL, and a Slack or Teams webhook URL is
    /// the credential, so the alert row, the history and every channel it is delivered to must not hold it. The
    /// seam hands over counts only, so the text cannot include an error even by mistake.</para>
    ///
    /// <para>Gated on the master alerts switch. Internal so it pins directly with a recording deliverer.</para>
    /// </summary>
    internal async Task ApplyNotificationChannelsAsync(CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        /* One entry per destination: the channel's settings-row destination, and each route's own. The memory and the
           alert key are the entry's Key, so two routes pointing one channel at two destinations are two alerts, and the
           text names the route (Label), never the URL. */
        foreach (var channel in _webhookChannelFailures())
        {
            var name = channel.Channel;
            var key = channel.Key;
            var label = channel.Label;
            var count = channel.ConsecutiveFailures;
            var wasFailing = _activeNotificationChannelFailing.TryGetValue(key, out var active) && active;

            /* #8245: the Email entry is the SMTP relay, read from the same ledger. Its text names email and the email core's
               log lines, and never the relay or an address; the webhook entries keep their wording. */
            var isEmail = name == NotificationRouter.EmailChannel;
            var channelPhrase = isEmail ? "Email channel" : $"{label} webhook channel";

            switch (WebhookChannelFailurePolicy.Decide(wasFailing, count, channel.Configured))
            {
                case WebhookChannelNotice.Failing:
                    _activeNotificationChannelFailing[key] = true;
                    await FireAsync(
                        StoreKey(NotificationChannelKeyPrefix + key), _storeLabel, NotificationChannelFailingMetric,
                        $"{count} failures in a row", $"{WebhookAlertService.FailingChannelThreshold} failures in a row",
                        detail: $"The {channelPhrase} has failed {count} times in a row, so " +
                            (isEmail ? "alert emails are not arriving" : $"alerts sent to {label} are not arriving there") +
                            ". The other channels are not affected. The service log's " +
                            (isEmail ? "'ALERT EMAIL FAILED'" : $"'{name.ToUpperInvariant()} WEBHOOK FAILED'") +
                            " lines name the error for each failure. This " +
                            "is stated once; a 'Notification Channel Recovered' entry follows when the channel " +
                            "delivers again.",
                        severity: AlertSeverityLevel.Warning,
                        shortMessage: isEmail ? $"Alert email failed {count} times in a row" : $"{label} webhook failed {count} times in a row",
                        numericCurrentValue: count,
                        numericThresholdValue: WebhookAlertService.FailingChannelThreshold,
                        cancellationToken);
                    break;

                case WebhookChannelNotice.Recovered:
                    _activeNotificationChannelFailing.TryRemove(key, out _);
                    await RecordResolutionAsync(new AlertResolution(
                        StoreKey(NotificationChannelKeyPrefix + key), _storeLabel, NotificationChannelFailingMetric,
                        NotificationChannelRecoveredMetric,
                        $"{_storeLabel}: the {channelPhrase} is delivering again (failures in a row back to 0)"),
                        cancellationToken);
                    break;

                case WebhookChannelNotice.TurnedOff:
                    _activeNotificationChannelFailing.TryRemove(key, out _);
                    await RecordResolutionAsync(new AlertResolution(
                        StoreKey(NotificationChannelKeyPrefix + key), _storeLabel, NotificationChannelFailingMetric,
                        NotificationChannelRecoveredMetric,
                        $"{_storeLabel}: the {channelPhrase} was turned off (" +
                        (isEmail ? "SMTP is disabled or has no recipients" : "no destination is configured for it") + ")"),
                        cancellationToken);
                    break;
            }
        }
    }

    /// <summary>
    /// The isolating entry point for the #3783 Store TOAST Slack check — rides the worker's hourly store
    /// self-metrics tick, right after the sweep that wrote the rows it reads, the way the collector-cost
    /// check does. Reads the latest-per-object rows through the SAME reader <c>get_store_metrics</c> uses, so
    /// the percentage the alert judged is the one the tool shows. Same failure isolation as
    /// <see cref="EvaluateCollectorCostAsync"/>: a failed read logs, counts as a swallowed read (#3013) and
    /// skips the tick; cancellation propagates. Master-gated up front so master-off reads nothing.
    /// </summary>
    public async Task EvaluateToastSlackAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        List<Mcp.DarlingStoreMetricsReader.StoreMetricRow> latest;
        var readClock = Stopwatch.StartNew();
        try
        {
            latest = await Mcp.DarlingStoreMetricsReader.GetLatestAsync(postgres, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger?.LogDebug(ex, "store TOAST slack evaluation failed after {ElapsedMs} ms", readClock.ElapsedMilliseconds);
            _readFailures?.RecordReadFailure(null, "store TOAST slack self-alert", readClock.ElapsedMilliseconds);
            return;
        }

        await ApplyToastSlackAsync(latest, cancellationToken);
    }

    /// <summary>
    /// Applies the fleet-level Store TOAST Slack condition (#3783) from the latest dimension rows: a payload
    /// dimension whose TOAST file is over <see cref="ToastSlackFileFloorBytes"/> and whose MEASURED utilisation
    /// is under <see cref="ToastSlackUtilisationBarPercent"/> is holding slack that ordinary VACUUM returns to
    /// the table and never to the OS — ~93 GB of it on the store that motivated this — and only
    /// <c>--recompress-plan-dim --vacuum-full</c> compacts it. A STANDING condition (the Retention Held idiom):
    /// fire once on breach, re-fire only after <see cref="ToastSlackRefire"/> while it persists, one "Store TOAST
    /// Slack Cleared" resolution when the utilisation is back over the bar or the file is under the floor.
    /// INFORMATIONAL: fired with no severity override so the declared INFO arm styles it — this is a
    /// maintenance-window decision for the maintainer, and the detail says so in those words. Keyed per
    /// dimension table, so the two dims track and clear independently.
    ///
    /// <para><b>The arm is DORMANT wherever live bytes are not measured, and that is pinned rather than
    /// hoped.</b> <see cref="Mcp.DarlingStoreMetricsReader.ToastFacts.IsSlack"/> is false on a NULL utilisation,
    /// and the utilisation is NULL wherever <c>toast_live_bytes</c> is — which on the shipped store is every
    /// row, because <c>pg_freespacemap</c> is available and not installed and the rung ruled the install the
    /// maintainer's dependency decision. A NULL is "unmeasured", never "fine": it neither fires nor RESOLVES a
    /// standing alert (a store that lost the extension would otherwise announce a reclaim that never ran), so
    /// an unmeasured row leaves the standing state exactly as it found it — the agent-status discipline every
    /// sibling follows. The day the maintainer runs <c>CREATE EXTENSION pg_freespacemap</c>, the next sweep
    /// fills the column and this arm judges real numbers with no further change.</para>
    ///
    /// <para><b>This check never acts.</b> It cannot and must not run the reclaim: <c>VACUUM FULL</c> takes an
    /// ACCESS EXCLUSIVE lock on the store's largest table for the whole rebuild and needs free disk for a
    /// full copy of the live data — the issue is explicit that it runs at the maintainer's word in a
    /// maintenance window. This makes the need visible instead of silent. Gated on the master alerts switch.
    /// Internal so it pins directly with a recording deliverer and a controllable clock.</para>
    /// </summary>
    internal async Task ApplyToastSlackAsync(
        IReadOnlyList<Mcp.DarlingStoreMetricsReader.StoreMetricRow> latest, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        var now = _utcNow();

        foreach (var row in latest)
        {
            var facts = Mcp.DarlingStoreMetricsReader.ToastFacts.For(row);
            if (facts is null)
            {
                continue;
            }

            var key = row.ObjectName;

            /* Unmeasured is unmeasured: no fire, no resolve, standing state untouched. */
            if (facts.UtilisationPercent is not double pct || facts.ToastBytes is not long file)
            {
                continue;
            }

            if (Mcp.DarlingStoreMetricsReader.ToastFacts.IsSlack(file, pct))
            {
                _activeToastSlack[key] = true;
                if (!LastFiredStamp.TryGet(_lastToastSlackAlert, key, now, out var last) || now - last >= ToastSlackRefire)
                {
                    _lastToastSlackAlert[key] = now;
                    var live = facts.ToastLiveBytes ?? 0;
                    var slack = Math.Max(file - live, 0);
                    var delivery = await FireAsync(
                        StoreKey(ToastSlackKeyPrefix + key), _storeLabel, ToastSlackMetric,
                        $"{pct.ToString("0.0", CultureInfo.InvariantCulture)}% of {FormatGb(file)} TOAST file live",
                        $"{ToastSlackUtilisationBarPercent.ToString("0", CultureInfo.InvariantCulture)}% over {FormatGb(ToastSlackFileFloorBytes)}",
                        detail: $"Store dimension {key}'s TOAST file (where the plan XML / statement text actually lives) is " +
                            $"{FormatGb(file)} on disk and holds {FormatGb(live)} of live data " +
                            $"({pct.ToString("0.0", CultureInfo.InvariantCulture)}%); {FormatGb(slack)} is free space INSIDE the file. " +
                            "That slack is what a cycling delete pattern leaves behind: ordinary VACUUM (and autovacuum) returns " +
                            "those pages to the table for reuse but never to the operating system, so the file sits at its " +
                            "high-water mark until it is rebuilt, and pg_total_relation_size keeps reporting it as store size. " +
                            "The reclaim is the existing operator verb --recompress-plan-dim --vacuum-full, run at the " +
                            "maintainer's word in a maintenance window: VACUUM FULL takes an ACCESS EXCLUSIVE lock on the " +
                            "dimension for the whole rebuild (every write that references it waits) and needs free disk for a " +
                            "full copy of the live data while it runs. The service never runs it by itself; this alert re-states " +
                            "itself once a day while the file stays slack and clears when the rebuild lands. The series is " +
                            "collect.store_metrics (object_kind = 'dimension', toast_bytes / toast_live_bytes) and " +
                            "get_store_metrics publishes toast_utilisation_pct per dimension.",
                        /* No override: the per-metric map's declared INFO arm decides (the digest reasoning). */
                        severity: null,
                        shortMessage: $"{key} TOAST file at {pct.ToString("0.0", CultureInfo.InvariantCulture)}%: --recompress-plan-dim --vacuum-full reclaims the slack; maintenance window",
                        numericCurrentValue: pct,
                        numericThresholdValue: ToastSlackUtilisationBarPercent,
                        cancellationToken);
                    AfterSelfFire(ToastSlackMetric, _lastToastSlackAlert, key, now, ToastSlackRefire, delivery);
                }
            }
            else if (_activeToastSlack.TryRemove(key, out var was) && was)
            {
                var why = file <= ToastSlackFileFloorBytes
                    ? $"TOAST file is {FormatGb(file)}, under the {FormatGb(ToastSlackFileFloorBytes)} floor"
                    : $"TOAST file is back at {pct.ToString("0.0", CultureInfo.InvariantCulture)}% live, over the {ToastSlackUtilisationBarPercent.ToString("0", CultureInfo.InvariantCulture)}% bar";
                await RecordResolutionAsync(new AlertResolution(
                    StoreKey(ToastSlackKeyPrefix + key), _storeLabel, ToastSlackMetric,
                    ToastSlackClearedMetric,
                    /* Label rather than the constant for the #3500 reason the cadence recovery gives. */
                    $"{_storeLabel}: {key} {why}"), cancellationToken);
            }
        }
    }

    /// <summary>
    /// The plan content lifecycle's three self-alerts (#11516), read from <see cref="PlanContentLifecycleReadings"/> on the hourly store
    /// self-metrics tick. A reading that was never taken (null) leaves the standing state as it found it. Master-gated inside.
    /// </summary>
    public async Task EvaluatePlanContentLifecycleAsync(CancellationToken cancellationToken)
    {
        await ApplyPlanContentDefaultRowsAsync(PlanContentLifecycleReadings.DefaultHoldsRows, cancellationToken);
        await ApplyPlanContentExpiryHeldAsync(PlanContentLifecycleReadings.ExpiryHeld, cancellationToken);
        await ApplyPlanContentDanglingStampsAsync(PlanContentLifecycleReadings.TakeDanglingDeleted(), cancellationToken);
    }

    /// <summary>
    /// DEFAULT holds rows after the create-ahead step (Warning). STANDING like Store TOAST Slack: fires once, re-fires after
    /// <see cref="PlanContentRefire"/> while it holds, one Cleared resolution when a create-ahead step leaves DEFAULT empty.
    /// <paramref name="defaultHoldsRows"/> null is an unread DEFAULT: neither fires nor resolves.
    /// </summary>
    internal async Task ApplyPlanContentDefaultRowsAsync(bool? defaultHoldsRows, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled || defaultHoldsRows is not bool holds)
        {
            return;
        }

        var now = _utcNow();
        if (holds)
        {
            _activePlanContent[PlanContentDefaultKey] = true;
            if (!LastFiredStamp.TryGet(_lastPlanContentDefaultAlert, PlanContentDefaultKey, now, out var last) || now - last >= PlanContentRefire)
            {
                _lastPlanContentDefaultAlert[PlanContentDefaultKey] = now;
                var delivery = await FireAsync(
                    StoreKey(PlanContentDefaultKey), _storeLabel, PlanContentDefaultRowsMetric,
                    "rows in the DEFAULT partition",
                    "none after a create-ahead step",
                    detail: "collect.plan_content_default still holds rows after the create-ahead step ran. A plan content row lands there when its " +
                        "collection timestamp falls on a day with no partition. The step creates that day, moves the rows into it and attaches it " +
                        "in one transaction, so rows that remain mean the step failed or its lock waits keep timing out (5 s lock_timeout, retried " +
                        "every hour). The plans stay readable from DEFAULT, and a stamp keeps its day when its row moves, so nothing is lost; " +
                        "the day's partition cannot be dropped by expiry while rows sit outside it. Read the service log lines starting " +
                        "'Plan content partitions'. The alert re-states itself once a day and clears when DEFAULT is empty after a pass.",
                    severity: null,
                    shortMessage: "plan content rows are in the DEFAULT partition after the create-ahead step",
                    numericCurrentValue: 1,
                    numericThresholdValue: 0,
                    cancellationToken);
                AfterSelfFire(PlanContentDefaultRowsMetric, _lastPlanContentDefaultAlert, PlanContentDefaultKey, now, PlanContentRefire, delivery);
            }
        }
        else if (_activePlanContent.TryRemove(PlanContentDefaultKey, out var was) && was)
        {
            await RecordResolutionAsync(new AlertResolution(
                StoreKey(PlanContentDefaultKey), _storeLabel, PlanContentDefaultRowsMetric,
                PlanContentDefaultRowsClearedMetric,
                $"{_storeLabel}: the plan content DEFAULT partition is empty after the create-ahead step"), cancellationToken);
        }
    }

    /// <summary>
    /// The gated expiry held a partition past its edge this pass (Warning): <paramref name="heldPartitions"/> above 0. STANDING like
    /// Store TOAST Slack; a pass that holds none resolves it. Null (no expiry pass yet) leaves the standing state alone.
    /// </summary>
    internal async Task ApplyPlanContentExpiryHeldAsync(int? heldPartitions, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled || heldPartitions is not int held)
        {
            return;
        }

        var now = _utcNow();
        if (held > 0)
        {
            _activePlanContent[PlanContentExpiryKey] = true;
            if (!LastFiredStamp.TryGet(_lastPlanContentExpiryAlert, PlanContentExpiryKey, now, out var last) || now - last >= PlanContentRefire)
            {
                _lastPlanContentExpiryAlert[PlanContentExpiryKey] = now;
                var delivery = await FireAsync(
                    StoreKey(PlanContentExpiryKey), _storeLabel, PlanContentExpiryHeldMetric,
                    $"{held.ToString(CultureInfo.InvariantCulture)} partition(s) held past their edge",
                    "0 held",
                    detail: $"The plan content expiry kept {held.ToString(CultureInfo.InvariantCulture)} day partition(s) past their expiry edge " +
                        "because the stamp GC of the retention pass did not finish (it stopped on its time budget or failed). A partition is " +
                        "copied forward and dropped only after that GC has finished, so a plan whose stamp the GC deletes next is not copied for " +
                        "nothing. The cost is disk: each held day stays on disk. A partition two days behind its edge is expired anyway, so " +
                        "no day is held for more than two daily passes, and that count is read from the store, so a service restart does " +
                        "not reset it. Read the retention pass lines starting 'Retention purge' for what stopped the GC. The alert " +
                        "re-states itself once a day and clears when a pass holds no partition.",
                    severity: null,
                    shortMessage: $"plan content expiry held {held.ToString(CultureInfo.InvariantCulture)} partition(s): the stamp GC did not finish",
                    numericCurrentValue: held,
                    numericThresholdValue: 0,
                    cancellationToken);
                AfterSelfFire(PlanContentExpiryHeldMetric, _lastPlanContentExpiryAlert, PlanContentExpiryKey, now, PlanContentRefire, delivery);
            }
        }
        else if (_activePlanContent.TryRemove(PlanContentExpiryKey, out var was) && was)
        {
            await RecordResolutionAsync(new AlertResolution(
                StoreKey(PlanContentExpiryKey), _storeLabel, PlanContentExpiryHeldMetric,
                PlanContentExpiryHeldClearedMetric,
                $"{_storeLabel}: the plan content expiry held no partition this pass"), cancellationToken);
        }
    }

    /// <summary>
    /// The daily sweep deleted dangling stamps (Info): <paramref name="deletedStamps"/> above 0. A sweep that finds none resolves it.
    /// Null (no sweep ran since the last read) leaves the standing state alone.
    /// </summary>
    internal async Task ApplyPlanContentDanglingStampsAsync(int? deletedStamps, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled || deletedStamps is not int deleted)
        {
            return;
        }

        var now = _utcNow();
        if (deleted > 0)
        {
            _activePlanContent[PlanContentDanglingKey] = true;
            if (!LastFiredStamp.TryGet(_lastPlanContentDanglingAlert, PlanContentDanglingKey, now, out var last) || now - last >= PlanContentRefire)
            {
                _lastPlanContentDanglingAlert[PlanContentDanglingKey] = now;
                var delivery = await FireAsync(
                    StoreKey(PlanContentDanglingKey), _storeLabel, PlanContentDanglingStampsMetric,
                    $"{deleted.ToString(CultureInfo.InvariantCulture)} stamp(s) deleted",
                    "0 stamps",
                    detail: $"The daily plan content sweep deleted {deleted.ToString(CultureInfo.InvariantCulture)} stamp(s) that routed to a day with no " +
                        "partition and had no content row in collect.plan_content. Expiry never leaves such a stamp, so the cause is a store " +
                        "restored from a partial backup or a partition dropped by hand. The next sighting of each plan writes its content " +
                        "again, so nothing needs doing.",
                    severity: null,
                    shortMessage: $"plan content sweep deleted {deleted.ToString(CultureInfo.InvariantCulture)} dangling stamp(s)",
                    numericCurrentValue: deleted,
                    numericThresholdValue: 0,
                    cancellationToken);
                AfterSelfFire(PlanContentDanglingStampsMetric, _lastPlanContentDanglingAlert, PlanContentDanglingKey, now, PlanContentRefire, delivery);
            }
        }
        else if (_activePlanContent.TryRemove(PlanContentDanglingKey, out var was) && was)
        {
            await RecordResolutionAsync(new AlertResolution(
                StoreKey(PlanContentDanglingKey), _storeLabel, PlanContentDanglingStampsMetric,
                PlanContentDanglingStampsClearedMetric,
                $"{_storeLabel}: the plan content sweep found no dangling stamp"), cancellationToken);
        }
    }

    /// <summary>
    /// The isolating entry point for the #3783 Store Checkpointer Pressure check — rides the same hourly
    /// store self-metrics tick as <see cref="EvaluateToastSlackAsync"/>, right after the sweep wrote the newest
    /// checkpointer row, and differences it against the one before through the SAME reader
    /// <c>get_store_metrics</c> publishes from. Same failure isolation and master gate.
    ///
    /// <para>The hour's longest single checkpoint sync (#4823) is on the reading: the worker's once-a-minute sampler
    /// finds it, the sweep stores it on the hour's checkpointer row (#4834), and the reader returns it with the
    /// interval, so this check and <c>get_store_metrics</c> state one stored value.</para>
    ///
    /// <para><paramref name="harm"/> (#9549) is the tick's judgment of the same window from process memory: the syncs
    /// the minute samples saw and the store operations that suffered inside one. The worker judges it once and keeps
    /// it where <c>get_store_metrics</c> reads it, so both are handed one verdict. Null judges the requested arm
    /// alone.</para>
    /// </summary>
    public async Task EvaluateCheckpointerPressureAsync(
        NpgsqlDataSource postgres, CancellationToken cancellationToken, CheckpointHarmVerdict? harm = null)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        Mcp.DarlingStoreMetricsReader.CheckpointerReading reading;
        var readClock = Stopwatch.StartNew();
        try
        {
            reading = await Mcp.DarlingStoreMetricsReader.GetCheckpointerAsync(postgres, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger?.LogDebug(ex, "store checkpointer pressure evaluation failed after {ElapsedMs} ms", readClock.ElapsedMilliseconds);
            _readFailures?.RecordReadFailure(null, "store checkpointer pressure self-alert", readClock.ElapsedMilliseconds);
            return;
        }

        await ApplyCheckpointerPressureAsync(reading, cancellationToken, harm);
    }

    /// <summary>
    /// Applies the fleet-level Store Checkpointer Pressure condition (#3783) from the store's last measured
    /// checkpointer interval. It fires on HARM, not on how long a sync took (#9549): at least one store operation
    /// suffered while a checkpoint sync of at least <see cref="CheckpointSyncBarMs"/> ran, OR at least one checkpoint was REQUESTED — started by WAL volume
    /// reaching <c>max_wal_size</c>, a base backup, or a <c>CHECKPOINT</c> statement rather than by the clock.
    /// PostgreSQL's counters do not record which, only its <c>log_checkpoints</c> lines do, so the text names all
    /// three causes and offers raising <c>max_wal_size</c> as the remedy for the first only (#4758). A STANDING
    /// condition (the Store Job Over Cadence idiom): fire once on breach, re-fire on the shared alert cooldown while
    /// each new interval keeps breaching, one "Store Checkpointer Pressure Recovered" resolution when an interval
    /// reads clean. INFORMATIONAL, fired with no severity override: the levers are configuration — #3802's WAL
    /// sizing (<c>max_wal_size</c> / <c>checkpoint_completion_target</c>, landed for the managed store as the v12
    /// postgresql.conf block), #3745's refresh slicing (smaller aggregate refreshes write less WAL per tick) and the
    /// store host's disk — which the maintainer weighs, not a page.
    ///
    /// <para><b>Only an Observed interval is judged.</b> <see cref="Mcp.DarlingStoreMetricsReader.CheckpointerDeltaStatus.Absent"/>
    /// (no row yet), <c>NoPrevious</c> (one row, nothing to subtract), <c>Reset</c> (the counters went
    /// backwards — <c>pg_stat_reset_shared</c> or a restart between sweeps) and <c>Restarted</c> carry no
    /// measurement, and a non-measurement neither fires nor resolves: the standing state is left as found, the
    /// agent-status discipline. Gated on the master alerts switch. Internal so it pins directly with a recording
    /// deliverer and a controllable clock.</para>
    ///
    /// <para><b>What harm is, and where it comes from (#9549).</b> Four kinds of store operation, each recorded in
    /// process memory with the time it ran: an alert pass's store read that failed, one that crossed its deadline and
    /// was retried (both from <see cref="AlertReadFailureCounter.RecentReads"/>), a read the MCP host, the web API or
    /// a composed panel served that ended at its deadline, and a collector store write that ended in a transport
    /// fault (both from <see cref="StoreHarmLog"/>). The worker's once-a-minute sampler keeps every sync it saw
    /// finish, as the two sample times it finished between and its length, and
    /// <see cref="StoreHarmLog.Judge"/> pairs each operation with a sync it overlapped that ran for at least
    /// <see cref="CheckpointSyncBarMs"/> (<see cref="StoreHarmLog.CanCarryHarm"/>). The worker hands the result
    /// here as <paramref name="harm"/>, and <see cref="Mcp.DarlingStoreMetricsReader.CheckpointerReading.WithHarm"/>
    /// applies it to the reading only when it describes this interval. A sync that nothing suffered inside does not
    /// breach, however long it took: on a store where PostgreSQL cannot flush early (every <c>*_flush_after</c>
    /// setting is 0 and has no effect, as on Windows) a checkpoint's whole write lands on its fsync, so a sync past
    /// <see cref="CheckpointSyncBarMs"/> is normal there.</para>
    ///
    /// <para><b>Sync length is the attribution.</b> The average sync per checkpoint (#4037), the hour's longest single
    /// sync and its minute (#4823, stored on the row by #4834) are in the text of every fire and of the recovery, to
    /// say why the read or the write suffered. No judgment for the interval (a null <paramref name="harm"/>, or one
    /// for another hour, which is what a service that started inside the interval has) is no evidence, and leaves
    /// the requested arm to decide alone.</para>
    ///
    /// <para><b>One harm, one alert.</b> A failed or retried alert read and a served read cut off at its deadline
    /// raise no alert of their own: they are counted on <c>get_collection_health</c> and stored in
    /// <c>collect.slow_reads</c>. A collector whose store writes keep failing does: Collection Stopped for its server,
    /// or Collection Falling Behind for the fleet. While either stands, collector store writes are left out of the
    /// harm this condition counts, so the same failure is not announced twice; the reads still count. An interval whose
    /// harm was all left out this way, with no requested checkpoint to make it pressure, neither fires nor recovers: it
    /// was not clean, so the standing state and the hold count stay as found.</para>
    ///
    /// <para><b>An interval that spans a postmaster restart judges neither arm (#3955).</b> PostgreSQL counts the
    /// shutdown checkpoint as requested and keeps the count across the restart, so every service restart that
    /// stopped the store fired this alert as requested-checkpoint pressure the store did not have; and that checkpoint's
    /// own write and sync phases land in the same counters, where nothing can separate them from the live
    /// checkpoints' (a fast shutdown flushes every dirty buffer at once, with every client already gone, so a
    /// long one is not a stall anyone's read sat inside). The reader therefore calls such an interval
    /// <see cref="Mcp.DarlingStoreMetricsReader.CheckpointerDeltaStatus.Restarted"/> and states no delta, and the
    /// gate below treats it like every other non-measurement. The cost is one skipped hourly interval after each
    /// restart; the next interval is judged normally.</para>
    /// </summary>
    internal async Task ApplyCheckpointerPressureAsync(
        Mcp.DarlingStoreMetricsReader.CheckpointerReading reading, CancellationToken cancellationToken,
        CheckpointHarmVerdict? harm = null)
    {
        if (reading is null)
        {
            throw new ArgumentNullException(nameof(reading));
        }

        if (!_settings.AlertsEnabled || reading.Status != Mcp.DarlingStoreMetricsReader.CheckpointerDeltaStatus.Observed)
        {
            return;
        }

        /* #9549: the harm arm. WithHarm keeps the verdict only when it describes this interval, so a null count below
           means the running service holds no judgment for it. */
        reading = reading.WithHarm(harm);
        IReadOnlyList<CheckpointHarmFinding> suffered = reading.HarmInsideSync is null || harm is null
            ? Array.Empty<CheckpointHarmFinding>()
            : harm.Findings;
        var harmJudged = reading.HarmInsideSync is not null;

        /* One harm, one alert: a collector store write that a standing collection alert already announced is not
           counted here a second time. */
        var harmLeftOut = false;
        if (suffered.Count > 0 && CollectionAlertStanding())
        {
            var kept = suffered.Where(finding => finding.Harm.Kind != StoreHarmKind.CollectorWriteStalled).ToList();
            harmLeftOut = kept.Count < suffered.Count;
            suffered = kept;
            reading = reading with { HarmInsideSync = suffered.Count };
        }

        var now = _utcNow();
        var syncMs = reading.SyncMs ?? 0;
        var writeMs = reading.WriteMs ?? 0;
        var requested = reading.Requested ?? 0;
        var checkpointCount = reading.CheckpointCount;
        var averageSyncMs = reading.AverageSyncMsPerCheckpoint;
        var intervalSeconds = reading.IntervalSeconds ?? 0;
        var intervalMinutes = (intervalSeconds / 60.0).ToString("0.0", CultureInfo.InvariantCulture);
        var barSeconds = (CheckpointSyncBarMs / 1000.0).ToString("0", CultureInfo.InvariantCulture);
        /* #4834: the hour's longest single sync, from the stored row - the reader hands both halves of the pair or neither. */
        CheckpointSyncMax? longestSync = reading.LongestSyncMs is long longestMs && reading.LongestSyncAtUtc is DateTime longestAt
            ? new CheckpointSyncMax(longestAt, longestMs)
            : null;

        if (reading.IsPressure)
        {
            _activeCheckpointerPressure[CheckpointerKey] = true;

            /* #7086 part 4: the check rides the hourly tick, so the hold is 3 evaluations in a row, not 30 minutes. The first
               breach of an episode writes one held row (no page, no cooldown stamp); the later held evaluations write nothing;
               the third pages, and after that the shared cooldown re-fires as it always did. */
            var hold = JudgeSelfHold(
                CheckpointerPressureMetric, CheckpointerKey, now, alreadyPaged: false, byEvaluations: true, out var firstOfEpisode);
            if (hold is null ? CooldownElapsed(_lastCheckpointerPressureAlert, CheckpointerKey, now) : firstOfEpisode)
            {
                if (hold is null)
                {
                    _lastCheckpointerPressureAlert[CheckpointerKey] = now;
                }

                var writeSeconds = (writeMs / 1000.0).ToString("0.0", CultureInfo.InvariantCulture);
                var averageSecondsText = averageSyncMs is double a ? (a / 1000.0).ToString("0.0", CultureInfo.InvariantCulture) : "unmeasured";

                /* Each arm that breached, harm first. One arm reads as itself, two as "a and b". */
                var armParts = new List<string>(2);
                if (suffered.Count > 0)
                {
                    armParts.Add($"{StoreHarmLog.CountText(suffered.Count)} suffered inside a checkpoint sync");
                }

                if (requested > 0 || armParts.Count == 0)
                {
                    armParts.Add($"{requested} requested {(requested == 1 ? "checkpoint" : "checkpoints")}");
                }

                var arms = string.Join(" and ", armParts);

                /* The attribution: what the minute samples saw is part of the evidence on every fire. Empty with no
                   sample, which keeps the text of an unsampled hour to the counters alone. */
                var longestDetail = longestSync is CheckpointSyncMax seen
                    ? $"The longest single checkpoint sync a once-a-minute sample of the counter saw in that interval was {FormatSyncSeconds(seen.SyncMs)}s, " +
                      $"in the minute ending {FormatSyncMinute(seen.SampledUtc)}. "
                    : "";

                /* What suffered and the sync it sat inside: up to three by name, the rest as a count. */
                var named = suffered.Take(MaxNamedHarm)
                    .Select(finding => $"{finding.Harm.Describe()}, inside the {FormatSyncSeconds(finding.Sync.SyncMs)}s sync " +
                                       $"that finished in the minute ending {FormatSyncMinute(finding.Sync.SampledUtc)}")
                    .ToList();
                var harmDetail = suffered.Count == 0
                    ? harmJudged
                        ? $"No store read or collector store write suffered while a checkpoint sync of {barSeconds}s or longer ran in this interval. "
                        : "Whether a store read or a collector store write suffered inside a sync is judged from the running service's " +
                          "own record, which does not cover this interval. "
                    : $"{StoreHarmLog.CountText(suffered.Count)} suffered while a checkpoint sync ran: {string.Join("; ", named)}" +
                      (suffered.Count > named.Count ? $"; and {suffered.Count - named.Count} more" : "") + ". " +
                      "A sync is an I/O stall every reader and writer on the store shares, which is why this alert names the sync. " +
                      $"Only a sync of {barSeconds}s or longer, the read deadline of an alert-pass read and of a read the MCP host serves, " +
                      "is counted: a shorter one cannot cut a read off by itself. " +
                      "How long a sync takes is a property of the store host's disk and of how much each checkpoint has to write. ";

                var thresholdText = "any store read or collector store write that failed, was retried, was cut off or stalled inside a " +
                                    "checkpoint sync, or any requested checkpoint";

                /* The value the alert carries: how many store operations suffered inside a sync, against the one that
                   breaches. A fire on the requested arm alone carries the interval's average sync per checkpoint
                   against the read deadline, as attribution. */
                long currentValue = suffered.Count > 0
                    ? suffered.Count
                    : averageSyncMs is double current ? (long)Math.Round(current) : syncMs;
                long thresholdValue = suffered.Count > 0 ? 1 : CheckpointSyncBarMs;

                var delivery = await FireAsync(
                    StoreKey(CheckpointerKey), _storeLabel, CheckpointerPressureMetric,
                    $"{arms} over {checkpointCount} {(checkpointCount == 1 ? "checkpoint" : "checkpoints")} in {intervalMinutes} min",
                    thresholdText,
                    detail: $"The store's own checkpointer ran {checkpointCount} {(checkpointCount == 1 ? "checkpoint" : "checkpoints")} over the {intervalMinutes} minutes " +
                        $"between the last two self-metrics sweeps, spending {(syncMs / 1000.0).ToString("0.0", CultureInfo.InvariantCulture)}s " +
                        $"total in its sync (fsync) phase and {writeSeconds}s in its write phase (an average of {averageSecondsText}s of sync " +
                        $"per checkpoint), and {requested} of those checkpoints were REQUESTED, meaning started by something other than " +
                        "checkpoint_timeout: WAL volume reaching max_wal_size, a base backup, or a CHECKPOINT statement. " +
                        longestDetail +
                        harmDetail +
                        (requested > 0
                            ? "PostgreSQL's counters do not say which of those started a requested checkpoint; the log_checkpoints " +
                              "lines do. Raising max_wal_size is the remedy only for the first cause: when WAL volume did it, the " +
                              "store wrote more WAL between checkpoints than max_wal_size allows, so the checkpointer ran early and " +
                              "the next one is closer. Checkpoint pressure compounds. "
                            : "") +
                        "The interval series is collect.store_metrics (object_kind = 'checkpointer'; the stored columns are the " +
                        "server's cumulative counters, and get_store_metrics' checkpointer block publishes the per-interval " +
                        "differences, the same per-checkpoint average and the same count of operations that suffered inside a sync). " +
                        "This alert re-fires on the alert cooldown while each new interval breaches and recovers when one reads clean.",
                    /* No override: the per-metric map's declared INFO arm decides (the digest reasoning). */
                    severity: null,
                    shortMessage: $"store checkpointer: {arms} over {checkpointCount} {(checkpointCount == 1 ? "checkpoint" : "checkpoints")} in the last {intervalMinutes} min",
                    numericCurrentValue: currentValue,
                    numericThresholdValue: thresholdValue,
                    cancellationToken,
                    hold: hold);
                if (hold is null)
                {
                    AfterSelfFire(CheckpointerPressureMetric, _lastCheckpointerPressureAlert, CheckpointerKey, now, SharedCooldown, delivery);
                }
            }
        }
        /* An interval whose harm was all left out above (collector store writes a standing collection alert announces)
           is not a clean one: it neither fires nor recovers. The standing flag and the hold count stay as found, and
           the next interval that reads clean writes the one Recovered row. */
        else if (!harmLeftOut && _activeCheckpointerPressure.TryRemove(CheckpointerKey, out var was) && was)
        {
            EndSelfHoldEpisode(CheckpointerPressureMetric, CheckpointerKey);
            var recoveredAverageText = averageSyncMs is double recoveredAvg
                ? (recoveredAvg / 1000.0).ToString("0.0", CultureInfo.InvariantCulture) + "s average sync per checkpoint"
                : "an unmeasured average sync per checkpoint";
            await RecordResolutionAsync(new AlertResolution(
                StoreKey(CheckpointerKey), _storeLabel, CheckpointerPressureMetric,
                CheckpointerPressureRecoveredMetric,
                /* Label rather than the constant for the #3500 reason the cadence recovery gives. */
                $"{_storeLabel}: checkpointer {recoveredAverageText} and {requested} requested {(requested == 1 ? "checkpoint" : "checkpoints")} over {checkpointCount} " +
                $"{(checkpointCount == 1 ? "checkpoint" : "checkpoints")} in the last {intervalMinutes} min" +
                (longestSync is CheckpointSyncMax recoveredLongest ? $", longest single sync {FormatSyncSeconds(recoveredLongest.SyncMs)}s" : "") +
                (harmJudged ? $", and no store operation suffered inside a checkpoint sync of {barSeconds}s or longer" : "") +
                ". Clean again"), cancellationToken);
        }
    }

    /// <summary>(#9549) How many suffering operations the Store Checkpointer Pressure text names before it counts the rest.</summary>
    internal const int MaxNamedHarm = 3;

    /// <summary>(#9549) True while a collection alert stands that announces failing collector store writes on its own:
    /// Collection Stopped for any server, or the fleet's Collection Falling Behind.</summary>
    private bool CollectionAlertStanding() =>
        _activeCollectionStopped.Values.Any(standing => standing)
        || (_activeFleetGate.TryGetValue(FleetGateKey, out var gateActive) && gateActive);

    /// <summary>(#4823) Milliseconds as seconds to one decimal, invariant culture: the form every checkpointer figure in
    /// the alert text takes ("23.5s").</summary>
    internal static string FormatSyncSeconds(long syncMs) =>
        (syncMs / 1000.0).ToString("0.0", CultureInfo.InvariantCulture);

    /// <summary>(#4823) The minute a sync was seen in, as "HH:mm UTC": the time of the sample that saw it, which is when
    /// the checkpoint had finished by, to the minute.</summary>
    internal static string FormatSyncMinute(DateTime sampledUtc) =>
        sampledUtc.ToString("HH:mm", CultureInfo.InvariantCulture) + " UTC";

    /// <summary>
    /// Edge-applies the fleet-level policy-job self-heal machine (#1581, widened to every family by #3816)
    /// from the jobs the worker's read flagged. Per job, in one check:
    /// <list type="bullet">
    /// <item><b>First detection</b> — re-arm it ONCE (<paramref name="rearmAsync"/> → <c>alter_job</c>), then
    /// FIRE its family's "self-healed" alert. If the re-arm itself fails (usually a permission problem the
    /// service cannot fix), go straight to Escalated and FIRE an "auto-re-arm FAILED" alert instead — so we
    /// neither loop alter_job nor stay silent.</item>
    /// <item><b>Re-hang</b> (still stuck after a prior self-heal) — ESCALATE: FIRE a "re-hung after
    /// self-heal" alert and STOP re-arming (looping alter_job on a job that re-hangs is a product-bug signal for
    /// a human).</item>
    /// <item><b>Already escalated</b> — never re-arm; re-fire only on the alert cooldown.</item>
    /// </list>
    /// A job that is no longer stuck has RECOVERED: its state is dropped and one "… Recovered" resolution row
    /// is written under the family it fired as (the sibling conditions' edge shape). Gated on the master
    /// alerts switch. Re-arm happens at most ONCE per job per check (only on the first-detection transition).
    /// Internal so it pins directly with a recording deliverer, a controllable clock, and a fake re-arm
    /// delegate.
    ///
    /// <para><b>#3816 added three things to this machine and changed none of #1581's transitions.</b> The
    /// band (<c>PolicyJobBand</c>) decides the metric name, key prefix, severity and prose per family, so a
    /// dead rollup refresh does not arrive wearing compression's sentence and a mute on one condition is not
    /// a mute on the other; a job that is HELD rather than dead is refused a re-arm by a second gate here as
    /// well as by the reader; every pass writes one unconditional summary line; and the
    /// <c>total_failures</c> arm reports a job that fails WITHOUT ever going <c>-infinity</c>, which no
    /// surface in the product reported before. The state machine, the confirm-read it trusts and the
    /// version-gated re-arm are all unchanged.</para>
    ///
    /// <para><b>What this machine trusts, and what it cost when the trust was misplaced (#3575).</b> This takes
    /// the reading's stuck list as settled fact: first sight re-arms and pages, absence an hour
    /// later posts Recovered. So one false row in the list is not one false message but three — the page, the
    /// idempotent re-arm it narrates, and the recovery of a job that was never unwell — on the alert family
    /// that reports the store's own health. A production store produced exactly that set from a healthy job:
    /// the detector's <c>-infinity</c> arm already guarded on <c>job_status</c>, but TimescaleDB's
    /// <c>job_stats</c> view assembles that status from <c>pg_stat_activity</c> and <c>next_start</c> from the
    /// job-stat row, and for a few milliseconds at either edge of every run the two disagree in exactly the
    /// dead-job shape; the check's sample landed 53 ms into a 63 ms run that succeeded. The fix is upstream
    /// of here and deliberately so: <c>TimescaleSupport.ReadStuckPolicyJobsAsync</c> now confirms a
    /// <c>-infinity</c> trip with a second read five seconds later before a job reaches this list, and the
    /// worker pins its samples to <c>:30</c> past the minute, off the policies' <c>:MM:00</c> run instants.
    /// This method keeps its single-sample semantics — first sight IS first sight — because the input is now
    /// worth that trust, and adding hysteresis here instead would have bought the same protection for an
    /// hour of detection latency on a genuinely dead job.</para>
    ///
    /// <para><b>Which TimescaleDB the dead-job arm's sentence and its re-arm are true on (#3591).</b> "The
    /// scheduler will never run it again" was true of every TimescaleDB below 2.26.4: a persisted
    /// <c>next_start = -infinity</c> was returned to the scheduler as the due time and the job was never due
    /// again — the state #1581 was built against, and the one the re-arm genuinely rescues. Upstream #9360
    /// ("Sanitize <c>DT_NOBEGIN</c> next_start to recover jobs stuck after primary failover", in 2.26.4 and
    /// every 2.27+ release; <c>TimescaleSupport.TimescaleNextStartSanitizedFrom</c>) removed that state. On a
    /// fixed store the only PERSISTENT <c>-infinity</c> is a crashed run — a worker killed between its start
    /// and end marks by a SIGKILL, a crash-restart or a failover — which the scheduler holds in a CRASH
    /// BACKOFF of at least five minutes and, for a compression policy with the default one-hour
    /// <c>retry_period</c>, about an hour (±13 % jitter), and then re-runs by itself. Rows of that kind arrive
    /// here with <see cref="StuckPolicyJob.SchedulerRetries"/> set, and this machine treats them
    /// differently on the evidence of a 2.28.1 rig: re-arming a job in crash backoff does not shorten the
    /// wait, it RESETS it — <c>alter_job</c> refreshes the scheduler's job list and every crash row's backoff
    /// is recomputed from that instant (the un-re-armed sibling crash row moved too), and the re-arm overwrites
    /// the <c>-infinity</c> so the next hourly read would call the job healthy before it had run. A re-arm on
    /// such a row is therefore three untrue messages and a later retry, which is why the first sighting of
    /// one is NOT re-armed and NOT paged: it is logged at Information and remembered as
    /// <c>AwaitingSchedulerRetry</c>. If the same job is still on the arm an hour later — the scheduler's own
    /// retry has not cleared it, because the jittered backoff fell just past the check cadence or because the
    /// job crashed AGAIN and its backoff grew by another retry period — it escalates: one Critical page naming a crash the operator
    /// should read the PostgreSQL log for, no re-arm, and the cooldown re-fires of the escalated state. A job
    /// that clears while awaiting the retry is dropped silently, since nothing was paged for it to recover
    /// from. Stores below 2.26.4, and stores whose version could not be read, keep every #1581 semantic
    /// exactly — an unknown version is treated as old, because on an old store the re-arm is the rescue.</para>
    /// </summary>
    internal async Task ApplyPolicyJobsStuckAsync(
        StorePolicyJobHealth reading,
        Func<long, Task<bool>> rearmAsync,
        CancellationToken cancellationToken)
    {
        if (reading is null)
        {
            throw new ArgumentNullException(nameof(reading));
        }

        var census = PolicyJobCensus.Of(reading);

        if (!_settings.AlertsEnabled)
        {
            /* #3756: the summary is unconditional, and "alerts are off" is the one thing it has to say
               differently — a pass that read twelve jobs and deliberately judged none of them must not read
               like a pass that judged twelve and found nothing wrong. */
            LogPolicyJobSummary(census, rearmed: 0, fired: 0, alertsEnabled: false);
            return;
        }

        var now = _utcNow();
        var stillStuck = new HashSet<string>(StringComparer.Ordinal);
        var staleRollups = new HashSet<string>(StringComparer.Ordinal);
        var rearmed = 0;
        var fired = 0;

        foreach (var job in reading.Stuck)
        {
            var key = job.JobId.ToString(CultureInfo.InvariantCulture);

            /* #8302: a daily rollup behind its source rides the same reading but is not a stuck job. Its refresh job is
               neither hung nor crashed, so a re-arm would run a job that is not stuck and the "re-hung" escalation would
               call a healthy job a product bug. It gets its own Warning, its own text, and a resolution when it catches
               up, and it never enters the stuck-job machine's state. */
            if (job.Arm == StuckPolicyJobArm.DailyRollupStale)
            {
                staleRollups.Add(key);
                if (await ApplyStaleDailyRollupAsync(job, key, now, cancellationToken))
                {
                    fired++;
                }

                continue;
            }

            stillStuck.Add(key);

            /* A family this vocabulary has no sentence for is NOT paged under another family's name (#3816).
               Unreachable from StuckPolicyJobsSql as written — every proc name it admits bands — so reaching
               this is a widening that outran the band table, which is a product defect and says so. Skipping
               is the conservative half of that: an operator who gets "Retention Job Stuck" about a reorder
               policy has been told something false, and a WARNING in the log about an unbanded job is
               findable and harmless. The census still counts it. */
            if (job.Family == TimescaleSupport.StorePolicyJobFamily.Other)
            {
                _logger?.LogWarning(
                    "TimescaleDB policy job {JobId}{Relation} was flagged as stuck ({Reason}) but its family is not one this service has alert text for — not re-armed, not alerted. The detection was widened past the band table; report it (#3816)",
                    key,
                    string.IsNullOrEmpty(job.HypertableName) ? "" : " on " + job.HypertableName,
                    job.Reason);
                continue;
            }

            var band = PolicyJobBand.For(job.Family);
            var label = string.IsNullOrEmpty(job.HypertableName)
                ? $"{band.Noun} {key}"
                : $"{band.Noun} {key} on {job.HypertableName}";

            /* THE SECOND GATE (#3816, guarding #1680/#1877). TimescaleSupport.ClassifyStuckPolicyJobs already
               dropped every HELD row, so this cannot fire today — and it is here because the action on the
               other side of it is DESTRUCTIVE. A held retention policy is paused on purpose until its tier's
               consumers cover it, its short consumer does not hold that history, and alter_job(next_start => now())
               on one drops exactly the chunks the coverage gate exists to protect. A regression upstream of
               here — a reader that stops projecting j.scheduled, an upstream view that starts reporting a real
               next_start for a paused job — must not be able to reach a re-arm. It gets a WARNING naming the
               job instead. */
            if (!job.Scheduled)
            {
                /* #4299: one of the three raw retention jobs (TimescaleSupport.RawRelations) is
                   permanently unscheduled by DESIGN, not by the #1680/#1877 coverage gate — its verdict
                   lives in config->>'darling_armed', not in j.scheduled, so reaching here for one of them
                   every hourly pass is expected, not a detector defect. */
                if (!string.IsNullOrEmpty(job.HypertableName) && TimescaleSupport.RawRelations.Contains(job.HypertableName))
                {
                    _logger?.LogDebug(
                        "TimescaleDB {Label} was reported as stuck while NOT scheduled — this is one of the three raw retention jobs, permanently unscheduled by design (#4299), not a #1680/#1877 coverage hold. Nothing re-armed, nothing alerted; no action needed",
                        label);
                    continue;
                }

                _logger?.LogWarning(
                    "TimescaleDB {Label} was reported as stuck while NOT scheduled — a paused policy is a HELD one, not an abandoned job, and re-arming it would drop history the #1680/#1877 coverage gate is protecting. Nothing re-armed, nothing alerted; this is a detector defect worth reporting (#3816)",
                    label);
                continue;
            }

            if (!_policyJobFirstPassDone && !_policyJobState.ContainsKey(key))
            {
                await SeedStandingPolicyJobAsync(band, job.Family, key, cancellationToken);
            }

            if (!_policyJobState.TryGetValue(key, out var episode))
            {
                if (job.SchedulerRetries)
                {
                    /* #3591 (and the #3629 measurement behind it): a crash-backoff row on a TimescaleDB whose
                       scheduler re-runs it by itself. Re-arming would RESET that backoff rather than shorten
                       it and would erase the evidence; paging would narrate a self-recovering condition as a
                       rescue. Remember it, say so in the log, and give the scheduler one check cadence.
                       Inherited UNCHANGED by every family #3816 added, and that is the point: the scheduler's
                       crash arm is proc-agnostic, so the argument that made this right for compression is the
                       same argument for a refresh or a retention job. */
                    _policyJobState[key] = new PolicyJobEpisode(PolicyJobHealth.AwaitingSchedulerRetry, job.Family);
                    _logger?.LogInformation(
                        "TimescaleDB {Label} read {Reason}; the scheduler re-runs a crashed job by itself max(5 minutes, retry_period x consecutive_crashes) after its last job-list reload (about fifteen minutes on this service's retry period), and a re-arm would restart that wait rather than shorten it — not re-armed, not alerted; escalates if still there next check (#3591, #8302)",
                        label, job.Reason);
                    continue;
                }

                /* First detection this episode: re-arm ONCE, then alert on the outcome. */
                bool jobWasRearmed = await rearmAsync(job.JobId);
                _lastPolicyJobAlert[key] = now;
                fired++;
                if (jobWasRearmed)
                {
                    rearmed++;
                    _policyJobState[key] = new PolicyJobEpisode(PolicyJobHealth.ReArmed, job.Family);
                    await FireAsync(
                        StoreKey(band.KeyPrefix + key), _storeLabel, band.Metric,
                        job.Reason, "running on schedule",
                        detail: $"TimescaleDB {label} was stuck ({job.Reason}) and has been automatically re-armed " +
                            $"(alter_job next_start => now). {band.Consequence} If it re-hangs the service will " +
                            "escalate and stop auto-re-arming. Investigate the TimescaleDB background-worker health. " +
                            "(A next_start of -infinity is permanent only below TimescaleDB 2.26.4; from 2.26.4 on, upstream " +
                            "the scheduler recovers it by itself and the service leaves such rows to it. If this store " +
                            "is on 2.26.4 or later, its extension version could not be read on this pass.)",
                        severity: band.Severity,
                        shortMessage: $"{label} was stuck, auto-re-armed",
                        /* #1881: job.Reason is elapsed minutes when a run HUNG and a scheduler state with no
                           duration at all when next_start is -infinity, so the stored number meant minutes on
                           some rows and nothing on others. The minutes stay in the reason text and the detail,
                           where the unit is spelled out. Threshold is the phrase "running on schedule". */
                        numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                        cancellationToken,
                        context: new AlertContext { PolicyJobStep = AlertContextSerializer.PolicyJobStepReArmed });
                }
                else
                {
                    /* The re-arm failed — usually the store login does not own the job. Treat as escalated so we
                       never loop alter_job on it, and page: a human must re-arm it (or grant ownership). */
                    _policyJobState[key] = new PolicyJobEpisode(PolicyJobHealth.Escalated, job.Family);
                    var delivery = await FireAsync(
                        StoreKey(band.KeyPrefix + key), _storeLabel, band.Metric,
                        job.Reason, "running on schedule",
                        detail: $"TimescaleDB {label} is stuck ({job.Reason}) and the service could NOT re-arm it. " +
                            "The alter_job call failed, usually because the store login does not own the job. " +
                            $"{band.Stalled} Re-arm it manually as the store owner " +
                            "(SELECT alter_job(<job_id>, next_start => now())), or grant ownership, then investigate why it hung.",
                        severity: band.Severity,
                        shortMessage: $"{label} stuck, auto-re-arm FAILED",
                        numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                        cancellationToken,
                        context: new AlertContext { PolicyJobStep = AlertContextSerializer.PolicyJobStepEscalated });
                    NoteStateSend(band.Metric, key, delivery);
                }
            }
            else if (episode.State == PolicyJobHealth.AwaitingSchedulerRetry)
            {
                /* #3591: an hour on and the scheduler's own retry has not cleared it. Either the jittered backoff
                   landed just past this check, or the job crashed AGAIN and its backoff grew by another retry period — both are worth a
                   human reading the PostgreSQL log, and neither is helped by alter_job (which would reset the
                   backoff once more). Escalate: page once now (#5493: a repeat only per connection_refire_minutes), never re-arm. */
                _policyJobState[key] = new PolicyJobEpisode(PolicyJobHealth.Escalated, job.Family);
                _lastPolicyJobAlert[key] = now;
                fired++;
                var delivery = await FireAsync(
                    StoreKey(band.KeyPrefix + key), _storeLabel, band.Metric,
                    job.Reason, "running on schedule",
                    detail: $"TimescaleDB {label} has sat in the scheduler's crash backoff ({job.Reason}) since at least the previous " +
                        "hourly check, and the scheduler has not re-run it. A crashed background worker means the " +
                        "PostgreSQL cluster crash-restarted, failed over, or the worker was killed mid-run. Read the PostgreSQL log " +
                        "around the job's last_run_started_at for the cause. The scheduler re-runs a crashed job " +
                        "max(5 minutes, retry_period x consecutive_crashes) after it last reloaded its job list, and every alter_job on " +
                        "the store reloads that list, so a job whose retry_period is an hour or more is pushed out again by each hourly " +
                        $"pass and never runs. Every job this service schedules carries a {TimescaleSupport.PolicyJobRetryPeriod} retry_period " +
                        "and converges onto it at startup; a job still on a longer one runs again after SELECT alter_job(<job_id>, " +
                        $"retry_period => INTERVAL '{TimescaleSupport.PolicyJobRetryPeriod}'). The service did NOT re-arm it: " +
                        $"alter_job(next_start => now()) against a job in crash backoff restarts the wait instead of shortening it. {band.Stalled}",
                    severity: band.Severity,
                    shortMessage: $"{label} still in crash backoff an hour on, escalated",
                    numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                    cancellationToken,
                    context: new AlertContext { PolicyJobStep = AlertContextSerializer.PolicyJobStepEscalated });
                NoteStateSend(band.Metric, key, delivery);
            }
            else if (episode.State == PolicyJobHealth.ReArmed)
            {
                /* Still stuck after last check's self-heal = a RE-HANG. Escalate and STOP re-arming (looping
                   alter_job on a job that re-hangs just churns — it is a product-bug signal for a human). */
                _policyJobState[key] = new PolicyJobEpisode(PolicyJobHealth.Escalated, job.Family);
                _lastPolicyJobAlert[key] = now;
                fired++;
                var delivery = await FireAsync(
                    StoreKey(band.KeyPrefix + key), _storeLabel, band.Metric,
                    job.Reason, "running on schedule",
                    detail: $"TimescaleDB {label} is STILL stuck ({job.Reason}) after an automatic re-arm last cycle. It " +
                        "re-hung, so the service has STOPPED auto-re-arming it. This is a product-bug signal: the background " +
                        $"worker behind this policy is not making progress. {band.Stalled} Investigate the " +
                        "PostgreSQL/TimescaleDB logs and the background-worker settings.",
                    severity: band.Severity,
                    shortMessage: $"{label} re-hung after self-heal, escalated",
                    numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                    cancellationToken,
                    context: new AlertContext { PolicyJobStep = AlertContextSerializer.PolicyJobStepEscalated });
                NoteStateSend(band.Metric, key, delivery);
            }
            else
            {
                /* Already escalated: never re-arm again. #5493: the page for the escalation was the alert for this
                   occurrence, so a job that stays stuck is not paged again per cooldown; it repeats only per
                   connection_refire_minutes, or to send again an alert no channel took (#4795). */
                var decision = DecideStateAlert(_lastPolicyJobAlert, key, band.Metric, key, now, out var refire);
                if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
                {
                    _lastPolicyJobAlert[key] = now;
                    fired++;
                    var delivery = await FireAsync(
                        StoreKey(band.KeyPrefix + key), _storeLabel, band.Metric,
                        job.Reason, "running on schedule",
                        detail: StateRepeatNote(decision, refire) + $"TimescaleDB {label} remains stuck ({job.Reason}) after escalation. {band.Stalled} " +
                            "Manual intervention is required; the service will not auto-re-arm it.",
                        severity: band.Severity,
                        shortMessage: $"{label} still stuck after escalation",
                        numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                        cancellationToken,
                        context: new AlertContext { PolicyJobStep = AlertContextSerializer.PolicyJobStepEscalated });
                    NoteStateSend(band.Metric, key, delivery);
                }
            }
        }

        await ResolveCaughtUpDailyRollupsAsync(staleRollups, cancellationToken);
        await CloseEndedStaleRollupEpisodesAsync(reading, staleRollups, cancellationToken);
        await CloseEndedPolicyJobEpisodesAsync(reading, stillStuck, cancellationToken);

        /* Recovery: any job we were tracking that is no longer stuck has recovered — drop its state and write
           one resolution row (the sibling conditions' edge shape). ToList() so the removal does not mutate the
           collection under enumeration. */
        foreach (var key in _policyJobState.Keys.ToList())
        {
            if (stillStuck.Contains(key))
            {
                continue;
            }

            _policyJobState.TryRemove(key, out var was);
            _lastPolicyJobAlert.TryRemove(key, out _);

            /* #3816: the resolution must be addressed to the metric name and key its FIRING used, so the
               episode remembers the family. Deriving the family from this pass's rows instead would be
               unanswerable in the one case that matters — the job is not in this pass's stuck list, which is
               why we are here at all — and a resolution under the wrong metric name resolves nothing and
               leaves the real alert row open. */
            var band = PolicyJobBand.For(was.Family);
            _stateRetries.Clear(StateRetryKey(band.Metric, key));
            if (was.State == PolicyJobHealth.AwaitingSchedulerRetry)
            {
                /* #3591: the scheduler's own retry cleared it and nothing was paged, so there is nothing to
                   resolve — a lone "Recovered" with no preceding alert would be the very message shape #3575
                   removed. The log carries the outcome instead. */
                _logger?.LogInformation(
                    "TimescaleDB {Noun} {JobId} is running on schedule again — the scheduler's own retry cleared its crash backoff; nothing was re-armed or alerted (#3591)",
                    band.Noun,
                    key);
                continue;
            }

            await RecordPolicyJobRecoveredAsync(band, key, cancellationToken);
        }

        _policyJobFirstPassDone = true;
        await ApplyPolicyJobFailuresAsync(reading.Jobs, now, cancellationToken);
        LogPolicyJobSummary(census, rearmed, fired, alertsEnabled: true);
    }

    /// <summary>
    /// The <c>total_failures</c> arm (#3816): a policy job whose failure count GREW since the previous hourly
    /// sample and whose last run reports <c>Failed</c>, fired at INFORMATION under
    /// <see cref="PolicyJobFailingMetric"/> with its family's text.
    ///
    /// <para><b>Both halves are required, and each alone is wrong.</b> A grown count alone fires on a job that
    /// failed once and then succeeded — a retry that worked is the scheduler doing its job. A
    /// <c>last_run_status = 'Failed'</c> alone re-fires hourly about ONE failure forever, because the column
    /// keeps saying Failed until the next run: it is a state, not an event. The conjunction reads "it failed
    /// again since we last looked, and it is still failing", which is the only form that is both an event and
    /// a condition.</para>
    ///
    /// <para><b>The first pass after a start establishes the baseline and cannot fire.</b>
    /// <c>total_failures</c> is cumulative since the job was created, so treating an absent baseline as 0
    /// would page about every failure in the store's history the first time the service looked. A
    /// non-measurement neither fires nor resolves — the checkpointer arm's <c>NoPrevious</c> discipline.</para>
    ///
    /// <para><b>A HELD policy is skipped here too.</b> Its counters are frozen because it is not being run, so
    /// it cannot produce a delta; and if one ever did, the sentence to say about it belongs to the hold, not
    /// to this arm.</para>
    ///
    /// <para><b>One known benign source (#5551).</b> The startup and hourly sweeps that drop a retired or reshaped
    /// continuous aggregate stop its jobs first, and TimescaleDB's scheduler ends a worker that is running at that
    /// moment, which records ONE failed run (<c>total_failures</c> + 1, last run Failed). When the drop goes ahead
    /// the job and its statistics are deleted with the aggregate and this arm never sees it. When the drop is
    /// skipped (the worker outlasted the sweep's cap) or fails, the job stays, scheduled again, and carries that
    /// failure until its next run succeeds, so this arm can report it once at INFORMATION.</para>
    ///
    /// <para>Event-shaped, so there is no standing state and no resolution row: what is reported is "N more
    /// failures since the previous sample", which is true when it is said and is not a condition that later
    /// clears. The alert cooldown still gates the re-fire, so a job failing every few minutes cannot outrun
    /// the channel.</para>
    /// </summary>
    private async Task ApplyPolicyJobFailuresAsync(
        IReadOnlyList<PolicyJobRunReading> jobs, DateTime now, CancellationToken cancellationToken)
    {
        /* #3464: the master switch, consulted before the first store write like every sibling apply — the
           baseline below is still advanced so re-enabling alerts does not replay a quiet hour as new failures. */
        if (!_settings.AlertsEnabled)
        {
            foreach (var job in jobs)
            {
                _policyJobFailureBaseline[job.JobId.ToString(CultureInfo.InvariantCulture)] = job.TotalFailures;
            }
            return;
        }

        foreach (var job in jobs)
        {
            var key = job.JobId.ToString(CultureInfo.InvariantCulture);
            var hadBaseline = _policyJobFailureBaseline.TryGetValue(key, out var previous);

            /* #4795: while this job's last alert reached no channel and its retry is not due yet, the baseline
               stays where the failed send put it back. A sweep that lands inside a retry delay longer than the
               hourly check would otherwise advance it, and the retry would find no new failures to report. A
               delivered alert (no pending retry) advances it exactly as before. */
            var retryWaiting = _policyJobRetryPending.ContainsKey(key)
                && !CooldownElapsed(_lastPolicyJobFailureAlert, key, now);
            if (!retryWaiting)
            {
                _policyJobFailureBaseline[key] = job.TotalFailures;
            }

            if (job.Held
                || !hadBaseline
                || job.TotalFailures <= previous
                || job.Family == TimescaleSupport.StorePolicyJobFamily.Other)
            {
                continue;
            }

            if (!string.Equals(job.LastRunStatus, "Failed", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            if (!CooldownElapsed(_lastPolicyJobFailureAlert, key, now))
            {
                continue;
            }

            _lastPolicyJobFailureAlert[key] = now;
            var band = PolicyJobBand.For(job.Family);
            var label = string.IsNullOrEmpty(job.RelationName)
                ? $"{band.Noun} {key}"
                : $"{band.Noun} {key} on {job.RelationName}";
            var grew = job.TotalFailures - previous;

            var delivery = await FireAsync(
                StoreKey(PolicyJobFailingKeyPrefix + key), _storeLabel, PolicyJobFailingMetric,
                $"{grew} new {(grew == 1 ? "failure" : "failures")}, {job.TotalFailures} total", "at least one new failure",
                detail: $"TimescaleDB {label} recorded {grew} more failed {(grew == 1 ? "run" : "runs")} since the previous hourly sample " +
                    $"({job.TotalFailures} failures total since the policy was created) and its last run reports Failed. " +
                    $"{band.Consequence} The job is still SCHEDULED: the scheduler is running it and it is failing, " +
                    "which is why neither the dead-job arm (next_start = -infinity) nor the cadence check (which " +
                    "reads only SUCCESSFUL runs, so it gets quieter as a job gets sicker) reports it. The cause is in the " +
                    "PostgreSQL log around the job's last_run_started_at; the counter series is collect.store_metrics " +
                    "(object_kind = 'background_job', total_failures). Information rather than a page: a job that fails " +
                    "and retries is alive, and a job the scheduler gives up on arrives under its family's own stuck alert.",
                /* No severity override: the DECLARED INFO arm in AlertSeverity.ForMetric decides, the
                   #3443/#3783 idiom. The value IS a measurement — how many more failures — so unlike the
                   stuck family this metric is deliberately not state-only. */
                severity: null,
                shortMessage: $"{label} failed {grew} more {(grew == 1 ? "time" : "times")} since the last sample",
                numericCurrentValue: grew,
                numericThresholdValue: 1,
                cancellationToken);
            if (AfterSelfFire(PolicyJobFailingMetric, _lastPolicyJobFailureAlert, key, now, SharedCooldown, delivery))
            {
                /* #4795: the failure count was taken as the baseline before the send. Put it back, so the retry
                   still sees these failures as new, and mark the retry pending so a sweep before it is due
                   leaves the baseline alone (above). */
                _policyJobFailureBaseline[key] = previous;
                _policyJobRetryPending[key] = true;
            }
            else
            {
                _policyJobRetryPending.TryRemove(key, out _);
            }
        }
    }

    /// <summary>
    /// The one unconditional INFORMATION line every store policy-job evaluation writes (#3816, #3756's
    /// discipline): what was read, per family, and what happened to it.
    ///
    /// <para><b>Why unconditional.</b> Before this, a healthy pass of this check was indistinguishable from a
    /// pass that never ran — the only evidence it produced was an alert, so "no alert" meant either "nothing
    /// is wrong" or "the connection open threw, was swallowed at Debug, and nothing has been checked for
    /// days". #3815's re-probe and #3812's retention re-evaluation each write their own line on this same
    /// tick for exactly that reason; this is its third tenant saying so too.</para>
    ///
    /// <para><b>HELD is reported and never acted on</b>, which is the number that makes the coverage gate
    /// legible on a healthy store: a reader who sees "retention 5, 4 held" knows the gate is holding four
    /// tiers and that nothing in this pass touched them.</para>
    ///
    /// <para><paramref name="fired"/> counts fires ATTEMPTED, not delivered — the mute check and the
    /// per-metric cooldown live downstream inside <c>FireAsync</c>, and a muted alert is still recorded. It is
    /// the count that says what this pass DECIDED, which is what a reader comparing it to the dead/held
    /// numbers wants.</para>
    /// </summary>
    private void LogPolicyJobSummary(PolicyJobCensus census, int rearmed, int fired, bool alertsEnabled)
        => _logger?.LogInformation(
            "Store job health: {Jobs} jobs read (compression {Compression}, refresh {Refresh}, retention {Retention}{Other}), {Dead} dead, {Hung} stuck, {Stale} stale, {Held} held, {Rearmed} re-armed, {Fired} alerted{Disabled} (#3816)",
            census.Total,
            census.Compression,
            census.Refresh,
            census.Retention,
            census.Other == 0 ? "" : ", other " + census.Other.ToString(CultureInfo.InvariantCulture),
            census.Dead,
            census.Hung,
            census.Stale,
            census.Held,
            rearmed,
            fired,
            alertsEnabled ? "" : " — alerts are DISABLED, so nothing was judged this pass");

    /// <summary>
    /// What one pass of <c>TimescaleSupport.StuckPolicyJobsSql</c> read, per family, and what the classifier
    /// made of it (#3816) — the summary line's whole content.
    ///
    /// <para>Counted from the pass's OWN census rows rather than from the stuck list, so the two numbers a
    /// reader compares ("12 read, 1 dead") come from one statement and one instant.
    /// <see cref="Dead"/> and <see cref="Hung"/> come from the stuck list's ARM, because which arm fired is
    /// the classifier's answer and not a column: the same <c>-infinity</c> row is a dead job or a run-instant
    /// edge depending on a second read five seconds later, and only the reader knows which.</para>
    /// </summary>
    internal readonly record struct PolicyJobCensus(
        int Total, int Compression, int Refresh, int Retention, int Other, int Held, int Dead, int Hung, int Stale)
    {
        /// <summary>Counts one pass. A reading with no census rows (the read failed) counts zeroes, which is
        /// how the summary line says "nothing was read" rather than "a store with no jobs".</summary>
        internal static PolicyJobCensus Of(StorePolicyJobHealth reading)
        {
            var jobs = reading.Jobs ?? Array.Empty<PolicyJobRunReading>();
            var stuck = reading.Stuck ?? Array.Empty<StuckPolicyJob>();

            return new PolicyJobCensus(
                jobs.Count,
                jobs.Count(j => j.Family == TimescaleSupport.StorePolicyJobFamily.Compression),
                jobs.Count(j => j.Family == TimescaleSupport.StorePolicyJobFamily.Refresh),
                jobs.Count(j => j.Family == TimescaleSupport.StorePolicyJobFamily.Retention),
                jobs.Count(j => j.Family == TimescaleSupport.StorePolicyJobFamily.Other),
                jobs.Count(j => j.Held),
                stuck.Count(j => j.Arm == StuckPolicyJobArm.NextStartNegativeInfinity),
                stuck.Count(j => j.Arm == StuckPolicyJobArm.RunningPastBound),
                /* #8302: a stale daily rollup is neither dead nor hung; counted so a pass that reports one never logs "0 dead, 0 stuck" alone. */
                stuck.Count(j => j.Arm == StuckPolicyJobArm.DailyRollupStale));
        }
    }

    /// <summary>Which state a policy job's episode is in, and the family it fired under (#3816). The family
    /// is remembered because the RECOVERY has to address the metric name and key the firing used, and by then
    /// the job is (by definition) absent from the pass's rows.</summary>
    private readonly record struct PolicyJobEpisode(
        PolicyJobHealth State, TimescaleSupport.StorePolicyJobFamily Family);

    /// <summary>
    /// One family's band (#3816): the persisted metric identity it fires under, its key prefix and resolution
    /// title, its severity, the noun its label is built from, and the two sentences that say what a stall of
    /// THIS family costs.
    ///
    /// <para><b>Why severity differs by family, stated as the choice it is.</b></para>
    /// <list type="bullet">
    /// <item><b>Refresh — CRITICAL, and the worst of the three.</b> The rollup stops advancing, so every
    /// reader of that view is served silently STALE answers (the only one of the three whose consequence is a
    /// wrong answer rather than a cost), the raw tier it summarizes keeps filling, and #1680/#1877's coverage
    /// gate then holds that tier's retention. One dead job, three consequences, and the one an operator meets
    /// first is a retention hold whose named remedy (<c>--backfill-rollups</c>) fixes the symptom and leaves
    /// the cause running.</item>
    /// <item><b>Compression — CRITICAL, unchanged.</b> #1581's judgement byte for byte: an uncompressed
    /// archival tier grows without bound until the disk fills and collection stops for the whole fleet.</item>
    /// <item><b>Retention — WARNING.</b> The store keeps history it was told to drop. That is disk and
    /// nothing else: no reader gets a wrong answer, nothing is lost, and it is the SLOWEST growth of the
    /// three because the tier it stops draining is the compressed one. It is a this-week fact, not a tonight
    /// fact. It does not escalate to Critical by persisting either — an unhealed retention stall does not
    /// become more urgent, it becomes disk, and <see cref="DiskPressureMetric"/> owns that and pages for
    /// it.</item>
    /// </list>
    /// </summary>
    private readonly record struct PolicyJobBand(
        string Metric,
        string RecoveredMetric,
        string KeyPrefix,
        AlertSeverityLevel Severity,
        string Noun,
        string Consequence,
        string Stalled)
    {
        internal static PolicyJobBand For(TimescaleSupport.StorePolicyJobFamily family) => family switch
        {
            TimescaleSupport.StorePolicyJobFamily.Refresh => new PolicyJobBand(
                RefreshJobStuckMetric,
                RefreshJobRecoveredMetric,
                RefreshKeyPrefix,
                AlertSeverityLevel.Critical,
                "refresh job",
                "A rollup has stopped materializing, so every reader of that view is served silently stale " +
                "answers, the raw tier it summarizes keeps filling, and the coverage gate will " +
                "HOLD that tier's retention policy for as long as the rollup is short. The retention hold an " +
                "operator sees first is this job's SYMPTOM, and --backfill-rollups clears the symptom while " +
                "leaving this cause in place to do it again.",
                "The rollup stays where it stopped until the refresh runs."),

            TimescaleSupport.StorePolicyJobFamily.Retention => new PolicyJobBand(
                RetentionJobStuckMetric,
                RetentionJobRecoveredMetric,
                RetentionKeyPrefix,
                AlertSeverityLevel.Warning,
                "retention job",
                "The archival tier is stalled: this policy is ARMED and the scheduler has stopped running it, " +
                "so the tier keeps every chunk it was configured to drop and grows for as long as that lasts. " +
                "This is NOT the Retention Held condition: that one is a policy the rollup-coverage " +
                "gate paused on purpose, which reports scheduled = false and clears with a backfill. This one " +
                "is scheduled and abandoned, and no backfill affects it.",
                "The tier drops nothing until the job runs."),

            /* Compression is the default arm deliberately: it is #1581's family, its text and severity are
               unchanged, and a family added to the enum later that reached here would at worst wear the
               oldest and most conservative of the three sentences. StorePolicyJobFamily.Other never reaches
               this method — both call sites skip it with a WARNING rather than page under a name that does
               not fit. */
            _ => new PolicyJobBand(
                CompressionJobMetric,
                "Compression Job Recovered",
                CompressionKeyPrefix,
                AlertSeverityLevel.Critical,
                "compression job",
                "A stuck compression policy halts the store's archival tier, so uncompressed data grows " +
                "without bound until the disk fills and collection stops for the WHOLE fleet, and a headless " +
                "service has no dashboard to warn you.",
                "Compression stays halted for this relation until the job runs."),
        };
    }

    /// <summary>Drops all edge state for a server removed from the monitored set (reconcile), so a later
    /// re-add starts fresh at the Unknown baseline rather than inheriting a stale connection/active flag.
    /// Collection-stopped starts watching the server afresh too (#4757): the next pass judges it from that
    /// pass, not from the service start or from the <c>collection_log</c> rows the server kept while it was
    /// out of the set.</summary>
    public void Forget(int serverId)
    {
        /* #4795: first, so a store-alert sweep that was reading for this server and resumes from here on finds
           itself out of date before it can claim a group's authority again, or send and stamp the state dropped
           below. */
        _generations.AddOrUpdate(serverId, 1, (_, generation) => generation + 1);

        var key = Key(serverId);
        _activeCollectionStopped.TryRemove(key, out _);
        _lastCollectionStoppedAlert.TryRemove(key, out _);
        _activeCaptureDown.TryRemove(key, out _);
        _lastCaptureDownAlert.TryRemove(key, out _);
        _lastCaptureDownList.TryRemove(key, out _);
        _activeAgentDown.TryRemove(key, out _);
        _lastAgentDownAlert.TryRemove(key, out _);
        _activeAgentAlertGaps.TryRemove(key, out _);
        _lastAgentAlertGapAlert.TryRemove(key, out _);
        _activeIdentityCapacity.TryRemove(key, out _);
        _lastIdentityCapacityAlert.TryRemove(key, out _);
        ForgetReportFailures(key);
        _stateRetries.Clear(StateRetryKey(IdentityCapacityMetric, key));
        _stateRetries.Clear(StateRetryKey(CaptureDownMetric, key));
        _stateRetries.Clear(StateRetryKey(AgentDownMetric, key));
        _stateRetries.Clear(StateRetryKey(AgentAlertSetupMetric, key));
        foreach (var protectionMetric in new[] { BackupOverdueMetric, LogBackupOverdueMetric, CheckDbOverdueMetric })
        {
            var protectionKey = StateRetryKey(protectionMetric, key);
            _activeDatabaseProtection.TryRemove(protectionKey, out _);
            _lastDatabaseProtectionAlert.TryRemove(protectionKey, out _);
            _stateRetries.Clear(protectionKey);
        }
        _connectionState.TryRemove(key, out _);
        _hasBeenOnline.TryRemove(key, out _);
        _collectionWatchStart[key] = Unstamped;

        /* #4795: the pending retry of a "Server Unreachable" that no channel delivered belongs to the connection
           state dropped above. Left behind, a re-add that is still down would pass its silent first pass and then
           be paged on the second, as "the previous alert reached no channel", for an outage the removed server had. */
        _connectionRetries.Clear(key);
        _collectionStoppedRetries.Clear(key);

        /* #4795: and so does its re-fire clock, the stamp of the last down alert delivered. Left behind, a re-add
           that is still down would find a down alert on record for an outage the removed server had, and the clock
           would hold back the announcement re-fire makes when it finds none. */
        _lastConnectionDownAlertUtc.TryRemove(key, out _);

        /* AG state is keyed by the AG GRAIN, not by server (#1696), so there is deliberately nothing here to
           drop: an Availability Group outlives any one of its monitored nodes, and another node may still be
           watching it. Dropping the edge state on removal would re-baseline a group that is still monitored
           and silently swallow the next failover. The same goes for the AG retries (#4795): they are keyed by
           metric and grain, so they are part of that state and stay with it.

           What DOES belong to the departing server is its claim to judge an AG. Releasing it lets a
           surviving node take over on its next sweep; the edge state it inherits is the same state, so the
           handover neither re-baselines nor double-fires. If the removed server was the group's only
           monitor, the state simply goes quiet — no snapshots arrive, so nothing fires. */
        foreach (var entry in _agAuthority)
        {
            if (entry.Value.ServerId == serverId)
            {
                _agAuthority.TryRemove(entry.Key, out _);
            }
        }

        /* #12342: the same release for a distributed AG this server judged; the link state stays, as the AG state does. */
        foreach (var entry in _dagAuthority)
        {
            if (entry.Value.ServerId == serverId)
            {
                _dagAuthority.TryRemove(entry.Key, out _);
            }
        }
    }

    /// <summary>How many times the server has been forgotten (#4795). The store-alert sweep captures it before its
    /// first read and passes it to <see cref="ApplyCollectionStoppedAsync"/>, <see cref="ApplyCaptureDownAsync"/>,
    /// <see cref="ApplyAgentNotRunningAsync"/>, <see cref="ApplyAgReplicaHealthAsync"/> and
    /// <see cref="ApplyAgDatabaseHealthAsync"/>, so a sweep that was reading when its server was removed neither
    /// claims a group nor delivers for it, and leaves no state behind for a later add of the same server.</summary>
    public int GenerationOf(int serverId) => _generations.TryGetValue(serverId, out var generation) ? generation : 0;

    /// <summary>True when the sweep was started for an earlier generation of this server than the current one
    /// (#4795). No generation given means no sweep to tell apart, which is every caller before this existed.</summary>
    private bool IsStaleSweep(int serverId, int? sweepGeneration) =>
        sweepGeneration.HasValue && sweepGeneration.Value != GenerationOf(serverId);

    /* ---------------- store reads ---------------- */

    /* #3854: the name each of these reads is given AT THE SEAM is the same one its condition's catch arm
       records a failure under, taken from one constant rather than spelled twice — so a read cannot carry
       one name into the retry count and a different one into the failure count, which is the two-spellings
       hazard AlertReadFailureSurfaceTests pins for the per-server bucket. The granularity is the CATCH
       arm's, not the method's: the agent condition issues two reads inside one try and the AG condition
       two, so each pair shares its condition's name exactly as its failures already do. */

    /// <summary>The counter's name for the collection-stopped condition's read (#3013's spelling).</summary>
    internal const string CollectionSignalsReadName = "collection-health self-alert";

    /// <summary>The counter's name for the capture-down condition's read.</summary>
    internal const string MissingCaptureSessionsReadName = "capture-down self-alert";
    internal const string CaptureDownEngineReadName = "capture-down engine facts";

    /// <summary>
    /// The counter's name for the agent-not-running condition's TWO reads — the latest status and the
    /// ever-seen-running capability probe share it because they share one catch arm and one condition.
    /// </summary>
    internal const string AgentStatusReadName = "agent-not-running self-alert";

    /// <summary>
    /// The counter's name for the Availability-Group condition's TWO reads, on the same reasoning: the
    /// replica grain and the database grain are separately freshness-gated but failure-isolated together.
    /// </summary>
    internal const string AgStateReadName = "Availability-Group self-alert";

    /// <summary>The counter's name for the Raw Purge Over Horizon condition's last-purge-record read (#4391).</summary>
    internal const string RawPurgeOverHorizonReadName = "raw purge over horizon self-alert";

    /// <summary>
    /// One round trip for the collection-stopped signals: the newest SUCCESS/SKIPPED time across all of the
    /// server's collectors (a SKIPPED is a healthy no-op, matching the viewer's GetCollectionHealthAsync),
    /// plus — over the most recent <paramref name="recentWindow"/> logged runs — the run count and the
    /// success count (feeding the consecutive-failure fast path). Static + parameterized so the gated live
    /// test can seed rows and assert the raw signals directly.
    ///
    /// <para><b>#3496: the recent-N subqueries order by <c>collection_time DESC, log_id DESC</c>, and the
    /// time column must stay FIRST.</b> <c>collection_log</c> is a TimescaleDB hypertable partitioned on
    /// <c>collection_time</c> and carries no index on <c>log_id</c>, so <c>ORDER BY log_id DESC</c> had
    /// exactly one legal plan: append EVERY chunk — decompressing the columnar history — into a top-N sort.
    /// Measured live once the retention horizon filled: ~389,000 rows decompressed and heapsorted across
    /// all 32 chunks to return ten, twice per statement (the status twin repeats the shape), every alert
    /// pass, every 30 seconds, per server. The statement carried its own control: the
    /// <c>MAX(collection_time)</c> arm below — same table, same <c>server_id</c> predicate — resolved in
    /// 0.097 ms, because its sort key is chunk-orderable: ChunkAppend stopped at the newest chunk and 30 of
    /// 32 chunks reported "never executed". Ordering the recent-N arms by the partition column buys the
    /// same early stop, and the property is HORIZON-INDEPENDENT — ChunkAppend stops at the newest chunks no
    /// matter how many chunks the retention horizon accumulates, so a future horizon extension cannot
    /// regress this read back over its deadline. The semantics are identical: a server's <c>log_id</c>
    /// order and its <c>collection_time</c> order agree (<c>CollectionIdGenerator</c> is a
    /// process-monotonic counter re-seeded FORWARD from the clock across restarts), and <c>log_id</c>
    /// stays in the ORDER BY as the deterministic tiebreak within one collection instant. The MAX arm is
    /// deliberately untouched — it is the measured control, and its one residual (a server whose newest
    /// qualifying row is ancient walks deeper before stopping) is the rare case and the right cost to pay
    /// exactly then. This read's growth toward the 90-day retention steady state is what ate the alert
    /// pass's 10 s command deadline margin — a deadline derived from a 1,744.9 ms measured worst case
    /// (<see cref="DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds"/>): the warm mean sat near
    /// 221 ms while the cold/contended excursions clocked 12.0–12.1 s and were swallowed as
    /// <c>instance_read_failures</c>.</para>
    /// </summary>
    internal Task<(DateTime? LastSuccessUtc, int RecentRunCount, int RecentSuccessCount)> ReadCollectionSignalsAsync(
        NpgsqlDataSource postgres, int serverId, int recentWindow, CancellationToken cancellationToken)
        => ReadWithOneRetryAsync(
            token => ReadCollectionSignalsCoreAsync(postgres, serverId, recentWindow, token),
            serverId, CollectionSignalsReadName, cancellationToken);

    /// <summary>The read itself, byte-identical to what shipped before #3854 routed it through the seam.</summary>
    private static async Task<(DateTime? LastSuccessUtc, int RecentRunCount, int RecentSuccessCount)> ReadCollectionSignalsCoreAsync(
        NpgsqlDataSource postgres, int serverId, int recentWindow, CancellationToken cancellationToken)
    {
        await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.SelfAlert, cancellationToken);
        using var command = new NpgsqlCommand($@"
SELECT
    (SELECT MAX(collection_time)
     FROM collection_log
     WHERE server_id = $1
     AND   {CollectionCycleRow.NotCycleRowSql}
     AND   status IN ('SUCCESS', 'SKIPPED'))                                        AS last_success,
    (SELECT COUNT(*)
     FROM (SELECT log_id FROM collection_log WHERE server_id = $1 AND {CollectionCycleRow.NotCycleRowSql} ORDER BY collection_time DESC, log_id DESC LIMIT $2) r) AS recent_runs,
    (SELECT COUNT(*)
     FROM (SELECT status FROM collection_log WHERE server_id = $1 AND {CollectionCycleRow.NotCycleRowSql} ORDER BY collection_time DESC, log_id DESC LIMIT $2) r
     WHERE r.status IN ('SUCCESS', 'SKIPPED'))                                       AS recent_success", connection) { CommandTimeout = DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds };
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(recentWindow);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return (null, 0, 0);
        }

        DateTime? lastSuccess = reader.IsDBNull(0)
            ? null
            : DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc);
        int recentRuns = reader.IsDBNull(1) ? 0 : Convert.ToInt32(reader.GetValue(1), CultureInfo.InvariantCulture);
        int recentSuccess = reader.IsDBNull(2) ? 0 : Convert.ToInt32(reader.GetValue(2), CultureInfo.InvariantCulture);
        return (lastSuccess, recentRuns, recentSuccess);
    }

    /// <summary>The shipped capture-down statement, a constant so the #3597 pins and the gated plan test read
    /// the text the method executes rather than a copy of it.</summary>
    internal const string MissingCaptureSessionsSql = @"
SELECT x.collector_name
FROM
(
    (SELECT cl.collector_name, cl.status
     FROM collection_log AS cl
     WHERE cl.server_id = $1
     AND   cl.collector_name = 'deadlocks'
     ORDER BY cl.collection_time DESC
     LIMIT 1)
    UNION ALL
    (SELECT cl.collector_name, cl.status
     FROM collection_log AS cl
     WHERE cl.server_id = $1
     AND   cl.collector_name = 'blocked_process_report'
     ORDER BY cl.collection_time DESC
     LIMIT 1)
    UNION ALL
    (SELECT cl.collector_name, cl.status
     FROM collection_log AS cl
     WHERE cl.server_id = $1
     AND   cl.collector_name = 'attention'
     ORDER BY cl.collection_time DESC
     LIMIT 1)
) AS x
WHERE x.status = 'SESSION_MISSING'
ORDER BY x.collector_name";

    /// <summary>
    /// The blocking/deadlock XE collectors whose LATEST run logged <c>SESSION_MISSING</c> — the session is
    /// absent and couldn't be created, so capture is non-functional even though the tolerant reader "succeeds"
    /// with zero rows. The Darling twin of the Dashboard's <c>GetMissingCaptureSessionsAsync</c>, on Darling's
    /// collector names. Returns the friendly capture names ("Blocking" / "Deadlock").
    ///
    /// <para><b>#3597: one chunk-orderable <c>LIMIT 1</c> per collector, not a window function over the
    /// server's whole history.</b> This read shipped as <c>ROW_NUMBER() OVER (PARTITION BY collector_name
    /// ORDER BY log_id DESC)</c> over every <c>collection_log</c> row the server had for the two collectors —
    /// the #3496 shape, which that fix named and deliberately left: a window function cannot early-stop by
    /// reordering alone. <c>collection_log</c> is a hypertable partitioned on <c>collection_time</c> with no
    /// index on <c>log_id</c>, so the window had exactly one legal plan: decompress EVERY chunk in the
    /// retention horizon for the server, Merge Append them, and number 100 K rows to keep two. Measured on a
    /// rig with 60 days of one server's log across 61 chunks (59 compressed): 9,573 buffers and every chunk
    /// executed, per alert pass, every 30 seconds, per server — the largest read on the pass by two to three
    /// orders of magnitude, and one of the issue's four sites that died at the 10 s deadline while the
    /// interval-hourly refresh starved the store for I/O. The same question asked per collector as
    /// <c>ORDER BY collection_time DESC LIMIT 1</c> lets ChunkAppend order the chunks newest-first and stop
    /// at the first row: 14 buffers, the newest chunk only, 120 of 122 chunk scans never executed — and the
    /// property is horizon-independent, so a longer retention cannot regress it. (#6042: "horizon-independent"
    /// holds only when the collector HAS rows. A collector with no rows for the server, as all three are on a
    /// PostgreSQL target, gives ChunkAppend nothing to stop at, so each arm probes every chunk. The service
    /// therefore never runs this read for a PostgreSQL target.) Two literal arms rather than
    /// a LATERAL over a VALUES list because the collector names are a closed set the alert owns, and a plan
    /// with a literal predicate is the one the gated test can pin.</para>
    ///
    /// <para><b>Why no <c>log_id</c> tiebreak here, when #3496 kept one.</b> The recent-N read orders across ALL
    /// of a server's collectors, where many rows share a collection instant and the id decides among them.
    /// Each arm here is ONE collector on ONE server, and a collector logs one row per run, stamped
    /// <c>DateTime.UtcNow</c> at log time (<c>DarlingObservability.LogCollectionAsync</c>) — two runs of the
    /// same collector on the same server cannot share a microsecond, so there is nothing for a tiebreak to
    /// decide. What it would COST is measured: with <c>, log_id DESC</c> appended, the index on
    /// <c>(server_id, collection_time)</c> cannot serve the second key, and each arm top-N-heapsorts the
    /// server's whole newest chunk (1,158 buffers) instead of stopping at its first hit (5).</para>
    /// </summary>

    /// <summary>Test seam (#6042): replaces the capture-down store read so a pin can count calls.</summary>
    internal Func<NpgsqlDataSource, int, CancellationToken, Task<IReadOnlyList<string>>>? CaptureDownReadOverride { get; set; }

    internal Task<IReadOnlyList<string>> ReadMissingCaptureSessionsAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
        => ReadWithOneRetryAsync(
            token => ReadMissingCaptureSessionsCoreAsync(postgres, serverId, token),
            serverId, MissingCaptureSessionsReadName, cancellationToken);

    /// <summary>The read itself, byte-identical to what shipped before #3854 routed it through the seam.</summary>
    private static async Task<IReadOnlyList<string>> ReadMissingCaptureSessionsCoreAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        var missing = new List<string>();

        await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.SelfAlert, cancellationToken);
        using var command = new NpgsqlCommand(MissingCaptureSessionsSql, connection) { CommandTimeout = DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds };
        command.Parameters.AddWithValue(serverId);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var collectorName = reader.GetString(0);
            missing.Add(collectorName switch
            {
                "deadlocks" => "Deadlock",
                "attention" => "Client timeouts",
                _ => "Blocking",
            });
        }

        return missing;
    }

    /// <summary>
    /// Has SQL Agent EVER been observed running on this server, across the retained <c>agent_status</c> history?
    /// The capability gate behind "Agent Not Running" — see <see cref="ApplyAgentNotRunningAsync"/> for why a
    /// server that never ran Agent must never be told to start it.
    ///
    /// <para>Derived from collected evidence rather than tracked in process ON PURPOSE: a service restart must
    /// not un-learn that a real server runs Agent, which is exactly when an in-memory baseline would go quiet —
    /// Agent stops, the service restarts, and the alert that should fire never does.</para>
    ///
    /// <para>Bounded by that table's retention, which is the honest reading of the question: a server whose Agent
    /// has not run once in the whole retained window is, for alerting purposes, a server that does not use Agent.
    /// It re-arms by itself the moment Agent runs again.</para>
    /// </summary>
    internal Task<bool> HasAgentEverBeenSeenRunningAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
        => ReadWithOneRetryAsync(
            token => HasAgentEverBeenSeenRunningCoreAsync(postgres, serverId, token),
            serverId, AgentStatusReadName, cancellationToken);

    /// <summary>The read itself, byte-identical to what shipped before #3854 routed it through the seam.</summary>
    private static async Task<bool> HasAgentEverBeenSeenRunningCoreAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.SelfAlert, cancellationToken);
        using var command = new NpgsqlCommand(@"
SELECT EXISTS
(
    SELECT 1
    FROM agent_status
    WHERE server_id = $1
    AND   agent_running
)", connection) { CommandTimeout = DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds };
        command.Parameters.AddWithValue(serverId);
        return (bool)(await command.ExecuteScalarAsync(cancellationToken))!;
    }

    /// <summary>
    /// The target's latest collected SQL Agent status (#1433 Phase 2): the newest <c>agent_status</c> row's
    /// collection time (UTC) and its <c>agent_running</c> flag. Returns (null, null) when the collector has
    /// never landed a row for the server (Azure SQL DB, msdb denied, or not yet collected) — the caller reads
    /// that as "no signal" and does not judge. Static + parameterized so the gated live test can seed a row
    /// and assert the raw signal.
    /// </summary>
    internal Task<(DateTime? CollectionTimeUtc, bool? AgentRunning)> ReadLatestAgentStatusAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
        => ReadWithOneRetryAsync(
            token => ReadLatestAgentStatusCoreAsync(postgres, serverId, _agentStatusFloor, token),
            serverId, AgentStatusReadName, cancellationToken);

    /// <summary>The read itself, byte-identical to what shipped before #3854 routed it through the seam.</summary>
    private static async Task<(DateTime? CollectionTimeUtc, bool? AgentRunning)> ReadLatestAgentStatusCoreAsync(
        NpgsqlDataSource postgres, int serverId, NewestRowFloor floor, CancellationToken cancellationToken)
    {
        await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.SelfAlert, cancellationToken);
        (DateTime? CollectionTimeUtc, bool? AgentRunning) result = (null, null);
        /* #7017: the shared newest-row floor loop (#6968). collection_time is NOT NULL, so a found row has one. */
        await floor.ReadAsync(serverId, async since =>
        {
            result = (null, null);
            using var command = new NpgsqlCommand(since is null ? LatestAgentStatusSql : LatestAgentStatusSinceSql, connection) { CommandTimeout = DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds };
            command.Parameters.AddWithValue(serverId);
            AddFloorParameter(command, since);

            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return null;
            }

            bool? running = reader.IsDBNull(0) ? null : reader.GetBoolean(0);
            DateTime? collectionTime = reader.IsDBNull(1)
                ? null
                : DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc);
            result = (collectionTime, running);
            return collectionTime;
        });

        return result;
    }

    /// <summary>The newest <c>agent_status</c> row of a server (the read before #7017).</summary>
    internal const string LatestAgentStatusSql = @"
SELECT agent_running, collection_time
FROM agent_status
WHERE server_id = $1
ORDER BY collection_time DESC
LIMIT 1";

    /// <summary>
    /// #7017: <see cref="LatestAgentStatusSql"/> bounded below by <c>collection_time</c> $2, a value a previous read of the same
    /// server returned (<see cref="NewestRowFloor"/>), never a clock, so a server whose newest row is old (or that has none)
    /// does not open every chunk between that row and now on each pass. Same ordering, same row.
    /// </summary>
    internal const string LatestAgentStatusSinceSql = @"
SELECT agent_running, collection_time
FROM agent_status
WHERE server_id = $1
AND   collection_time >= $2
ORDER BY collection_time DESC
LIMIT 1";

    /// <summary>Where each server's next agent-status read starts (#7017).</summary>
    private readonly NewestRowFloor _agentStatusFloor = new();

    /// <summary>Where each server's next AG replica-state read starts (#7017).</summary>
    private readonly NewestRowFloor _agReplicaFloor = new();

    /// <summary>Where each server's next AG database-replica-state read starts (#7017).</summary>
    private readonly NewestRowFloor _agDatabaseReplicaFloor = new();

    /// <summary>Adds the floor as the statement's $2: a typed naive timestamp, the column's own type.</summary>
    private static void AddFloorParameter(NpgsqlCommand command, DateTime? since)
    {
        if (since is { } floor)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = floor });
        }
    }

    /// <summary>
    /// The server's LATEST <c>ag_replica_states</c> snapshot (#991) — the rows at that table's own
    /// MAX(collection_time), covered by the collector migration's (server_id, collection_time) index, plus that
    /// timestamp as the caller's freshness signal.
    /// <para>ONE STATEMENT PER COMMAND, deliberately. The two grains were briefly read as two statements over a
    /// single command to save a round trip; that cannot work here. Npgsql only splits multi-statement text into
    /// a batch when it parses the SQL for NAMED placeholders — with POSITIONAL (<c>$1</c>) parameters, which is
    /// what every read in this file uses, it sends the text as one extended-protocol Parse, and PostgreSQL
    /// rejects that with "cannot insert multiple commands into a prepared statement". Failure-isolated as this
    /// path is, that would have been an error logged per server per sweep with the whole alert family silently
    /// dead. Two commands, matching the three sibling reads above; <see cref="NpgsqlBatch"/> would restore the
    /// single round trip but has no precedent in this codebase, and the AG read is skipped entirely when the
    /// master switch is off, so an AG-free fleet pays nothing either way.</para>
    /// <para>Rows whose <c>ag_name</c> or <c>replica_server_name</c> is NULL are DROPPED: those are the identity
    /// of the alert's state key, and under WSFC quorum loss they can read NULL. A row we cannot key is a row we
    /// cannot track an edge for, so keying it under a placeholder identity would invent transitions. Zero rows
    /// is the NORMAL result on a server with no Availability Groups.</para>
    /// Static + parameterized so a gated live test can seed rows and assert the raw signals.
    /// </summary>
    internal Task<(DateTime? CollectionTimeUtc, IReadOnlyList<AgReplicaReading> Replicas)> ReadLatestAgReplicaStatesAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
        => ReadWithOneRetryAsync(
            token => ReadLatestAgReplicaStatesCoreAsync(postgres, serverId, _agReplicaFloor, token),
            serverId, AgStateReadName, cancellationToken);

    /// <summary>The read itself, byte-identical to what shipped before #3854 routed it through the seam.</summary>
    private static async Task<(DateTime? CollectionTimeUtc, IReadOnlyList<AgReplicaReading> Replicas)> ReadLatestAgReplicaStatesCoreAsync(
        NpgsqlDataSource postgres, int serverId, NewestRowFloor floor, CancellationToken cancellationToken)
    {
        var replicas = new List<AgReplicaReading>();
        DateTime? newest = null;

        await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.SelfAlert, cancellationToken);
        /* #7017: the shared newest-row floor loop (#6968). The floor is the snapshot's time, so a bounded read that finds no row
           means the snapshot is gone and the loop reads again without a bound. A server with no Availability Group has no rows
           either way and gets the loop's empty-read floor. */
        await floor.ReadAsync(serverId, async since =>
        {
            replicas.Clear();
            newest = null;
            using var command = new NpgsqlCommand(since is null ? LatestAgReplicaStatesSql : LatestAgReplicaStatesSinceSql, connection) { CommandTimeout = DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds };
            command.Parameters.AddWithValue(serverId);
            AddFloorParameter(command, since);

            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                newest = Newest(newest, reader, 5);
                if (reader.IsDBNull(0) || reader.IsDBNull(1))
                {
                    continue;
                }

                replicas.Add(new AgReplicaReading(
                    AgName: reader.GetString(0),
                    ReplicaServerName: reader.GetString(1),
                    RoleDesc: reader.IsDBNull(2) ? null : reader.GetString(2),
                    ConnectedStateDesc: reader.IsDBNull(3) ? null : reader.GetString(3),
                    IsLocal: reader.IsDBNull(4) ? null : reader.GetBoolean(4)));
            }

            return newest;
        });

        return (newest, replicas);
    }

    /// <summary>The server's newest <c>ag_replica_states</c> snapshot (the read before #7017).</summary>
    internal const string LatestAgReplicaStatesSql = @"
SELECT ag_name, replica_server_name, role_desc, connected_state_desc, is_local, collection_time
FROM ag_replica_states
WHERE server_id = $1
AND   collection_time = (SELECT MAX(collection_time) FROM ag_replica_states WHERE server_id = $1)
ORDER BY ag_name, replica_server_name";

    /// <summary>
    /// #7017: <see cref="LatestAgReplicaStatesSql"/> bounded below by <c>collection_time</c> $2, a value a previous read of the same
    /// server returned (<see cref="NewestRowFloor"/>), never a clock. The bound sits on the newest-snapshot subquery AND the outer
    /// filter. Same rows, same order.
    /// </summary>
    internal const string LatestAgReplicaStatesSinceSql = @"
SELECT ag_name, replica_server_name, role_desc, connected_state_desc, is_local, collection_time
FROM ag_replica_states
WHERE server_id = $1
AND   collection_time >= $2
AND   collection_time = (SELECT MAX(collection_time) FROM ag_replica_states WHERE server_id = $1 AND collection_time >= $2)
ORDER BY ag_name, replica_server_name";

    /// <summary>
    /// The server's LATEST <c>ag_database_replica_states</c> snapshot (#991), with its OWN
    /// MAX(collection_time). Separate from <see cref="ReadLatestAgReplicaStatesAsync"/> — and separately
    /// freshness-gated by the caller — because the two AG collectors carry independent schedule entries: a
    /// disabled or failing database-grain collector must not have the replica grain's healthy timestamp vouch
    /// for its stale rows, which would keep re-firing "AG Sync Fell Behind" off days-old lag readings.
    /// Same NULL-identity drop and same one-statement-per-command rule as the replica read.
    /// </summary>
    internal Task<(DateTime? CollectionTimeUtc, IReadOnlyList<AgDatabaseReading> Databases)> ReadLatestAgDatabaseReplicaStatesAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
        => ReadWithOneRetryAsync(
            token => ReadLatestAgDatabaseReplicaStatesCoreAsync(postgres, serverId, _agDatabaseReplicaFloor, token),
            serverId, AgStateReadName, cancellationToken);

    /// <summary>The read itself, byte-identical to what shipped before #3854 routed it through the seam.</summary>
    private static async Task<(DateTime? CollectionTimeUtc, IReadOnlyList<AgDatabaseReading> Databases)> ReadLatestAgDatabaseReplicaStatesCoreAsync(
        NpgsqlDataSource postgres, int serverId, NewestRowFloor floor, CancellationToken cancellationToken)
    {
        var databases = new List<AgDatabaseReading>();
        DateTime? newest = null;

        await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.SelfAlert, cancellationToken);
        /* #7017: the shared newest-row floor loop (#6968), as in the replica read above. */
        await floor.ReadAsync(serverId, async since =>
        {
            databases.Clear();
            newest = null;
            using var command = new NpgsqlCommand(since is null ? LatestAgDatabaseReplicaStatesSql : LatestAgDatabaseReplicaStatesSinceSql, connection) { CommandTimeout = DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds };
            command.Parameters.AddWithValue(serverId);
            AddFloorParameter(command, since);

            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                newest = Newest(newest, reader, 7);
                if (reader.IsDBNull(0) || reader.IsDBNull(1) || reader.IsDBNull(2))
                {
                    continue;
                }

                databases.Add(new AgDatabaseReading(
                    AgName: reader.GetString(0),
                    DatabaseName: reader.GetString(1),
                    ReplicaServerName: reader.GetString(2),
                    SecondaryLagSeconds: reader.IsDBNull(3) ? null : reader.GetInt64(3),
                    RedoQueueSizeKb: reader.IsDBNull(4) ? null : reader.GetInt64(4),
                    IsSuspended: reader.IsDBNull(5) ? null : reader.GetBoolean(5),
                    SuspendReasonDesc: reader.IsDBNull(6) ? null : reader.GetString(6)));
            }

            return newest;
        });

        return (newest, databases);
    }

    /// <summary>The server's newest <c>ag_database_replica_states</c> snapshot (the read before #7017).</summary>
    internal const string LatestAgDatabaseReplicaStatesSql = @"
SELECT ag_name, database_name, replica_server_name, secondary_lag_seconds, redo_queue_size,
       is_suspended, suspend_reason_desc, collection_time
FROM ag_database_replica_states
WHERE server_id = $1
AND   collection_time = (SELECT MAX(collection_time) FROM ag_database_replica_states WHERE server_id = $1)
ORDER BY ag_name, database_name, replica_server_name";

    /// <summary>
    /// #7017: <see cref="LatestAgDatabaseReplicaStatesSql"/> bounded below by <c>collection_time</c> $2, a value a previous read
    /// of the same server returned (<see cref="NewestRowFloor"/>), never a clock. Same rows, same order.
    /// </summary>
    internal const string LatestAgDatabaseReplicaStatesSinceSql = @"
SELECT ag_name, database_name, replica_server_name, secondary_lag_seconds, redo_queue_size,
       is_suspended, suspend_reason_desc, collection_time
FROM ag_database_replica_states
WHERE server_id = $1
AND   collection_time >= $2
AND   collection_time = (SELECT MAX(collection_time) FROM ag_database_replica_states WHERE server_id = $1 AND collection_time >= $2)
ORDER BY ag_name, database_name, replica_server_name";

    /// <summary>Running maximum of a snapshot's <c>collection_time</c> column, as naive UTC.</summary>
    private static DateTime? Newest(DateTime? running, NpgsqlDataReader reader, int ordinal)
    {
        if (reader.IsDBNull(ordinal))
        {
            return running;
        }

        var candidate = DateTime.SpecifyKind(reader.GetDateTime(ordinal), DateTimeKind.Utc);
        return running is null || candidate > running ? candidate : running;
    }

    /* ---------------- shared helpers ---------------- */

    /// <summary>
    /// Builds a resolved-flavored history row for a recovered condition — the Darling twin of the
    /// Dashboard's explicit "…Cleared/Resolved/Restored" <c>RecordAlert</c> rows. Used by BOTH this
    /// evaluator's self-alert recoveries (Collection Resumed / Capture Restored) and the shared alert
    /// engine's resolution callback (CPU Resolved, Blocking Cleared, …) so an operator reviewing alert
    /// history sees the paired "Detected" then "Cleared" entries. Never email/webhook: a resolution has no
    /// send channel, and the deliverer's fire path is untouched.
    ///
    /// <para>That "no send channel" is stated by <see cref="AlertDelivery.NoChannelApplies"/> rather than
    /// spelled as a delivered row. Saying it with <c>AlertSent: true</c> made <c>alert_sent</c> mean
    /// "delivered" on a fired row and "no channel applies" here, so a reader could not tell the two senses
    /// apart and no aggregate over the column meant anything — the delivered fraction rose with the number
    /// of resolutions. The pairing this method exists for is unaffected: the row is still written, still
    /// carries the resolution title, and still reads as resolved.</para>
    /// </summary>
    public static AlertHistoryRecord BuildResolutionRecord(AlertResolution resolution, string? contextJson = null) =>
        AlertResolutionRecords.BuildResolutionRecord(resolution, contextJson)
            with { AlertKey = StoredAlertKey(resolution.ServerKey, resolution.MetricName) };

    /// <summary>The member of a resolution row's <c>context_json</c> that names the metric the row resolves (#6003); shared with Lite (#6010).</summary>
    public const string ResolvesMember = AlertResolutionRecords.ResolvesMember;

    /// <summary>A resolution row's <c>context_json</c> (#6003, D7); the one implementation is <see cref="AlertResolutionRecords.ResolutionContextJson"/>, shared with Lite.</summary>
    public static string ResolutionContextJson(string? contextJson, string metricName) =>
        AlertResolutionRecords.ResolutionContextJson(contextJson, metricName);

    /// <summary>
    /// The explicit "this metric has no measurement" value for the history stores' NOT NULL
    /// <c>current_value</c>/<c>threshold_value</c> columns — the write-side half of
    /// <see cref="AlertMetricClassifier.IsStateOnly"/>'s contract (#1881).
    ///
    /// <para>Passing it beats leaving the numeric null and letting the text fallback land on 0. The
    /// fallback (<c>AlertValueParser.ParseOrDefault</c>) scans to the first digit ANYWHERE in the display
    /// text, so it returns 0 only for text that happens to carry no digit — which is not a property any
    /// of these producers controls. "Server Unreachable" passes the driver's error message, "AG Sync Fell
    /// Behind" passes prose with the lag seconds in it, and every AG alert embeds object names an
    /// operator is free to call "SQL01" or "Sales2024". Stating the sentinel here makes the stored value
    /// a decision rather than a coincidence, and it is what lets the read side treat a stored 0 on these
    /// metrics as meaning "no value" instead of guessing.</para>
    /// </summary>
    private const double StateOnlyValue = 0;

    /// <param name="numericCurrentValue">The measurement behind <paramref name="currentValue"/>'s display
    /// text, or <see cref="StateOnlyValue"/> when the metric has none. DELIBERATELY REQUIRED rather than
    /// defaulted to null: a default would let a new self-alert fall into the text-parsing fallback
    /// silently, which is exactly how #1881's metrics came to store a PostgreSQL major version and a
    /// digit lifted out of a server name. Making the compiler ask means every fire site answers
    /// "is this a number?" on purpose. Only Store Disk Pressure answers yes.</param>
    /// <param name="numericThresholdValue">The bound behind <paramref name="thresholdValue"/>, on the same
    /// terms. Almost every self-alert's threshold is an English phrase ("collecting", "Online", "running
    /// on schedule"), not a bound.</param>
    /// <param name="muted">The mute decision, when the caller has ALREADY made it; null (the default, and
    /// every condition but one) asks the shared <c>_isAlertMuted</c> seam for this server and metric, which
    /// is what every sibling wants.
    ///
    /// <para>Only "Stale Mute Rules" decides for itself, and it must, because the seam returns ONE boolean
    /// over every rule and so cannot say WHICH rule answered. A rule that constrains nothing matches every
    /// alert on the store, this one included, so a seam answer of true is as easily a blanket mute as a
    /// decision about this alert — and honoring it would let the condition suppress the only report of its
    /// own subject. That condition scans the rules it already holds for one that NAMES it and passes the
    /// verdict in here instead (#3348). Nothing else may pass this: a caller that hands in a decision it did
    /// not derive from an explicit naming has re-introduced the self-suppression the seam cannot see.</para></param>
    /// <returns>What the deliverer reported the channels did (#3580), or <c>null</c> when it reported
    /// nothing. The daily documents read it for their stamps. A condition arm that keeps it hands it to
    /// <see cref="AfterSelfFire"/> or <see cref="NoteRetrySend"/> (#4795), which make the alert due again
    /// when every channel failed. The arms that still discard it are edges with no path that fires again,
    /// listed with their reasons in <c>SelfAlertFailedSendCensusTests</c>. See
    /// <see cref="IAlertDeliverer.DeliverAndReportAsync"/> for why the report rides a second method.</returns>
    /* The optional context TRAILS the cancellation token so the dozens of existing positional call
       sites stay untouched — only the callers that have discrete facts to carry (#2109: the AG
       database alerts) name it. Same for muted, which defaults to asking the seam like its siblings. */
    private async Task<AlertDelivery?> FireAsync(
        string serverKey, string serverName, string metricName, string currentValue, string thresholdValue,
        string detail, AlertSeverityLevel? severity, string shortMessage,
        double? numericCurrentValue, double? numericThresholdValue, CancellationToken cancellationToken,
        AlertContext? context = null, bool? muted = null, bool scheduledReport = false, string? displayName = null,
        AlertHold? hold = null)
    {
        /* Same mute treatment as the engine: a muted self-alert is still recorded (flagged muted) but its
           channels are skipped — the deliverer honors AlertOutcome.Muted. A caller that brought its own
           decision does not even ASK, so a throwing Matches() cannot reach it either. */
        /* #7083: a mute rule wins; else a digest rule's open window holds the fire for the daily digest, unless the caller already
           holds it for its own reason. A window hold stamps as a mute does, so the log line and the caller's state read it as silenced. */
        bool isMuted;
        if (muted is bool callerMuted)
        {
            isMuted = callerMuted;
        }
        else
        {
            var judgment = MuteJudgment.Judge(_isAlertMuted, _digestWindowReason, new AlertMuteContext
            {
                ServerName = serverName,
                ServerId = ServerIdFromKey(serverKey),
                MetricName = metricName
            });
            isMuted = judgment.Muted;
            hold ??= judgment.Hold;
        }

        /* #1681: log the FIRING, not just the recovery. RecordResolutionAsync has always logged at Information,
           so the service log showed "… Recovered" with nothing before it — which reads as a spontaneous
           recovery from a condition that never happened, and is worse than logging neither half. Every
           self-alert went through here silently: compression-job stuck, disk pressure, capture-down,
           agent-not-running, collection-health. Warning rather than Information because a firing self-alert is
           by definition something wrong with the monitor itself, and because it must stand out from the
           Information-level recovery it will eventually pair with. Muted alerts are logged too — muting
           suppresses the notification channels, not the operator's ability to find it in the log afterwards. */
        if (scheduledReport)
        {
            /* #6215: a scheduled report (the collector-cost digest, the fleet-sweep rollup, the analysis singles
               digest) is a measurement of a period, not a condition that went wrong. Logging it as "ALERT
               TRIGGERED [Warning]" put it in the Windows event log, and a channel that failed it retried it
               every hourly tick, so a healthy install wrote the same warning every hour. It is logged at
               Information with its own marker; a real alert a report carries is fired on its own path. */
            _logger?.LogInformation(
                "{Line}", AlertFiringLog.Report(serverName, metricName, shortMessage, isMuted));
        }
        else
        {
            /* #10047: a recovery fired as an alert of its own ("Server Restored", fired with no severity) is a clear,
               not a fault. It is logged at Information in the RESOLVED shape, so it neither reads as TRIGGERED nor
               counts in the Windows event log and the start's warning count. Delivery below is unchanged. */
            var entry = AlertFiringLine.For(
                serverName, metricName, severity?.ToString() ?? "Warning", shortMessage, isMuted, hold is not null);
            if (entry.IsRecovery)
            {
                _logger?.LogInformation("{Line}", entry.Line);
            }
            else
            {
                _logger?.LogWarning("{Line}", entry.Line);
            }
        }

        return await _deliverer.DeliverAndReportAsync(new AlertOutcome(
            serverKey, serverName, metricName, currentValue, thresholdValue,
            Context: context, DetailText: detail,
            NumericCurrentValue: numericCurrentValue, NumericThresholdValue: numericThresholdValue,
            Muted: isMuted, Severity: severity, ShortMessage: shortMessage, DisplayName: displayName,
            Hold: hold), cancellationToken);
    }

    private async Task RecordResolutionAsync(AlertResolution resolution, CancellationToken cancellationToken)
    {
        /* #1681: the RESOLVED half, in the shared shape so it greps together with the TRIGGERED line the
           firing wrote. resolution.Title is the recovery's own name ("Capture Restored"); the metric it
           clears is carried separately, and the pair is readable either way. */
        _logger?.LogInformation("{Line}",
            AlertFiringLog.Resolved(resolution.ServerName, resolution.Title, resolution.Message));
        try
        {
            /* #5825: the service's own clears follow the same setting as every other clear. */
            if (_deliverer is IAlertResolutionSender sender)
            {
                await sender.DeliverResolutionAsync(resolution, cancellationToken: cancellationToken);
            }
            else
            {
                await _historyStore.RecordAlertAsync(BuildResolutionRecord(resolution));
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* An audit-row write must never break the loop (RecordAlertAsync is already failure-isolated;
               this is belt-and-suspenders for any other IAlertHistoryStore). */
            /* NOT counted by #3013's swallowed-read counter: an audit-row WRITE, not a condition read. */
            _logger?.LogError(ex, "Failed to record resolution '{Title}': {Message}", resolution.Title, ex.Message);
        }
    }

    /// <summary>The shared alert cooldown (<c>CooldownMinutes</c>), read live. <see cref="CooldownElapsed"/>
    /// compares against it and the arms that report a send's answer to <see cref="AfterSelfFire"/> pass it, so the
    /// gate and the back-dated stamp cannot disagree about how long the cooldown is.</summary>
    private TimeSpan SharedCooldown => TimeSpan.FromMinutes(_settings.CooldownMinutes);

    /* ---------------- self-health hold (#7086 part 4) ---------------- */

    /// <summary>How long a store self-health condition (Store Checkpointer Pressure, Collection Falling Behind) must have
    /// stood before it pages (#7086). Until then the episode's first breach writes one held (digest) row and nothing pages.</summary>
    internal static readonly TimeSpan SelfHealthHold = TimeSpan.FromMinutes(30);

    /// <summary>The same bar for a check that is evaluated less often than every 10 minutes (Store Checkpointer Pressure
    /// rides the hourly store self-metrics tick): the condition must breach this many evaluations in a row. Three hourly
    /// evaluations is longer than 30 minutes by design, because one evaluation cannot tell a blip from a standing condition.</summary>
    internal const int SelfHealthHoldEvaluations = 3;

    /// <summary>Test seam: false lets a first breach page at once, the behavior before #7086, so a test that pins something other
    /// than the hold does not have to run the evaluator through a held episode first. Always true in the service.</summary>
    internal bool HoldSelfHealth { get; set; } = true;

    private sealed class HoldEpisode
    {
        public HoldEpisode(DateTime startedUtc) => StartedUtc = startedUtc;

        public DateTime StartedUtc { get; }

        public int Evaluations { get; set; }

        /// <summary>True once the episode earned its page (or was already paged before this process started): later breaches
        /// in the same episode follow the family's own cooldown, unheld.</summary>
        public bool Released { get; set; }
    }

    /// <summary>The open self-health episodes by metric and key, in memory only. A service restart forgets them: an episode
    /// that was still held starts again (one more held row, a fresh 30 minutes or 3 evaluations), and one that had already
    /// paged is seeded from the delivered fire in history where its family seeds, and is not held again.</summary>
    private readonly ConcurrentDictionary<string, HoldEpisode> _holdEpisodes = new(StringComparer.Ordinal);

    /// <summary>
    /// Judges one breaching evaluation of a self-health condition against the hold (#7086). Returns null when the page may go
    /// out (the episode has stood long enough, or was already paged), else the <see cref="AlertHold"/> to fire under.
    /// <paramref name="firstOfEpisode"/> is true on the breach that opens the episode: the only held evaluation that writes a
    /// row, so an episode is one held row however long it is held. Call it once per breaching evaluation.
    /// </summary>
    private AlertHold? JudgeSelfHold(
        string metric, string key, DateTime now, bool alreadyPaged, bool byEvaluations, out bool firstOfEpisode)
    {
        firstOfEpisode = false;
        if (!HoldSelfHealth)
        {
            return null;
        }

        var holdKey = StateRetryKey(metric, key);
        if (!_holdEpisodes.TryGetValue(holdKey, out var episode))
        {
            episode = new HoldEpisode(now);
            _holdEpisodes[holdKey] = episode;
            firstOfEpisode = true;
        }

        episode.Evaluations++;
        if (episode.Released || alreadyPaged)
        {
            episode.Released = true;
            return null;
        }

        var stood = byEvaluations
            ? episode.Evaluations >= SelfHealthHoldEvaluations
            : now - episode.StartedUtc >= SelfHealthHold;
        if (stood)
        {
            episode.Released = true;
            return null;
        }

        return new AlertHold(byEvaluations
            ? string.Create(CultureInfo.InvariantCulture,
                $"Held for the digest: {metric} breached {episode.Evaluations} of {SelfHealthHoldEvaluations} evaluations in a row. It pages once it breaches {SelfHealthHoldEvaluations} in a row.")
            : string.Create(CultureInfo.InvariantCulture,
                $"Held for the digest: {metric} has stood {(int)(now - episode.StartedUtc).TotalMinutes} of {(int)SelfHealthHold.TotalMinutes} minutes. It pages once it has stood {(int)SelfHealthHold.TotalMinutes} minutes."));
    }

    /// <summary>Forgets an episode when its condition clears.</summary>
    private void EndSelfHoldEpisode(string metric, string key) =>
        _holdEpisodes.TryRemove(StateRetryKey(metric, key), out _);

    /// <summary>
    /// The shared cooldown gate: no prior fire, or <see cref="SharedCooldown"/> has elapsed. #4732: a stamp AHEAD of
    /// <paramref name="now"/> (the wall clock stepped back since it was written) is replaced by <paramref name="now"/>
    /// in <paramref name="lastFired"/> and counted from there (<see cref="LastFiredStamp.TryGet"/>), so the repeat is
    /// due one cooldown after the first check that sees the step, not the step plus the cooldown.
    /// </summary>
    private bool CooldownElapsed(ConcurrentDictionary<string, DateTime> lastFired, string key, DateTime now) =>
        !LastFiredStamp.TryGet(lastFired, key, now, out var last)
        || now - last >= SharedCooldown;

    /// <summary>
    /// Runs after a self-alert's fire (#4795), the twin of <c>DarlingWorker.AfterPgFire</c> for the PostgreSQL
    /// families and <c>AlertEngine.AfterFire</c> (#4752) for the SQL Server ones. The arms stamp their cooldown
    /// BEFORE they send, so a self-alert whose every channel failed used to be silent for the whole cooldown.
    /// When it did, this counts the failure in <c>_selfFailedSends</c> and back-dates the stamp so the arm's own
    /// gate (<c>now - last &gt;= cooldown</c>) opens again after the streak's delay: a minute, doubling, never
    /// more than <paramref name="cooldown"/>. The next sweep that still sees the condition fires it again. Any
    /// other result (delivered, partly delivered, muted, throttled, folded, unreported) ends the streak and
    /// leaves the stamp alone.
    /// <para><paramref name="cooldown"/> is the interval the arm's gate compares against: the shared cooldown
    /// for most arms, the arm's own refire interval for the ones that keep one.</para>
    /// <para>Returns true when every channel failed. An arm that also advanced an "already reported" marker
    /// before it sent puts the marker back at its own call site on true; this method only knows the stamp.</para>
    /// </summary>
    private bool AfterSelfFire(
        string family, ConcurrentDictionary<string, DateTime> stamps, string key, DateTime now,
        TimeSpan cooldown, AlertDelivery? delivery) =>
        DarlingWorker.AfterPgFireCore(
            _selfFailedSends, _logger ?? NullLogger.Instance, family, stamps, key, now, cooldown, delivery);

    /// <summary>
    /// Records what a connection or availability group send reported (#4795) in <paramref name="tracker"/>: when
    /// every channel failed the alert is due again after the failed-send delay (a minute, doubling, never more
    /// than the shared cooldown), any other answer clears it. Returns true when every channel failed, so an arm
    /// that advanced an "already reported" marker before it sent puts the marker back.
    /// </summary>
    private bool NoteRetrySend(
        FailedSendRetryTracker tracker, string retryKey, string metric, AlertDelivery? delivery)
    {
        var failed = tracker.Record(retryKey, delivery, _utcNow(), SharedCooldown, out var delay, out var failures);
        if (failed)
        {
            _logger?.LogInformation(
                "Every channel failed for {Metric} on {Key} (failure {Failures}); trying again in {Delay}",
                metric, retryKey, failures, delay);
        }

        return failed;
    }

    internal const string CaptureDownMetric = "Capture Down";
    internal const string AgentDownMetric = "Agent Not Running";
    internal const string AgentAlertSetupMetric = "Agent Alert Gaps";
    internal const string AgentAlertSetupReadName = "agent-alert-setup self-alert";
    /// <summary>#1119: the Report Failure read, as the read-failure counter names it.</summary>
    internal const string ReportFailureReadName = "report-failure self-alert";
    internal const string BackupOverdueMetric = "Backup Overdue";
    internal const string LogBackupOverdueMetric = "Log Backup Overdue";
    internal const string CheckDbOverdueMetric = "CHECKDB Overdue";
    internal const string DatabaseProtectionReadName = "database-protection self-alert";
    internal const string IdentityCapacityMetric = "Identity Capacity";
    internal const string IdentityCapacityReadName = "identity-capacity self-alert";

    /// <summary>
    /// #5493: retries of the lasting-state self-alerts, keyed by <see cref="StateRetryKey"/>. Collection Stopped and
    /// the connection and AG alerts keep their own trackers; every other state alert shares this one.
    /// </summary>
    private readonly FailedSendRetryTracker _stateRetries = new();

    private static string StateRetryKey(string metric, string grainKey) => metric + "|" + grainKey;

    /// <summary>
    /// #5493: the highest severity rank (1 warning, 2 critical) an alert with severity bands has sent in its current
    /// occurrence, keyed by <see cref="StateRetryKey"/>. <see cref="DecideStateAlert"/> sends a new entry when the
    /// condition rises past it; <see cref="EndStateAlert"/> forgets it on recovery.
    /// </summary>
    private readonly ConcurrentDictionary<string, int> _stateSeverityRank = new();

    /// <summary>
    /// #5493: the decision for a lasting-state self-alert, the shape "Collection Stopped" took in #5489. The alert
    /// is a state: <paramref name="stamps"/> holds when it was last sent, and a grain with no stamp is the entry, so
    /// the first check that sees the condition (also the first after a restart, which loses the stamps) sends ONE
    /// alert. While the condition stands it repeats only when <c>connection_refire_minutes</c> is above 0 and that
    /// interval passed, or to send again an alert no channel took (#4795). It never repeats per cooldown. A stamp
    /// ahead of the clock is replaced by this reading (#4732, in <see cref="LastFiredStamp.TryGet"/>).
    /// </summary>
    private ConnectionAlertDecision DecideStateAlert(
        ConcurrentDictionary<string, DateTime> stamps, string key, string metric, string grainKey, DateTime now,
        out int refireMinutes, int severityRank = 0, int? refireMinutesOverride = null)
    {
        /* #12342: the distributed AG disconnect alert repeats on the AG disconnect re-fire setting, not the connection one. */
        refireMinutes = refireMinutesOverride ?? _connectionRefireMinutes();
        var known = LastFiredStamp.TryGet(stamps, key, now, out var last);
        var rankKey = StateRetryKey(metric, grainKey);
        if (!known)
        {
            _stateSeverityRank[rankKey] = severityRank;
        }
        else if (severityRank > _stateSeverityRank.GetValueOrDefault(rankKey))
        {
            /* A rise to a higher severity inside one occurrence is news: one alert at the new severity, a new entry
               (its stamp and retry start over). A fall sends nothing, and the highest rank stays remembered until
               recovery so a flap between the two bands sends one alert per rise only. */
            _stateSeverityRank[rankKey] = severityRank;
            _stateRetries.Clear(rankKey);
            known = false;
        }

        return ConnectionAlertPolicy.Decide(
            previousOnline: !known,
            online: false,
            alertWhenAlreadyDownAtFirstSight: false,
            refireInterval: refireMinutes > 0 ? TimeSpan.FromMinutes(refireMinutes) : null,
            lastDownAlertUtc: known ? last : null,
            nowUtc: now,
            retryDueUtc: _stateRetries.DueUtc(StateRetryKey(metric, grainKey), now));
    }

    /// <summary>The sentence a repeated state alert leads its detail with; empty for the entry.</summary>
    /// <summary>
    /// The Retention Held alert's remedy, in the form that runs on the host the service runs on (#6071): the
    /// Windows <c>.exe</c> or the <c>dotnet ...dll</c> form everywhere else, so a Linux operator is not handed a
    /// command that does not exist there. The platform is a parameter so both forms pin.
    /// </summary>
    internal static string RetentionHoldRemedy(bool isWindows) =>
        "run the --backfill-rollups operator action (" + OperatorVerbForm.Command("--backfill-rollups", isWindows) + ")";

    private static string StateRepeatNote(ConnectionAlertDecision decision, int refireMinutes) =>
        decision == ConnectionAlertDecision.Lost
            ? string.Empty
            : refireMinutes > 0
                ? $"Still the case (re-alerting every {refireMinutes} min). "
                : "Still the case (the previous alert reached no channel, so it is sent again). ";

    /// <summary>#5493: the answer to a state alert's send (#4795); true when every channel failed.</summary>
    private bool NoteStateSend(string metric, string grainKey, AlertDelivery? delivery) =>
        NoteRetrySend(_stateRetries, StateRetryKey(metric, grainKey), metric, delivery);

    /// <summary>#5493: the condition ended; the next occurrence is a new entry with its own alert.</summary>
    private void EndStateAlert(
        ConcurrentDictionary<string, DateTime> stamps, string key, string metric, string grainKey)
    {
        stamps.TryRemove(key, out _);
        _stateRetries.Clear(StateRetryKey(metric, grainKey));
        _stateSeverityRank.TryRemove(StateRetryKey(metric, grainKey), out _);
    }

    /// <summary>
    /// #7068: the history rows that close each state alert's fire, by metric. A fire is "open" when none of these is as new
    /// as it, so the first sweep after a start can tell a condition that stood through the restart (already announced, its
    /// stamp seeded) from one that cleared and came back (a resolution row is newer, so it announces). One table, read by
    /// <see cref="SeedStandingStateAsync"/> for every alert that shares <see cref="DecideStateAlert"/> and for Collection Stopped.
    /// <para>Only a metric whose fire row can be found again by the store read is seeded. A per-server key is the row's
    /// <c>server_id</c>. The fleet alerts that fire under one fixed key (Custom Alert Rules Unhealthy, External Alerts
    /// Undelivered, Collection Falling Behind) are read from <c>server_id</c> 0 by their metric name
    /// (<see cref="AlertHistoryServerIdentity.FleetSingleKeyMetrics"/>). The per-job and per-cost-key fleet alerts (Store Job
    /// Over Cadence, Retention Held, Raw Purge Over Horizon, Compose Rollup Hours Stuck, the Policy Job bands) write every key
    /// under <c>server_id</c> 0 and one server name, so since V234 (#7076) they are told apart by the exact <c>alert_key</c> their rows
    /// carry (<see cref="KeyedFleetMetrics"/>) and read by it. Rows from before V234 have no key and are not matched.</para>
    /// </summary>
    private static readonly Dictionary<string, string[]> StateAlertResolutionTitles =
        new Dictionary<string, string[]>(StringComparer.Ordinal)
        {
            ["Collection Stopped"] = new[] { "Collection Resumed", "Server Restored" },
            [AgentDownMetric] = new[] { "Agent Restarted" },
            [AgentAlertSetupMetric] = new[] { "Agent Alert Gaps Cleared" },
            [BackupOverdueMetric] = new[] { BackupOverdueMetric + " Cleared" },
            [LogBackupOverdueMetric] = new[] { LogBackupOverdueMetric + " Cleared" },
            [CheckDbOverdueMetric] = new[] { CheckDbOverdueMetric + " Cleared" },
            [IdentityCapacityMetric] = new[] { "Identity Capacity Cleared" },
            [AgSyncFellBehindMetric] = new[] { "AG Sync Recovered" },
            [DagLinkDisconnectedMetric] = new[] { DagAlertPolicy.LinkReconnectedMetric },
            [DagLinkNotHealthyMetric] = new[] { DagAlertPolicy.LinkHealthyMetric },
            [DagLagMetric] = new[] { DagAlertPolicy.LagRecoveredMetric },
            [CustomRuleHealthMetric] = new[] { CustomRuleHealthResolvedMetric },
            [ExternalAlertsUndeliveredMetric] = new[] { ExternalAlertsDeliveredAgainMetric },
            [FleetGateMetric] = new[] { FleetGateClearedMetric },
            [JobCadenceMetric] = new[] { "Store Job Cadence Recovered" },
            [RetentionHoldMetric] = new[] { RetentionHoldClearedMetric },
            [RawPurgeOverHorizonMetric] = new[] { RawPurgeOverHorizonClearedMetric },
            [ComposeHoursStuckMetric] = new[] { ComposeHoursStuckClearedMetric },
        };

    /// <summary>
    /// #7076: the store-wide alerts that share one metric name across many keys (a job, a policy) and so write every key under
    /// <c>server_id</c> 0. Their fire and resolution rows carry the exact key in <c>alert_key</c> (V234), and the restart seed reads
    /// them by it. The three single-key fleet alerts are not here: their metric name already is their key
    /// (<see cref="AlertHistoryServerIdentity.FleetSingleKeyMetrics"/>).
    /// </summary>
    private static readonly HashSet<string> KeyedFleetMetrics = new(StringComparer.Ordinal)
    {
        JobCadenceMetric, RetentionHoldMetric, RawPurgeOverHorizonMetric, ComposeHoursStuckMetric,
        CompressionJobMetric, RefreshJobStuckMetric, RetentionJobStuckMetric, DailyRollupStaleMetric,
    };

    /// <summary>
    /// #7076: the <c>alert_key</c> a row is stored with: the same key string the alert is delivered and tracked under
    /// (<paramref name="serverKey"/>) when <paramref name="firingMetric"/> is one of <see cref="KeyedFleetMetrics"/>, else null. A
    /// resolution row passes the metric it resolves, so a clear carries its fire's key.
    /// </summary>
    internal static string? StoredAlertKey(string serverKey, string firingMetric) =>
        KeyedFleetMetrics.Contains(firingMetric) && !string.IsNullOrEmpty(serverKey) ? serverKey : null;

    /// <summary>
    /// #8302: one daily rollup reported behind its source this pass. First sight fires one Warning under
    /// <see cref="DailyRollupStaleMetric"/> with the rollup, its newest bucket, its source's newest bucket and the fix
    /// (the reason text the read built); a rollup that stays behind repeats only per <c>connection_refire_minutes</c>,
    /// like every standing store alert (#5493). Never re-arms: the job is not stuck, it has days to refresh that its
    /// window has moved past or is about to. Returns whether anything was sent.
    /// </summary>
    private async Task<bool> ApplyStaleDailyRollupAsync(StuckPolicyJob job, string key, DateTime now, CancellationToken cancellationToken)
    {
        /* #7068 shape: on the first pass of this process, an open fire row for this rollup in the history means it was
           already announced before the restart. Seeding the state from it keeps the restart from writing a second
           first-sight row, and lets the pass where the rollup catches up resolve the row it finds open. */
        if (!_policyJobFirstPassDone && !_staleRollupState.ContainsKey(key))
        {
            await SeedStandingStaleRollupAsync(key, cancellationToken);
        }

        var view = string.IsNullOrEmpty(job.HypertableName) ? "daily rollup" : job.HypertableName;
        var detail = $"TimescaleDB daily rollup {view} (refresh job {key}) is behind its source: {job.Reason}. The refresh policy " +
            "refreshes only the whole buckets inside its window, so a day the window has moved past is never refreshed by the " +
            $"policy on its own; refresh the missed days by hand with CALL refresh_continuous_aggregate('collect.{view}', " +
            "<its newest bucket end>, <its source's newest bucket end>), then check that the refresh job runs on schedule. " +
            "The job itself is not stuck, and the service has not altered it. Until the rollup catches up, every reader of it " +
            "is served answers that stop at its newest bucket.";

        if (_staleRollupState.TryAdd(key, true))
        {
            _lastStaleRollupAlert[key] = now;
            var delivery = await FireAsync(
                StoreKey(RollupStaleKeyPrefix + key), _storeLabel, DailyRollupStaleMetric,
                job.Reason, "level with its source",
                detail: detail,
                severity: AlertSeverityLevel.Warning,
                shortMessage: $"daily rollup {view} is behind its source",
                numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                cancellationToken);
            NoteStateSend(DailyRollupStaleMetric, key, delivery);
            return true;
        }

        var decision = DecideStateAlert(_lastStaleRollupAlert, key, DailyRollupStaleMetric, key, now, out var refire);
        if (decision is not (ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown))
        {
            return false;
        }

        _lastStaleRollupAlert[key] = now;
        var repeat = await FireAsync(
            StoreKey(RollupStaleKeyPrefix + key), _storeLabel, DailyRollupStaleMetric,
            job.Reason, "level with its source",
            detail: StateRepeatNote(decision, refire) + detail,
            severity: AlertSeverityLevel.Warning,
            shortMessage: $"daily rollup {view} is still behind its source",
            numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
            cancellationToken);
        NoteStateSend(DailyRollupStaleMetric, key, repeat);
        return true;
    }

    /// <summary>#8302, the #7068 seed for a stale rollup: the open <see cref="DailyRollupStaleMetric"/> row for this key written
    /// before this process started, if any, becomes the standing state, with its fire time as the last announcement.</summary>
    private async Task SeedStandingStaleRollupAsync(string key, CancellationToken cancellationToken)
    {
        var historyKey = StoreKey(RollupStaleKeyPrefix + key);
        var seedClock = Stopwatch.StartNew();
        try
        {
            var rows = await _historyStore.GetKeyedStandingAsync(
                historyKey, DailyRollupStaleMetric, new[] { DailyRollupRecoveredMetric }, null, _serviceStartUtc);
            if (rows.OpenFor(_ => true, null) is { } standing)
            {
                _staleRollupState[key] = true;
                _lastStaleRollupAlert[key] = standing.FireAtUtc;
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger?.LogWarning("Could not read the open {Metric} incident for {Key} from alert history after {ElapsedMs} ms; a rollup still behind its source may be announced again after this restart: {Message}",
                DailyRollupStaleMetric, historyKey, seedClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(null, "stale rollup standing seed self-alert", seedClock.ElapsedMilliseconds);
        }
    }

    /// <summary>#8302: the daily refresh jobs whose stale-rollup row has been checked for an episode that ended while no process was watching.</summary>
    private readonly ConcurrentDictionary<string, bool> _staleRollupEndedChecked = new(StringComparer.Ordinal);

    /// <summary>
    /// #8302, the #7076 close for a stale rollup: a daily refresh job that is not behind now, that no process tracks, and whose
    /// last <see cref="DailyRollupStaleMetric"/> row is still open in the history (the rollup was refreshed by hand while the
    /// service was down) gets its <see cref="DailyRollupRecoveredMetric"/> row here, once per job per process. A failed read is
    /// logged and counted, and the jobs not yet checked are tried again on the next pass.
    /// </summary>
    private async Task CloseEndedStaleRollupEpisodesAsync(StorePolicyJobHealth reading, HashSet<string> staleNow, CancellationToken cancellationToken)
    {
        foreach (var job in reading.Jobs)
        {
            var key = job.JobId.ToString(CultureInfo.InvariantCulture);
            if (job.Family != TimescaleSupport.StorePolicyJobFamily.Refresh || staleNow.Contains(key) || _staleRollupEndedChecked.ContainsKey(key))
            {
                continue;
            }

            if (_staleRollupState.ContainsKey(key))
            {
                _staleRollupEndedChecked[key] = true;
                continue;
            }

            var historyKey = StoreKey(RollupStaleKeyPrefix + key);
            bool episodeStillOpen;
            var readClock = Stopwatch.StartNew();
            try
            {
                var rows = await _historyStore.GetKeyedStandingAsync(
                    historyKey, DailyRollupStaleMetric, new[] { DailyRollupRecoveredMetric }, null, _serviceStartUtc);
                _staleRollupEndedChecked[key] = true;
                episodeStillOpen = rows.OpenFor(_ => true, null) is not null;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Could not read the open {Metric} incident for {Key} from alert history after {ElapsedMs} ms; an ended incident may stay open until the next pass: {Message}",
                    DailyRollupStaleMetric, historyKey, readClock.ElapsedMilliseconds, ex.Message);
                _readFailures?.RecordReadFailure(null, "stale rollup ended-episode close self-alert", readClock.ElapsedMilliseconds);
                return;
            }

            if (episodeStillOpen)
            {
                await RecordResolutionAsync(new AlertResolution(
                    StoreKey(RollupStaleKeyPrefix + key), _storeLabel, DailyRollupStaleMetric, DailyRollupRecoveredMetric,
                    $"TimescaleDB daily rollup (refresh job {key}) is level with its source again"), cancellationToken);
            }
        }
    }

    /// <summary>#8302: every daily rollup reported behind its source on an earlier pass and not on this one has caught
    /// up: its state is dropped and one <see cref="DailyRollupRecoveredMetric"/> row is written under the key its firing used.</summary>
    private async Task ResolveCaughtUpDailyRollupsAsync(HashSet<string> staleNow, CancellationToken cancellationToken)
    {
        foreach (var key in _staleRollupState.Keys.ToList())
        {
            if (staleNow.Contains(key))
            {
                continue;
            }

            _staleRollupState.TryRemove(key, out _);
            _lastStaleRollupAlert.TryRemove(key, out _);
            _stateRetries.Clear(StateRetryKey(DailyRollupStaleMetric, key));
            await RecordResolutionAsync(new AlertResolution(
                StoreKey(RollupStaleKeyPrefix + key), _storeLabel, DailyRollupStaleMetric,
                DailyRollupRecoveredMetric,
                $"TimescaleDB daily rollup (refresh job {key}) is level with its source again"), cancellationToken);
        }
    }

    private Task RecordPolicyJobRecoveredAsync(PolicyJobBand band, string key, CancellationToken cancellationToken) =>
        RecordResolutionAsync(new AlertResolution(
            StoreKey(band.KeyPrefix + key), _storeLabel, band.Metric,
            band.RecoveredMetric,
            $"TimescaleDB {band.Noun} {key} is running on schedule again"), cancellationToken);

    /// <summary>
    /// #7076: a job that is healthy now but whose last fire row is still open in the alert history ended its episode while no process
    /// was watching it (it cleared while the service was down, so no in-memory state existed for the recovery loop to resolve). Its
    /// resolution row is written here, once per job per process, so a later restart cannot seed a new stuck episode from the old row and
    /// skip the auto-re-arm. A job this process already tracks is left to the recovery loop. A failed read is logged and counted, and the
    /// jobs not yet checked are tried again on the next pass.
    /// </summary>
    private async Task CloseEndedPolicyJobEpisodesAsync(
        StorePolicyJobHealth reading, HashSet<string> stillStuck, CancellationToken cancellationToken)
    {
        foreach (var job in reading.Jobs)
        {
            var key = job.JobId.ToString(CultureInfo.InvariantCulture);
            if (stillStuck.Contains(key) || job.Family == TimescaleSupport.StorePolicyJobFamily.Other || _policyJobEndedChecked.Contains(key))
            {
                continue;
            }

            if (_policyJobState.ContainsKey(key))
            {
                _policyJobEndedChecked.Add(key);
                continue;
            }

            var band = PolicyJobBand.For(job.Family);
            var historyKey = StoreKey(band.KeyPrefix + key);
            bool episodeStillOpen;
            var readClock = Stopwatch.StartNew();
            try
            {
                var rows = await _historyStore.GetKeyedStandingAsync(
                    historyKey, band.Metric, new[] { band.RecoveredMetric }, null, _serviceStartUtc);
                _policyJobEndedChecked.Add(key);
                episodeStillOpen = rows.OpenFor(_ => true, null) is not null;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Could not read the open {Metric} incident for {Key} from alert history after {ElapsedMs} ms; an ended incident may stay open until the next pass: {Message}", band.Metric, historyKey, readClock.ElapsedMilliseconds, ex.Message);
                /* The policy job store key is never a server, so it counts under the fleet bucket, the way the seed read does. */
                var countKey = int.TryParse(historyKey, NumberStyles.Integer, CultureInfo.InvariantCulture, out _) ? historyKey : null;
                _readFailures?.RecordReadFailure(countKey, "policy job ended-episode close self-alert", readClock.ElapsedMilliseconds);
                return;
            }

            if (episodeStillOpen)
            {
                await RecordPolicyJobRecoveredAsync(band, key, cancellationToken);
            }
        }
    }

    /// <summary>
    /// #7076: a stuck policy job found on this process's first pass is seeded at its last announced step when the alert history holds an
    /// open fire row for its exact key. The row records the step it announced (<see cref="AlertContext.PolicyJobStep"/>). A job whose last
    /// row was the auto-re-arm page is seeded re-armed, so this pass sends the "re-hung" escalation it was owed. A job whose last row was the
    /// escalation or a repeat, or whose row carries no step (written before the step existed), is seeded escalated: no second auto-re-arm, no
    /// second page, and a repeat only per connection_refire_minutes from the fire row's time. No open row (never announced, or a resolution row
    /// is newer) seeds nothing and the job is handled as a new episode. A failed read is logged and handled the same way.
    /// </summary>
    private async Task SeedStandingPolicyJobAsync(
        PolicyJobBand band, TimescaleSupport.StorePolicyJobFamily family, string key, CancellationToken cancellationToken)
    {
        var historyKey = StoreKey(band.KeyPrefix + key);
        var seedClock = Stopwatch.StartNew();
        try
        {
            var rows = await _historyStore.GetKeyedStandingAsync(
                historyKey, band.Metric, new[] { band.RecoveredMetric }, null, _serviceStartUtc);
            if (rows.OpenFor(_ => true, null) is { } standing)
            {
                /* The step the row announced: a re-arm page that no escalation has followed leaves the job owed its "re-hung" page, which
                   the ReArmed state sends on this pass. A row with no step (written before it existed) is seeded escalated. */
                var step = AlertContextSerializer.TryReadPolicyJobStep(standing.ContextJson);
                _policyJobState[key] = new PolicyJobEpisode(
                    step == AlertContextSerializer.PolicyJobStepReArmed ? PolicyJobHealth.ReArmed : PolicyJobHealth.Escalated, family);
                _lastPolicyJobAlert[key] = standing.FireAtUtc;
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger?.LogWarning("Could not read the open {Metric} incident for {Key} from alert history after {ElapsedMs} ms; a stuck job may be announced again after this restart: {Message}", band.Metric, historyKey, seedClock.ElapsedMilliseconds, ex.Message);
            /* The policy job store key is never a server, so it counts under the fleet bucket, the way the state alerts' seed does. */
            var countKey = int.TryParse(historyKey, NumberStyles.Integer, CultureInfo.InvariantCulture, out _) ? historyKey : null;
            _readFailures?.RecordReadFailure(countKey, "policy job standing seed self-alert", seedClock.ElapsedMilliseconds);
        }
    }

    /// <summary>#7068: the state alerts whose seed has been decided this process, by <see cref="StateRetryKey"/>.</summary>
    private readonly ConcurrentDictionary<string, bool> _standingSeedDone = new(StringComparer.Ordinal);

    /// <summary>#7068: the history read of each state alert's server and metric, taken once per process start.</summary>
    private readonly ConcurrentDictionary<string, AlertHistoryStanding> _standingReads = new(StringComparer.Ordinal);

    /// <summary>
    /// #7068: the first sweep of this process that finds a state alert's condition standing seeds its "already announced"
    /// stamp from the open fire row in the history (see <see cref="IAlertHistoryStore.GetOpenFireAsync"/>), so a restart in the
    /// middle of a standing condition does not announce it again. Without it the stamps, which live in memory, read every
    /// start as a new entry: seven servers down for 21 hours each fired Collection Stopped again at the next service start.
    /// Once per alert and grain. The stamp becomes the fire's time, so a repeat follows <c>connection_refire_minutes</c> as it
    /// would have without the restart. When the alert has severity bands (<paramref name="ranked"/>) the band the row fired at
    /// is seeded too, so a rise still announces and the same band does not. A grain whose row is another grain's
    /// (<paramref name="ownsRow"/> says no) is not seeded. Nothing is seeded when this process saw the condition clear first
    /// (<see cref="SawStateClear"/>: a clear while the service was down writes no row), when no row is open, or when the read
    /// failed (logged, not retried each sweep: the alert fires as it did before this read existed).
    /// </summary>
    /// <returns>True when the stamp was seeded from an open fire row.</returns>
    private async Task<bool> SeedStandingStateAsync(
        ConcurrentDictionary<string, DateTime> stamps, string stampKey, string grainKey, string historyKey, string metric,
        CancellationToken cancellationToken, bool ranked = false, Func<string?, bool>? ownsRow = null,
        Func<AlertHistoryClear, bool>? ownsClear = null)
    {
        var doneKey = StateRetryKey(metric, stampKey);
        if (!_standingSeedDone.TryAdd(doneKey, true) || !StateAlertResolutionTitles.TryGetValue(metric, out var titles))
        {
            return false;
        }

        var readKey = StateRetryKey(metric, historyKey);
        var seedClock = Stopwatch.StartNew();
        try
        {
            /* The newest open row THIS grain owns: with several grains standing on one server (two AG databases behind) the newest
               row of the metric names only one of them. A clear that names another grain does not close this one. */
            /* One store read per server and metric per process start, shared by every grain of it. */
            if (!_standingReads.TryGetValue(readKey, out var standingRows))
            {
                /* #7076: a store-wide alert keyed by job is found by its exact key; every other alert by its server id. */
                var standingRead = KeyedFleetMetrics.Contains(metric)
                    ? _historyStore.GetKeyedStandingAsync(historyKey, metric, titles, null, _serviceStartUtc)
                    : _historyStore.GetStandingAsync(historyKey, metric, titles, null, _serviceStartUtc);
                standingRows = await standingRead;
                _standingReads[readKey] = standingRows;
            }

            var standing = standingRows.OpenFor(fire => ownsRow is null || ownsRow(fire.ContextJson), ownsClear);
            if (standing is null || !stamps.TryAdd(stampKey, standing.FireAtUtc))
            {
                return false;
            }

            if (ranked)
            {
                _stateSeverityRank[StateRetryKey(metric, grainKey)] =
                    AlertContextSerializer.TryReadSeverity(standing.ContextJson) == AlertSeverityLevel.Critical ? 2 : 1;
            }

            return true;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* Kept as empty so the other grains do not read a store that is down again: they announce, as before this seed. */
            _standingReads.TryAdd(readKey, AlertHistoryStanding.Empty);
            _logger?.LogWarning("Could not read the open {Metric} incident for {Key} from alert history after {ElapsedMs} ms; a standing condition may be announced again after this restart: {Message}", metric, historyKey, seedClock.ElapsedMilliseconds, ex.Message);
            /* A server's key keeps its own count; a fleet-level family's store key is not a server, so it counts under the fleet bucket. */
            var countKey = int.TryParse(historyKey, NumberStyles.Integer, CultureInfo.InvariantCulture, out _) ? historyKey : null;
            _readFailures?.RecordReadFailure(countKey, "standing incident seed self-alert", seedClock.ElapsedMilliseconds);
            return false;
        }
    }

    /// <summary>
    /// #7068: this process saw the condition clear (or not breach) before it ever saw it standing, so an open fire row left in
    /// the history is not its own: nothing wrote the resolution while the service was down. Returns true so it can lead the
    /// clear branch's condition.
    /// </summary>
    private bool SawStateClear(string metric, string stampKey)
    {
        _standingSeedDone.TryAdd(StateRetryKey(metric, stampKey), true);
        return true;
    }

    /// <summary>The key an availability group alert is tracked under in <c>_agRetries</c>: the metric and the AG
    /// grain, so a failover and a disconnect on the same replica wait independently.</summary>
    private static string AgRetryKey(string metric, string grainKey) => metric + "|" + grainKey;

    /// <summary>
    /// Puts an "already reported" marker back to what it was before a fire (#4795): the prior value when there
    /// was one, no entry when the failed fire was the first. An arm that advanced the marker before its send calls
    /// this when <see cref="AfterSelfFire"/> says every channel failed, because the retry sweep would otherwise
    /// read the same reading as reported and never fire on it. The same prior-or-remove shape as
    /// <c>DarlingWorker.RestorePgPoisonCollectionTime</c>, for any value type.
    /// </summary>
    private static void RestoreMarker<T>(ConcurrentDictionary<string, T> markers, string key, T? prior)
        where T : struct
    {
        if (prior is { } value)
        {
            markers[key] = value;
        }
        else
        {
            markers.TryRemove(key, out _);
        }
    }

    /// <summary>The store id a per-server self-alert's key spells, or null for a fleet-level key. A per-server
    /// key is exactly <see cref="Key"/>, the invariant decimal id; every fleet-level family prefixes or names its
    /// key non-numerically ("store", "compressjob:", "cost:" ...), so "parses as an integer" is the whole test.
    /// Ids are SIGNED hashes, so a leading '-' is a real id; only 0 means none. Strict otherwise: the text must be
    /// exactly what <see cref="Key"/> would write (no '+', no whitespace), so nothing but a real id fills a mute
    /// context's ServerId.</summary>
    internal static int? ServerIdFromKey(string serverKey) =>
        int.TryParse(serverKey, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var id)
        && id != 0 && id.ToString(CultureInfo.InvariantCulture) == serverKey ? id : null;

    private static string Key(int serverId) => serverId.ToString(CultureInfo.InvariantCulture);

    /// <summary>Human-readable GiB for disk-pressure alert text (binary GiB, 2 dp).</summary>
    private static string FormatGb(long bytes) =>
        (bytes / 1024.0 / 1024.0 / 1024.0).ToString("0.##", CultureInfo.InvariantCulture) + " GB";
}
