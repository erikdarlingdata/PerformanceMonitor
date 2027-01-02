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
/// The headless service's self-alerts ("is my collection working"). All go through the same
/// <see cref="IAlertDeliverer"/> (delivery cooldown, restart replay) and <c>config_alert_log</c> as the shared engine.
/// <list type="number">
/// <item><b>Collection Stopped</b>: no SUCCESS in <c>collection_log</c> in the window, or the last N runs all failed.</item>
/// <item><b>Server Unreachable / Restored</b>: the connect edge in <see cref="DarlingWorker"/>, with the Dashboard's
///   metric names so history and the <c>AlertSeverity</c> map match.</item>
/// <item><b>Capture Down</b>: a missing or denied blocking/deadlock XE session (<c>SESSION_MISSING</c>).</item>
/// <item><b>Store Disk Pressure</b>: fleet-level. A full store volume stops collection for the whole fleet. Never use
///   Lite's archive-then-reset, which would wipe every tenant of the shared store.</item>
/// <item><b>Availability Group health</b> (#991): <c>sys.dm_hadr_*</c> on a SECONDARY carries only that replica's
///   rows, so full coverage needs the primary monitored. Gated on <c>notify_ag_health</c> (V35), keyed per AG grain.</item>
/// </list>
/// Each condition is EDGE-TRIGGERED, and recovery writes a resolution row (<see cref="BuildResolutionRecord"/>).
/// Gated on <c>alerts.enabled</c>, plus <c>notify_connection_changes</c> (V20) for the connect edge.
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

    /// <summary>#14705: how often the collection-stopped check asks the store about one server. The alert can be this much later.</summary>
    internal static readonly TimeSpan CollectionStoppedCheckInterval = TimeSpan.FromMinutes(1);

    /// <summary>When each server's last collection-stopped check that found a successful run began.</summary>
    private readonly ConcurrentDictionary<string, DateTime> _lastCollectionStoppedCheck = new();
    private readonly ConcurrentDictionary<string, bool> _activeCaptureDown = new();
    private readonly ConcurrentDictionary<string, DateTime> _lastCaptureDownAlert = new();
    /* #6912: the captures the standing alert is about, so it ends when those are settled and says which came back. */
    private readonly ConcurrentDictionary<string, StandingCaptureDown> _standingCaptureDown = new();
    private readonly ConcurrentDictionary<string, bool> _activeAgentDown = new();
    /* #6875: the Identity Capacity alert's standing state. The value names the alerted databases not yet read as fine (#14256). */
    private readonly ConcurrentDictionary<string, IReadOnlySet<string>> _activeIdentityCapacity = new();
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
    /* #6873: the database protection alerts' standing state, keyed by StateRetryKey(metric, server key) so the three alerts of one server stand and clear on their own.
       The value names the alerted databases not yet read as fine (#14256). */
    private readonly ConcurrentDictionary<string, IReadOnlySet<string>> _activeDatabaseProtection = new();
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
    /// Free percent of the last Store Disk Pressure alert (#2101), the watermark
    /// <see cref="LowDiskAlertGate.ShouldAlert"/> compares against. Cleared on recovery.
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
    private readonly ConcurrentDictionary<string, (string ServerName, double AddedMsPerRun)> _activeCostRegression = new();
    private readonly ConcurrentDictionary<string, DateTime> _lastCostRegressionAlert = new();

    /// <summary>#2707: the <c>collect.collector_cost</c> row this key last fired on, keyed like
    /// <see cref="_lastCostRegressionAlert"/>. A cooldown check alone cannot tell a re-read of the same hourly rows
    /// (same <c>latest_ms</c> from <see cref="Mcp.DarlingCollectorCostReader.GetCostRegressionsAsync"/>) from new data.</summary>
    private readonly ConcurrentDictionary<string, DateTime> _lastCostRegressionDataPoint = new();
    /// <summary>
    /// #3192: on collectors that fetch plan XML or statement text (<c>query_store</c>), <c>total_sql_ms</c> includes
    /// monitoring-STORE work, so a regression can be the store rather than the target. Stated on the alert itself.
    /// </summary>
    private const string CostIsNotAllTargetSide =
        "NOTE: on collectors that fetch plan XML or statement text (query_store), part of this figure is the "
        + "monitoring STORE's own probe and write rather than the monitored server - they run inside the same "
        + "per-item stopwatch. get_collection_log's sql_store_ms attributes it per run; this series carries no "
        + "phase split.";

    private const double CostRegressionFactor = 2.0;
    private const long CostRegressionBaselineFloorMs = 1000;

    /// <summary>#3316/#3462: the minimum ADDED cost per day, in ms, before a per-run regression is reported on the
    /// page or the digest movers list. One constant so the two surfaces agree.
    /// <para>15 s sits above the fleet's median per-collector daily cost and inside the measured band between
    /// unactionable noise and the smallest real catch (#3462).</para>
    /// <para>Internal so <c>CollectorCostMaterialityFloorTests</c> can pin the SHIPPED value against the shipped query.</para></summary>
    internal const long CostRegressionAddedMsFloor = 15000;
    private static readonly TimeSpan CostRegressionBaselineWindow = TimeSpan.FromDays(14);

    /// <summary>
    /// #3443: a collector pages only when selected on at least this many servers AND more than half the servers it ran
    /// on in <see cref="CollectorCostDenominatorWindow"/>, else it goes to <see cref="CollectorCostDigestMetric"/>.
    /// The floor of 2 is because a majority of one is one.
    /// </summary>
    private const int CostRegressionFleetWideMinServers = 2;

    /// <summary>
    /// Window the fan-out DENOMINATOR (servers each collector ran on) is measured over. A trailing 24 hours, not the
    /// UTC day, because a day-aligned count is partial after midnight. Named in the alert text so the ratio is falsifiable.
    /// Differs from the regression read's <c>latest_day</c> numerator, whose grain this evaluator does not own.
    /// </summary>
    private static readonly TimeSpan CollectorCostDenominatorWindow = TimeSpan.FromHours(24);

    /// <summary>Metric name of the collector-cost DIGEST (#3443). A webhook automation key: keep it stable.</summary>
    internal const string CollectorCostDigestMetric = "Collector Cost Digest";

    /// <summary>Fleet-level key, non-numeric so it never collides with a real server_id (the
    /// <see cref="DiskKey"/> shape).</summary>
    private const string CollectorCostDigestKey = "costdigest";

    /// <summary>
    /// Daily: a day's per-run cost does not change between the shared cooldown's re-fires. Findings are collected into
    /// one document per interval (#3443).
    /// <para>Gated on the persisted DELIVERED-TODAY stamp (<see cref="ISelfAlertDeliveryStampStore"/>) so a restart does
    /// not re-announce (#3580). <see cref="AlertDelivery.ChannelFailed"/> is not stamped, so it retries. A store fault
    /// falls back to the in-memory gate and warns (fail-open toward delivering).</para>
    /// </summary>
    internal static readonly TimeSpan CollectorCostDigestInterval = TimeSpan.FromDays(1);

    /// <summary>How many movers the digest spells out, on <see cref="MaxListedStaleMuteRules"/>' reasoning —
    /// one bounded message, not a wall of text. Measured: 177 pairs on one 43-server store and 103 on
    /// another were eligible on the same day, so the cap is doing real work and the digest states the
    /// population it selected from rather than implying it showed everything.</summary>
    private const int MaxListedCostMovers = 20;

    /// <summary>How many collectors the digest's heaviest-first census spells out.</summary>
    private const int MaxListedCostHeaviest = 10;

    /// <summary>When the digest was last known DELIVERED: a cache of the store's stamp (#3580). No active flag or
    /// resolution edge, because a digest reports a measurement and not a condition.</summary>
    private readonly ConcurrentDictionary<string, DateTime> _lastCostDigest = new();

    /// <summary>Metric name of the fleet sweep's DAILY ROLLUP (#3466). A webhook automation key: keep it stable.</summary>
    internal const string FleetSweepRollupMetric = "Fleet Sweep Rollup";

    /// <summary>Fleet-level key, non-numeric so it never collides with a real server_id (the
    /// <see cref="DiskKey"/> shape).</summary>
    private const string FleetSweepRollupKey = "sweeprollup";

    /// <summary>
    /// How often the sweep rollup is sent. A ruling: the #3466 delivery contract caps the channel at one post per day,
    /// and the interval is also the trailing span each post covers. Gated on delivered-today in the store like
    /// <see cref="CollectorCostDigestInterval"/> (#3580), under its own stamp key.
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

    /// <summary>Metric name of the ANALYSIS SINGLES DIGEST (#3712). A webhook automation key: keep it stable.</summary>
    internal const string AnalysisSinglesDigestMetric = "Analysis Singles Digest";

    /// <summary>
    /// Title the digest shows on every channel (#7086). Rides <see cref="AlertOutcome.DisplayName"/>, so only the rendered
    /// title changes: the metric stays <see cref="AnalysisSinglesDigestMetric"/> for webhook <c>{{metric}}</c>, routes,
    /// mute rules and history grids.
    /// </summary>
    internal const string AnalysisSinglesDigestTitle = "Daily Digest";

    /// <summary>Fleet-level key, non-numeric so it never collides with a real server_id (the
    /// <see cref="DiskKey"/> shape).</summary>
    private const string AnalysisSinglesDigestKey = "singlesdigest";

    /// <summary>
    /// Daily, and the interval is also the trailing span each post covers (the rollup's reasoning). It exists because
    /// lone-fact anomaly pages are a document to read and not a card to act on (#3712). Findings are live on the web and
    /// MCP surfaces when they fire. Gated on delivered-today in the store like both siblings (#3580), under its own key.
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
    /// The server label for every FLEET-LEVEL store self-alert. It resolves to no monitored server
    /// (<c>DarlingServerResolver</c>, and the #1236 int.TryParse override no-ops on it).
    /// <c>DarlingTriageEndpoint.IsFleetLevelStoreServer</c> matches this exact text (#2768), so rename both together.
    /// <para>#3500: the default. <c>peers.storeName</c> overrides it through <see cref="EffectiveStoreLabel"/> and
    /// <see cref="_storeLabel"/>, the one seam every fire site reads.</para>
    /// </summary>
    internal const string StoreServerLabel = "Monitor Store";

    /// <summary>
    /// Resolves <c>peers.storeName</c> into the fleet-level label (#3500): the trimmed name, else
    /// <see cref="StoreServerLabel"/>. PURE and the ONLY place the fallback lives. A name spelled exactly as the
    /// constant resolves TO the constant, so fingerprints do not re-key.
    /// </summary>
    internal static string EffectiveStoreLabel(string? configuredStoreName)
    {
        var trimmed = (configuredStoreName ?? "").Trim();
        return trimmed.Length == 0 || string.Equals(trimmed, StoreServerLabel, StringComparison.Ordinal)
            ? StoreServerLabel
            : trimmed;
    }

    /// <summary>
    /// The label every fleet-level self-alert fires under (#3500). Resolved ONCE at construction because the peers
    /// block is file-only and restart-only.
    /// </summary>
    private readonly string _storeLabel;

    /// <summary>
    /// Delivery identity key for a fleet-level self-alert family (#3500): the family key under the shipped label, else
    /// <c>"label:family"</c>. The fingerprint fallback concatenates serverKey with the metric, so without the label two
    /// stores' work items collide (<c>WebhookAlertService.DerivePagerDutyDedupKey</c>). History is unaffected (#3456).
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

    /// <summary>True while the standing alert was sent before the start: the rule that caused it is not known, so only a report that
    /// judged every rule ends it.</summary>
    private volatile bool _customRuleHealthFromHistory;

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
    /// #5654: external alerts the drain could not deliver (expired, interrupted by a stopped run, or failed every send)
    /// inside <see cref="ExternalAlertsWindow"/>. A webhook automation key: keep it stable. The value is the row count.
    /// </summary>
    internal const string ExternalAlertsUndeliveredMetric = "External Alerts Undelivered";

    /// <summary>
    /// #6003: the last fallback for an investigation request that expires with no agent holding it, or runs out of claims without a report, when its
    /// route has no fallback route and no human channel. Raised once per request (the fallback mark is written before the send), with
    /// no resolution row. The request is the alert's incident, so per-incident cooldowns do not fold two requests on one
    /// server together. Returns what the channels did so the delivery pass can warn when none took it.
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
    /// How long a mute rule with NO expiry may be in force before this reports it (#3306). Seven days is the longest
    /// bound the mute dialog offers (<c>ViewerAppSettings.MuteRuleDefaultExpiration</c>), so a rule past it has outlasted
    /// every expiry the product offers. A constant because that setting is a Viewer UI preference the headless service
    /// does not have, and a store-backed knob needs a migration rung.
    /// </summary>
    internal static readonly TimeSpan StaleMuteAge = TimeSpan.FromDays(7);

    /// <summary>
    /// Re-fire interval while a stale rule remains, instead of the shared cooldown (at most 120 minutes): the fact
    /// changes over days, and a flood would push people to mute the only condition that reports stale mutes (#3348).
    /// Not configurable, for the <see cref="StaleMuteAge"/> reason.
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

    /// <summary>What differs between the two listeners' TLS alerts: the fleet key, the metric pair, and two nouns
    /// for the rendered text. <paramref name="Surface"/> is the listener as a sentence noun ("web dashboard"),
    /// <paramref name="Endpoint"/> is the network-facing endpoint that falls to loopback-only ("LAN dashboard").
    /// Everything else is shared, so a change to one listener's alert is a change to both.</summary>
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

    /// <summary>The listener keys whose standing alert was sent before the start, so only a settled host ends it.</summary>
    private readonly ConcurrentDictionary<string, bool> _listenerTlsCertFromHistory = new();

    /// <summary>The metric the web-dashboard TLS certificate expiry self-alert fires under (#3514). A WEBHOOK
    /// AUTOMATION KEY like its siblings — a const, stable across releases. State-only in the numeric columns:
    /// an expiry is a DATE, an identity rather than a quantity (the <see cref="StoreUpgradeMetric"/> precedent),
    /// so the human-readable expiry rides the text and no measurement column turns negative the day it matters.</summary>
    internal const string WebTlsCertExpiryMetric = "Web TLS Certificate Expiring";

    /// <summary>The resolution title recorded when the served certificate is healthy again — renewed past the
    /// warning window, or TLS no longer configured. Carries a recognized resolution suffix ("Renewed") so
    /// <c>AlertMetricClassifier.IsResolution</c> styles it green.</summary>
    internal const string WebTlsCertRenewedMetric = "Web TLS Certificate Renewed";

    /// <summary>The MCP endpoint's TLS certificate expiry metric (#5288), the web metric's twin. A webhook automation
    /// key with its OWN string so a mute rule or webhook route for the web alert never covers the MCP one.
    /// State-only in the numeric columns, for the <see cref="WebTlsCertExpiryMetric"/> reason.</summary>
    internal const string McpTlsCertExpiryMetric = "MCP TLS Certificate Expiring";

    /// <summary>The resolution title for <see cref="McpTlsCertExpiryMetric"/>, recorded when the MCP endpoint is
    /// serving a healthy certificate again or no longer serves one to watch. Carries the recognized "Renewed"
    /// resolution suffix, like <see cref="WebTlsCertRenewedMetric"/>.</summary>
    internal const string McpTlsCertRenewedMetric = "MCP TLS Certificate Renewed";

    /// <summary>How long before expiry this begins to warn: the same window as the web host's startup log
    /// (<see cref="Hosting.DarlingWebTls.ExpiryWarningDays"/>), shared by the MCP listener's alert (#5288)
    /// because the same <c>DarlingWebTls</c> code judges both certificates.</summary>
    internal static readonly TimeSpan WebTlsCertWarnWindow = TimeSpan.FromDays(Hosting.DarlingWebTls.ExpiryWarningDays);

    /// <summary>How long this condition waits before re-stating itself inside the warning window. Daily, for the
    /// <see cref="StaleMuteRefire"/> reason: an expiry date is identical every sweep. Each listener re-states on its own
    /// stamp (#5288).</summary>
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
    /// #3816: metric for a dead or hung continuous-aggregate refresh policy. Separate from
    /// <see cref="CompressionJobMetric"/> because a metric name is a persisted identity (history, mutes, routes, triage
    /// map) and muting one must not mute the other. One tier per name: always Critical, and
    /// <see cref="RetentionJobStuckMetric"/> always Warning, so <c>AlertSeverity.ForMetric</c> matches (#3635).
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

    /// <summary>Prefixes the retention-job alert serverKey. Not <c>RetentionHoldKeyPrefix</c> ("retentionhold:"): a held
    /// tier and a dead job are different conditions, and a shared key would let one resolve the other's alert row.</summary>
    private const string RetentionKeyPrefix = "retentionjob:";

    /// <summary>#8302: the metric a daily rollup fires under when its newest materialized bucket is more than
    /// <see cref="TimescaleSupport.DailyRollupStaleAfterSpanFor"/> behind its source's. Not
    /// <see cref="RefreshJobStuckMetric"/>: the job is not hung, so the stuck-job re-arm does not apply, and it is a
    /// Warning where that family is Critical (one name per tier, #3635).</summary>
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
    /// #3816: metric for a policy job that failed since the previous hourly sample with last run <c>Failed</c>. A
    /// retrying job is alive, so the stuck arms stay silent and #2136 and #2813 do not judge it. INFORMATION tier via
    /// <c>AlertSeverity.ForMetric</c>: read the PostgreSQL log.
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
    /// #2813 WARNING tier, SHIPPED DEFAULT: how many times its configured horizon a HELD tier must be holding before the
    /// hold is reported. The live value is store-backed (#3297, V119) and read through <see cref="_retentionHoldWarnRatio"/>,
    /// so this is the seed and the unsupplied-seam fallback. The bounding measurement lives on
    /// <see cref="TimescaleSupport.RetentionHoldWarnRatioDefault"/>.
    /// </summary>
    internal const double RetentionHoldWarnRatio = TimescaleSupport.RetentionHoldWarnRatioDefault;

    /// <summary>#2813 CRITICAL tier, SHIPPED DEFAULT: double the warning ratio, and store-backed since V119
    /// for its sibling's reason. The live value is <see cref="_retentionHoldCriticalRatio"/>.</summary>
    internal const double RetentionHoldCriticalRatio = TimescaleSupport.RetentionHoldCriticalRatioDefault;

    /// <summary>#3297: the Retention Held WARNING tier, read live through the by-reference settings seam (the clamp lives
    /// on <c>DarlingAlertSettings</c>). Every decision AND every threshold the message states goes through these seams,
    /// so <c>get_alert_settings</c> and the alert agree.</summary>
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

    /// <summary>The channel keys this process announced or closed before it could read which alerts an earlier process left open.
    /// The history says nothing newer about them. Null once that read succeeded.</summary>
    private HashSet<string>? _notificationChannelsJudgedBeforeSeed = new(StringComparer.Ordinal);

    /// <summary>How long a failed read of those alerts waits for the next one. The sweep runs far more often.</summary>
    private static readonly TimeSpan NotificationChannelSeedRetryDelay = TimeSpan.FromMinutes(1);

    private DateTime _nextNotificationChannelSeedUtc = DateTime.MinValue;

    /// <summary>The #4750 alert metric name — a WEBHOOK AUTOMATION KEY like its siblings, so it must stay
    /// stable across releases. Its value is the channel's failure count, a whole number.</summary>
    internal const string NotificationChannelFailingMetric = "Notification Channel Failing";

    /// <summary>The resolution title <see cref="NotificationChannelFailingMetric"/> clears with. Carries the
    /// recognized "Recovered" suffix so the shared <c>AlertMetricClassifier.IsResolution</c> styles it green.</summary>
    internal const string NotificationChannelRecoveredMetric = "Notification Channel Recovered";

    /// <summary>Prefixes the fleet-level notification-channel alert serverKey so it never parses as a server_id.</summary>
    private const string NotificationChannelKeyPrefix = "notificationchannel:";

    /// <summary>
    /// Source of the webhook channels' consecutive failure counts (#4750), wired to the <see cref="WebhookAlertService"/>
    /// the deliverer sends through. Counts only, see <see cref="WebhookAlertService.GetChannelFailureCounts"/>.
    /// Unsupplied reads as no channels.
    /// </summary>
    private readonly Func<IReadOnlyList<WebhookChannelFailureCount>> _webhookChannelFailures;

    /* -------- the store's own TOAST slack and checkpointer (#3783) -------- */

    /* Store TOAST Slack edge state (#3783). FLEET-level (the dimensions are the store's own tables), MULTI-keyed
       by dimension table name (two today: query_text_dim, query_plan_dim), STANDING like Retention Held:
       active flag + a DAILY re-fire while a dimension's TOAST file stays under-utilised past the floor, one
       "Store TOAST Slack Cleared" resolution when the reclaim lands (or the file drops under the floor). */
    private readonly ConcurrentDictionary<string, bool> _activeToastSlack = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, DateTime> _lastToastSlackAlert = new(StringComparer.Ordinal);

    /// <summary>The #3783 TOAST-slack metric. A webhook automation key: keep it stable. No severity override, so the
    /// declared INFO arm in <c>AlertSeverity.ForMetric</c> styles it: reclaiming disk is a maintenance-window choice, not a
    /// page. Classified as a percent by the value it carries.</summary>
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
    /// Under this utilisation a dimension's TOAST file is SLACK (#3783): 50 %, the point where a VACUUM FULL rebuild
    /// (which copies live data to a fresh file) costs less disk than the slack it returns. A constant, not a knob, since
    /// a knob needs a migration rung. Paired with <see cref="ToastSlackFileFloorBytes"/> so a small dimension is never a finding.
    /// </summary>
    internal const double ToastSlackUtilisationBarPercent = 50.0;

    /// <summary>
    /// File-size floor under which slack is not reported (#3783): 10 GiB. Smaller slack is not worth an ACCESS EXCLUSIVE
    /// lock on the plan dimension to recover. Not a knob, for <see cref="ToastSlackUtilisationBarPercent"/>'s reason.
    /// </summary>
    internal const long ToastSlackFileFloorBytes = 10L << 30;

    /// <summary>
    /// Daily re-state while a file stays slack, the <see cref="StaleMuteRefire"/> reasoning: utilisation moves over days and
    /// is returned only by a VACUUM FULL the operator schedules.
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

    /// <summary>The #3783 checkpointer metric. A webhook automation key: keep it stable. No severity override, so the
    /// declared INFO arm styles it (the <see cref="ToastSlackMetric"/> reason). The value is how many store operations
    /// suffered inside a checkpoint sync of at least <see cref="CheckpointSyncBarMs"/>, against a threshold of one (#9549).
    /// A fire on the requested arm alone carries the interval's average sync ms per checkpoint (#4037) as attribution.</summary>
    internal const string CheckpointerPressureMetric = "Store Checkpointer Pressure";

    /// <summary>The resolution title when an interval reads clean again. "Recovered" for the classifier.</summary>
    internal const string CheckpointerPressureRecoveredMetric = "Store Checkpointer Pressure Recovered";

    /// <summary>The fixed key for the fleet-level checkpointer edge (not a real server); non-numeric so the
    /// deliverer's #1236 int.TryParse override no-ops on it exactly like <see cref="DiskKey"/>.</summary>
    private const string CheckpointerKey = "checkpointer";

    /// <summary>
    /// Sync duration a checkpoint is judged against, in ms: the MCP host's and alert pass's read deadline (#3783, #4037).
    /// <para>A floor for attribution, not a breach (#9549): alert only when a store read or write suffered during such a
    /// sync, or a checkpoint was requested. With every <c>*_flush_after</c> 0 (Windows) the whole write lands on fsync.</para>
    /// <para>A requested checkpoint has no threshold, and the counters do not say what requested it (#4758). Both arms
    /// judge only intervals with no postmaster restart (#3955).</para>
    /// </summary>
    internal const long CheckpointSyncBarMs = 10_000;

    /// <summary>#2136: the Warning tier's percent-of-cadence threshold, read live through the same
    /// by-reference settings seam as the AG thresholds (the clamp lives on DarlingAlertSettings).
    /// The Critical tier is FIXED at 100: a job outrunning its own cadence compounds refresh lag.</summary>
    private readonly Func<int> _storeJobCadenceWarnPercent;

    /* Availability Group edge state (#991), keyed by the AG grain with no serverId (#1696) — an AG condition
       is per replica (group id + replica) or per database (group id + database + replica), not per server, so one
       server's two lagging databases must track (and recover) independently. Only the alert HISTORY is per server: every
       AG alert fires under the real server_id as its serverKey, so per-server delivery overrides (#1236), mute
       rules and history correlation keep working; the AG grain lives in the alert text. In-memory like every
       sibling condition — the restart replay protection is the deliverer's history-seeded cooldown. */
    private readonly ConcurrentDictionary<string, string> _agReplicaRole = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, string> _agReplicaConnectedState = new(StringComparer.Ordinal);

    /* #12592: the replicas whose first reading this process has seen (kept through Forget, so the history answers once), and
       the open-disconnect history of every server, read once. */
    private readonly ConcurrentDictionary<string, bool> _agReplicaBaselined = new(StringComparer.Ordinal);
    private Lazy<Task<AlertHistoryStanding>>? _agDisconnectStanding;

    /* #13872: per replica, the incident identity its open disconnect was sent under. An incident opened before the identity held
       the group id is repeated and closed under the one it has. */
    private readonly ConcurrentDictionary<string, string> _agOpenDisconnectIdentity = new(StringComparer.Ordinal);

    /* #13872: the alert key of each group id, and the one each server last used for a group name (AgGroupKey). */
    private readonly ConcurrentDictionary<string, string> _agKeyOfGroupId = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<(int ServerId, string AgName), string> _agLastKeySeen = new();
    private readonly ConcurrentDictionary<string, bool> _activeAgSyncBehind = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, DateTime> _lastAgSyncBehindAlert = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, bool> _agDatabaseSuspended = new(StringComparer.Ordinal);

    private readonly OpenAlertServers _openAlertServers = new();

    /* #12342: distributed AG link alert state, keyed by the LINK (_dagLinkKeys), with no serverId, like the AG state above, so
       the authority can move between the global primary and the forwarder without re-baselining. */
    private readonly DagLinkKeys _dagLinkKeys = new();
    private readonly ConcurrentDictionary<string, DateTime> _lastDagDisconnectAlert = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, DateTime> _lastDagNotHealthyAlert = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, DateTime> _lastDagLagAlert = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, bool> _activeDagDisconnected = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, bool> _activeDagNotHealthy = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, bool> _activeDagLag = new(StringComparer.Ordinal);

    /// <summary>The time of the newest lag snapshot that was behind, per link. A role read before it does not end the lag.</summary>
    private readonly ConcurrentDictionary<string, DateTime> _dagLagBehindUtc = new(StringComparer.Ordinal);

    /// <summary>The links whose open history row was looked for, by metric, server and <see cref="AgAlertContexts.LinkSubject"/>.</summary>
    private readonly ConcurrentDictionary<(string Metric, int ServerId, string Subject), bool> _dagHistoryRead = new();

    /// <summary>Which monitored server judges each distributed availability group link (#12342), by link key, as <c>_agAuthority</c> does for an AG.</summary>
    private readonly ConcurrentDictionary<string, (int ServerId, AgVantage Vantage, DateTime SeenUtc)> _dagAuthority =
        new(StringComparer.Ordinal);

    internal const string DagLinkDisconnectedMetric = DagAlertPolicy.LinkDisconnectedMetric;
    internal const string DagLinkNotHealthyMetric = DagAlertPolicy.LinkNotHealthyMetric;
    internal const string DagLagMetric = DagAlertPolicy.LagMetric;

    /// <summary>Which monitored server judges each Availability Group, by the group's id (<c>AgGroupKey</c>), and how good its
    /// view is (#1696). One owner per AG
    /// stops a fully-monitored 3-node AG reporting one failover three times, and a strictly better vantage (a secondary
    /// yielding to the primary) takes over. Fleet-level, so <see cref="Forget"/> deliberately does not drop it.</summary>
    private readonly ConcurrentDictionary<string, (int ServerId, AgVantage Vantage, DateTime SeenUtc)> _agAuthority =
        new(StringComparer.Ordinal);

    /// <summary>How many times each server has been forgotten (#4795), 0 when never. The store-alert sweep captures it
    /// before its first read and passes it to each judgment (<see cref="GenerationOf"/>), so a sweep still reading when its
    /// server is gone cannot claim AG authority or stamp state for a later re-add to inherit.</summary>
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
    internal const string AgDataMovementResumedMetric = "AG Data Movement Resumed";

    /// <summary>
    /// Separates the parts of a composite AG state key. A UNIT SEPARATOR (U+001F) because delimited SQL Server
    /// identifiers can contain any printable character. Never logged or displayed.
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
    /// When collection-stopped began watching a server that left the monitored set and came back (#4757).
    /// <see cref="Forget"/> writes <see cref="Unstamped"/> and the next pass replaces it with its own time. A re-enabled
    /// server keeps its old <c>collection_log</c> rows and would otherwise be judged from the service start and page at once.
    /// Absent means the service start. Not persisted.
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
        Func<int>? reportFailureLookbackMinutes = null,
        Func<bool>? agentAlertFiredEnabled = null)
    {
        /* #14043: unsupplied behaves like a store at its shipped default: Agent Alert Fired is off. */
        _agentAlertFiredEnabled = agentAlertFiredEnabled ?? (() => false);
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
    /// A store read through the alert pass's shared retry (#3854): on a command timeout only, re-asked once after
    /// <see cref="DarlingAlertReadAdapter.AlertPassRetryDelaySeconds"/> and tallied on <see cref="_readFailures"/>.
    /// <para><see cref="DarlingAlertReadAdapter.IsCommandTimeout"/> matches a <see cref="TimeoutException"/> only: not the
    /// store's <c>statement_timeout</c> (SQLSTATE <c>57014</c>), pass cancellation or a reset socket.</para>
    /// <para>Each read is a non-async forwarder over a <c>…CoreAsync</c> sibling, the shape
    /// <c>EveryStoreReadOnTheEvaluator_GoesOutThroughTheSeam</c> derives from source.</para>
    /// </summary>
    /// <param name="serverId">
    /// The server whose bucket a retry lands in, keyed as <see cref="Key(int)"/> spells it.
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
    /// Where a SWALLOWED self-alert store read is counted (#3013), or null. Only conditions that READ the store here
    /// increment it. Fleet-scoped conditions receive their evidence as parameters and count at their own sites in
    /// <c>DarlingWorker</c>.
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
    /// Store-polled self-alerts for one server from <c>collection_log</c>, gated on the alerts switch and
    /// failure-isolated per condition. Collection-stopped runs for every server, connected or not. Capture-down only
    /// for a connected one.
    /// </summary>
    /// <param name="captureSessions">#8528: what the service's own ensure of the capture sessions found, judged beside the
    /// store's newest rows by <see cref="ApplyCaptureDownAsync"/>. Null is an empty report.</param>
    /// <param name="captureSessionsAfterRead">#8528: the report taken again after the capture read, since a run can set a
    /// hold and write its row meanwhile. Either report holding a capture holds it (<see cref="HeldByEither"/>).</param>
    /// <param name="agentActivityEnabled">#14086: whether <c>agent_activity</c> is on for the server. Its stored finding is not judged when it is off.</param>
    public async Task EvaluateStoreAlertsAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, bool connected, CancellationToken cancellationToken,
        CollectorTargetEngine engine = CollectorTargetEngine.SqlServer,
        CaptureSessionEnsureReport? captureSessions = null,
        Func<CaptureSessionEnsureReport>? captureSessionsAfterRead = null,
        bool agentActivityEnabled = true)
    {
        if (engine != CollectorTargetEngine.PostgreSql)
        {
            await ForgetAgentAlertFiredWhileOffAsync(postgres, serverId, serverName, cancellationToken);
        }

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

        /* Collection-stopped is judged at most once a CollectionStoppedCheckInterval (a check between two reads would measure
           staleness from an old success and fire early), whether or not the service has seen this server online this run (#4757): JudgeCollectionStopped measures staleness from the later of the last success and
           the moment the service began watching, so pre-restart / pre-re-add rows cannot false-alarm before
           the first fresh collection lands, and a server that stays down across a restart still fires. */
        var collectionReadClock = Stopwatch.StartNew();
        try
        {
            var checkedAt = _utcNow();
            if (!_lastCollectionStoppedCheck.TryGetValue(Key(serverId), out var lastCheck) || (checkedAt - lastCheck).Duration() >= CollectionStoppedCheckInterval)
            {
                /* #2107: store-backed window/threshold (clamped on read); the constants remain
                   only as the shipped defaults. */
                var (lastSuccess, recentRuns, recentSuccess) =
                    await ReadCollectionSignalsAsync(postgres, serverId, _settings.CollectionFailureThreshold, cancellationToken);
                collectionReadClock.Restart();
                await JudgeAndApplyCollectionStoppedAsync(
                    serverId, serverName, lastSuccess, recentRuns, recentSuccess, cancellationToken, sweepGeneration: generation);
                if (lastSuccess is not null)
                {
                    _lastCollectionStoppedCheck[Key(serverId)] = checkedAt;
                }
            }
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

        /* Agent Alert Fired (#14043): off by default. It judges captures already stored, so a server that has gone down since still reports them. */
        if (_agentAlertFiredEnabled() && engine != CollectorTargetEngine.PostgreSql)
        {
            var firedReadClock = Stopwatch.StartNew();
            try
            {
                await CheckAgentAlertsFiredAsync(postgres, serverId, serverName, cancellationToken, sweepGeneration: generation);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                _logger?.LogError(ex, "[{Server}] Agent-alert-fired self-alert failed after {ElapsedMs} ms: {Message}", serverName, firedReadClock.ElapsedMilliseconds, ex.Message);
                _readFailures?.RecordReadFailure(Key(serverId), AgentAlertFiredReadName, firedReadClock.ElapsedMilliseconds);
            }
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
                /* #11361: the Severe Error alert covers what its collected sources let it page on for this server (severity 19 from the default trace, #14009), and Agent Alert Fired covers alerts without an operator (#14043). The
                   one resolver the other surfaces use, so the alert and the card agree. A capture-less pass judges nothing, so it asks nothing. */
                var coverage = read is null
                    ? default
                    : await SevereErrorCoverage.ReadAgentAlertCoverageForServerAsync(postgres, serverId, _utcNow(), DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds, cancellationToken);
                agentAlertReadClock.Restart();
                await ApplyAgentAlertSetupAsync(serverId, serverName, read, cancellationToken, sweepGeneration: generation, coverage: coverage);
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

        if (engine != CollectorTargetEngine.PostgreSql)
        {
            var agentIdentityClock = Stopwatch.StartNew();
            try
            {
                await CheckAgentIdentitiesAsync(postgres, serverId, serverName, cancellationToken, sweepGeneration: generation);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                _logger?.LogError(ex, "[{Server}] Agent-identity self-alert failed after {ElapsedMs} ms: {Message}", serverName, agentIdentityClock.ElapsedMilliseconds, ex.Message);
                _readFailures?.RecordReadFailure(Key(serverId), AgentIdentityReadName, agentIdentityClock.ElapsedMilliseconds);
            }

            var agentActivityClock = Stopwatch.StartNew();
            try
            {
                if (agentActivityEnabled)
                {
                    await CheckAgentActivityAsync(postgres, serverId, serverName, cancellationToken, sweepGeneration: generation);
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                _logger?.LogError(ex, "[{Server}] Agent-activity self-alert failed after {ElapsedMs} ms: {Message}", serverName, agentActivityClock.ElapsedMilliseconds, ex.Message);
                _readFailures?.RecordReadFailure(Key(serverId), AgentActivityReadName, agentActivityClock.ElapsedMilliseconds);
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
                    await ApplyAgReplicaHealthAsync(serverId, serverName, replicas, cancellationToken, sweepGeneration: generation, snapshotUtc: replicaTimeUtc);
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
                    await ApplyDagLinkHealthAsync(serverId, serverName, links, cancellationToken, sweepGeneration: generation, snapshotUtc: linkTimeUtc);
                    agReadClock.Restart();
                }

                var (dagDatabaseTimeUtc, dagDatabases) = await ReadLatestDagDatabaseStatesAsync(postgres, serverId, cancellationToken);
                agReadClock.Restart();
                if (IsFresh(dagDatabaseTimeUtc))
                {
                    await ApplyDagLagAsync(serverId, serverName, dagDatabases, cancellationToken, sweepGeneration: generation, snapshotUtc: dagDatabaseTimeUtc);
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
}
