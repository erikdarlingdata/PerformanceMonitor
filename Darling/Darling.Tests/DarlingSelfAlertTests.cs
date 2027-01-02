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
using System.Globalization;
using System.Reflection;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Pins Stage 4 of the Darling control plane — the SERVICE's self-alerts
/// (<see cref="DarlingSelfAlertEvaluator"/>). The pure detection (<c>IsCollectionStopped</c>) and the
/// EDGE behavior (fire once on the transition, not every sweep; write the resolution history row on
/// recovery) are tested ungated against a recording deliverer + fake history store + a controllable
/// clock; the two collection_log reads run against a real Postgres gated on <c>DARLING_TEST_PG</c>
/// (skipped otherwise), mirroring <see cref="DarlingAlertingTests"/>.
/// </summary>
[Collection("live-postgres")]
public sealed class DarlingSelfAlertTests
{
    private const int ServerId = 424242;
    private const string Key = "424242";
    private const string Name = "SELF-ALERT-SRV";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    /* ---------------- fakes ---------------- */

    internal sealed class FakeSettings : IAlertEngineSettings
    {
        public bool AlertsEnabled { get; set; } = true;
        public bool CpuEnabled { get; set; }
        public bool BlockingEnabled { get; set; } = true;
        public bool DeadlockEnabled { get; set; } = true;
        public bool PoisonWaitEnabled { get; set; }
        public bool RunnableQueueEnabled { get; set; }
        public int RunnableQueueWarningPerScheduler { get; set; } = 8;
        public int RunnableQueueCriticalPerScheduler { get; set; } = 16;
        /* #10153: off, the shipped default; bars and window at their shipped defaults. */
        public bool WaitPileupEnabled { get; set; }
        public int WaitPileupWarningRequests { get; set; } = WaitPileupEvaluator.DefaultWarningRequests;
        public int WaitPileupCriticalRequests { get; set; } = WaitPileupEvaluator.DefaultCriticalRequests;
        public int WaitPileupWindowMinutes { get; set; } = WaitPileupEvaluator.DefaultWindowMinutes;
        public bool ClientTimeoutsEnabled { get; set; }
        public int ClientTimeoutsWarningPerMinute { get; set; } = 10;
        public int ClientTimeoutsCriticalPerMinute { get; set; } = 60;
        public int ClientTimeoutsWarningMultiple { get; set; } = 3;
        public int ClientTimeoutsCriticalMultiple { get; set; } = 10;
        public bool LongRunningQueryEnabled { get; set; }
        public bool TempDbSpaceEnabled { get; set; }
        public bool TempDbGrowthFitEnabled { get; set; } = true;
        public bool LowDiskEnabled { get; set; }
        public bool LongRunningJobEnabled { get; set; }
        public bool FailedJobEnabled { get; set; }
        public bool PvsEnabled { get; set; }
        public bool DatabaseStateEnabled { get; set; }
        public bool ForcePlanFailureEnabled { get; set; } = true;
        public int CpuThresholdPercent { get; set; } = 80;
        public int BlockingCountThreshold { get; set; } = 1;
        public int BlockingWaitSecondsThreshold { get; set; }
        public int DeadlockCountThreshold { get; set; } = 1;
        public DeadlockRateThresholds DeadlockRateThresholds => DeadlockRateThresholds.Default;
        public int PoisonWaitThresholdMs { get; set; } = 500;
        public int LongRunningQueryThresholdMinutes { get; set; } = 30;
        public int LongRunningQueryMaxResults { get; set; } = 5;
        public bool LongRunningQueryExcludeSpServerDiagnostics { get; set; } = true;
        public bool LongRunningQueryExcludeWaitFor { get; set; } = true;
        public bool LongRunningQueryExcludeBackups { get; set; } = true;
        public bool LongRunningQueryExcludeMiscWaits { get; set; } = true;
        public bool LongRunningQueryExcludeCdc { get; set; } = true;
        /* #3653 (A5, Q5): the opt-out knob, empty in the fakes — every session evaluated; the hosts seed it, the engine does not. */
        public IReadOnlyList<string> LongRunningQueryExcludedProgramNamePrefixes { get; set; } = Array.Empty<string>();
        public IReadOnlyList<string> LongRunningQueryExcludedLogins { get; set; } = Array.Empty<string>();
        public int TempDbSpaceThresholdPercent { get; set; } = 80;
        public int LowDiskThresholdPercent { get; set; } = 10;
        public int LowDiskThresholdGb { get; set; } = 5;
        /* #2107: the previously-hardcoded knobs, at their shipped defaults. */
        public int DiskCriticalFreePercent { get; set; } = 3;
        public int DiskCriticalFreeGb { get; set; } = 2;
        public int SelfDiskFreeWarnPercent { get; set; } = 10;
        public int SelfDiskFreeWarnGb { get; set; } = 50;
        public int CollectionStaleMinutes { get; set; } = 30;
        public int CollectionFailureThreshold { get; set; } = 10;
        public int PvsThresholdPercent { get; set; } = 40;
        public int PvsFloorGb { get; set; } = 1;

        /* #2349: OFF in the fakes so existing expectations are untouched. */
        public bool FileGrowthEnabled { get; set; }
        public int FileGrowthRiseMb { get; set; } = 10240;
        public int FileGrowthVolumePercent { get; set; } = 60;
        public int FileGrowthLookbackMinutes { get; set; } = 60;
        public int LongRunningJobMultiplier { get; set; } = 3;
        public int LongRunningJobMaxMinutes { get; set; }
        public int FailedJobLookbackMinutes { get; set; } = 60;
        public int CooldownMinutes { get; set; } = 5;
        public List<string> ExcludedDatabasesList { get; } = new();
        public IReadOnlyList<string> ExcludedDatabases => ExcludedDatabasesList;
        public IReadOnlyList<string> ExcludedVolumes { get; } = new List<string>();
        public CpuAlertMode CpuAlertMode { get; set; } = CpuAlertMode.TotalServer;
    }

    /// <summary>
    /// #6034: the outcomes a <see cref="RecordingDeliverer"/> has seen. The fleet pass adds from its own thread while a test
    /// polls the list from the test thread; a bare <c>List&lt;T&gt;</c> bumps its size before it stores the element, so
    /// that poll could see a null <see cref="AlertOutcome"/> (a NullReferenceException in the poll lambda). Every write and
    /// every read here holds one lock, and an enumeration walks a snapshot, so a poll sees whole outcomes only and never
    /// throws "collection was modified".
    /// </summary>
    internal sealed class OutcomeLog : IReadOnlyList<AlertOutcome>
    {
        private readonly object _gate = new();
        private readonly List<AlertOutcome> _items = new();

        public void Add(AlertOutcome outcome)
        {
            lock (_gate)
            {
                _items.Add(outcome);
            }
        }

        public void Clear()
        {
            lock (_gate)
            {
                _items.Clear();
            }
        }

        public int Count
        {
            get
            {
                lock (_gate)
                {
                    return _items.Count;
                }
            }
        }

        public AlertOutcome this[int index]
        {
            get
            {
                lock (_gate)
                {
                    return _items[index];
                }
            }
        }

        public IEnumerator<AlertOutcome> GetEnumerator()
        {
            AlertOutcome[] snapshot;
            lock (_gate)
            {
                snapshot = _items.ToArray();
            }

            return ((IEnumerable<AlertOutcome>)snapshot).GetEnumerator();
        }

        System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator() => GetEnumerator();
    }

    internal sealed class RecordingDeliverer : IAlertDeliverer
    {
        public OutcomeLog Outcomes { get; } = new();

        /// <summary>#5481 round 2: when set, every outcome is also handed to this deliverer (a live test gives it the
        /// production <c>DarlingAlertDeliverer</c> over the real history writer), and its report is returned.</summary>
        public IAlertDeliverer? Inner { get; set; }

        public async Task DeliverAsync(AlertOutcome outcome, CancellationToken cancellationToken = default)
        {
            Outcomes.Add(outcome);
            if (Inner is not null)
            {
                await Inner.DeliverAsync(outcome, cancellationToken);
            }
        }

        /* #3580: DeliverAndReportAsync is REQUIRED on the seam rather than defaulted (CONTRIBUTING, Two-Store
           Parity), so every fake answers it by hand. This one reports nothing: null is "unreported", which the
           two daily documents treat as delivered, exactly as every fire before #3580 was. */
        public async Task<AlertDelivery?> DeliverAndReportAsync(AlertOutcome outcome, CancellationToken cancellationToken = default)
        {
            if (Inner is not null)
            {
                Outcomes.Add(outcome);
                return await Inner.DeliverAndReportAsync(outcome, cancellationToken);
            }

            await DeliverAsync(outcome, cancellationToken);
            return null;
        }
    }

    internal sealed class FakeHistoryStore : IAlertHistoryStore
    {
        public List<AlertHistoryRecord> Records { get; } = new();

        public Task RecordAlertAsync(AlertHistoryRecord record)
        {
            Records.Add(record);
            return Task.CompletedTask;
        }

        /// <summary>#7068: the open fire row the history answers <c>GetOpenFireAsync</c> with (null: none), and the metrics asked.</summary>
        public AlertHistoryFire? OpenFire { get; set; }

        public List<string> OpenFireAsked { get; } = new();

        /// <summary>#7068: when set, the open fire per (server key, metric) instead of <see cref="OpenFire"/>; a failing read when
        /// <see cref="OpenFireThrows"/>. Every question is kept in <see cref="OpenFireQuestions"/> with the resolution titles asked.</summary>
        public Func<string, string, AlertHistoryFire?>? OpenFireFor { get; set; }

        public bool OpenFireThrows { get; set; }

        public List<(string ServerKey, string Metric, string[] Titles)> OpenFireQuestions { get; } = new();

        public Task<AlertHistoryFire?> GetOpenFireAsync(
            string serverId, string metricName, IReadOnlyList<string> resolutionMetricNames, DateTime? sinceUtc, DateTime? untilUtc, bool countMuted = true)
        {
            OpenFireAsked.Add(metricName);
            OpenFireQuestions.Add((serverId, metricName, resolutionMetricNames.ToArray()));
            if (OpenFireThrows)
            {
                throw new InvalidOperationException("history is down");
            }

            return Task.FromResult(OpenFireFor is null ? OpenFire : OpenFireFor(serverId, metricName));
        }

        /// <summary>#7068: every fire and clear the history answers <c>GetStandingAsync</c> with, per (server key, metric); when null the
        /// standing read is the one open fire above.</summary>
        public Func<string, string, AlertHistoryStanding>? StandingFor { get; set; }

        /// <summary>When set, the store that answers the standing read, its time range included.</summary>
        public IAlertHistoryStore? StandingFrom { get; set; }

        public async Task<AlertHistoryStanding> GetStandingAsync(
            string serverId, string metricName, IReadOnlyList<string> resolutionMetricNames, DateTime? sinceUtc, DateTime? untilUtc, bool countMuted = true)
        {
            if (StandingFrom is not null)
            {
                return await StandingFrom.GetStandingAsync(serverId, metricName, resolutionMetricNames, sinceUtc, untilUtc, countMuted);
            }

            if (StandingFor is null)
            {
                return AlertHistoryStanding.Of(await GetOpenFireAsync(serverId, metricName, resolutionMetricNames, sinceUtc, untilUtc, countMuted));
            }

            OpenFireQuestions.Add((serverId, metricName, resolutionMetricNames.ToArray()));
            if (OpenFireThrows)
            {
                throw new InvalidOperationException("history is down");
            }

            return StandingFor(serverId, metricName);
        }

        /// <summary>A store-wide alert's exact key is answered like a server key.</summary>
        public Task<AlertHistoryStanding> GetKeyedStandingAsync(
            string alertKey, string metricName, IReadOnlyList<string> resolutionMetricNames, DateTime? sinceUtc, DateTime? untilUtc, bool countMuted = true) =>
            GetStandingAsync(alertKey, metricName, resolutionMetricNames, sinceUtc, untilUtc, countMuted);

        /// <summary>#14333: the keys the history holds an open fire row for.</summary>
        public List<string> OpenKeys { get; } = new();

        public Task<IReadOnlyList<string>> GetOpenAlertKeysAsync(
            string alertKeyPrefix, string metricName, IReadOnlyList<string> resolutionMetricNames, DateTime untilUtc) =>
            OpenFireThrows
                ? throw new InvalidOperationException("history is down")
                : Task.FromResult<IReadOnlyList<string>>(OpenKeys.Where(k => k.StartsWith(alertKeyPrefix, StringComparison.Ordinal)).ToList());

        /// <summary>#12592: the server keys whose <see cref="StandingFor"/> answers the read across servers holds together.</summary>
        public string[] ServerKeysWithHistory { get; set; } = { "424242" };

        public Task<AlertHistoryStanding> GetStandingAcrossServersAsync(
            string metricName, IReadOnlyList<string> resolutionMetricNames, DateTime? sinceUtc, DateTime? untilUtc, bool countMuted = true)
        {
            OpenFireQuestions.Add(("*", metricName, resolutionMetricNames.ToArray()));
            if (OpenFireThrows)
            {
                throw new InvalidOperationException("history is down");
            }

            var held = StandingFor is null
                ? Array.Empty<AlertHistoryStanding>()
                : ServerKeysWithHistory.Select(key => StandingFor(key, metricName)).ToArray();
            return Task.FromResult(new AlertHistoryStanding(
                held.SelectMany(s => s.Fires).OrderByDescending(f => f.FireAtUtc).ToList(), held.SelectMany(s => s.Clears).ToList()));
        }

        public Task<DateTime?> GetLastEmailSentUtcAsync(string serverId, string metricName, string? dedupKey = null) =>
            Task.FromResult<DateTime?>(null);

        public Task<DateTime?> GetLastWebhookSentUtcAsync(string serverId, string metricName, string? dedupKey = null) =>
            Task.FromResult<DateTime?>(null);

        public Task<DateTime?> GetLastAlertTimeAsync(string serverId, string metricName, string? dedupKey = null) =>
            Task.FromResult<DateTime?>(null);
        public Task<DateTime?> GetLastDeliveredPageUtcAsync(string serverId, string metricName) => Task.FromResult<DateTime?>(null);
    }

    /// <summary>
    /// Minimal ILogger that records level + formatted message. #1681 pins that a self-alert FIRING reaches the
    /// service log, which for a long time only recoveries did.
    /// </summary>
    internal sealed class CapturingLogger : Microsoft.Extensions.Logging.ILogger
    {
        /// <summary>Each entry's exception is the object handed to the logger (the <c>LogError(ex, ...)</c>
        /// overload), null when a call passed only text, so a test can tell the two apart.</summary>
        public List<(Microsoft.Extensions.Logging.LogLevel Level, string Message, Exception? Exception)> Entries { get; } = new();

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(Microsoft.Extensions.Logging.LogLevel logLevel) => true;

        public void Log<TState>(
            Microsoft.Extensions.Logging.LogLevel logLevel,
            Microsoft.Extensions.Logging.EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter) =>
            Entries.Add((logLevel, formatter(state, exception), exception));
    }

    /// <summary>One evaluator + fakes + a controllable clock per test.</summary>
    internal sealed class Harness
    {
        public FakeSettings Settings { get; } = new();
        public RecordingDeliverer Deliverer { get; } = new();
        public FakeHistoryStore History { get; } = new();
        public bool Muted { get; set; }

        /// <summary>When set, the mute check throws — simulates a broken mute rule's Matches() to prove the
        /// evaluation isolates it (a throw here must never propagate out and stop collection).</summary>
        public bool MuteThrows { get; set; }

        /// <summary>The V20 connection-change notify gate, read live by the evaluator's connect edge (default on).</summary>
        public bool NotifyConnectionChanges { get; set; } = true;

        /// <summary>#1659 opt-ins (V33), read live like the V20 gate. Defaults off = classic edge-only.</summary>
        public bool NotifyConnectionDownAtStartup { get; set; }
        public int ConnectionRefireMinutes { get; set; }

        /// <summary>#991 Availability Group knobs (V35), read live like the V20 gate. Defaults are the shipped
        /// V35 DDL defaults: family on, lag trigger at 300s, redo-queue trigger off.</summary>
        public bool NotifyAgHealth { get; set; } = true;
        public int AgLagAlertSeconds { get; set; } = 300;
        public long AgRedoQueueAlertKb { get; set; }

        /// <summary>#1696 (V37): AG disconnect re-fire minutes. Default 0 = off, the shipped behavior.</summary>
        public int AgDisconnectRefireMinutes { get; set; }

        /// <summary>#2136 (V57): the Store Job Over Cadence warning percent. Default is the shipped one,
        /// taken from the product rather than restated — a literal here would let the harness agree with a
        /// frozen default and hide exactly the drift #3060's pins exist to catch.</summary>
        public int StoreJobCadenceWarnPercent { get; set; } = TimescaleSupport.RefreshSlotPercentOfHourlyCadence;

        /// <summary>#3060: set false to build the evaluator with the knob seam UNSUPPLIED, so the
        /// constructor's own fallback is what judges. Otherwise that fallback is a product default no test
        /// ever reaches — the shape a stale literal survives in.</summary>
        public bool WireCadenceKnob { get; set; } = true;

        /// <summary>#3297 (V119): the Retention Held tiers. Defaults are the shipped pair, taken from the
        /// product rather than restated for the reason the cadence knob above is.</summary>
        public double RetentionHoldWarnRatio { get; set; } = TimescaleSupport.RetentionHoldWarnRatioDefault;
        public double RetentionHoldCriticalRatio { get; set; } = TimescaleSupport.RetentionHoldCriticalRatioDefault;

        /// <summary>#3297: set false to build the evaluator with BOTH retention-hold seams unsupplied, so
        /// the constructor's own fallbacks are what judge — the #3060 reasoning, applied to the seams this
        /// issue added.</summary>
        public bool WireRetentionHoldKnobs { get; set; } = true;

        /// <summary>#3500: the opt-in <c>peers.storeName</c>. Null (the default) builds the evaluator with
        /// the seam UNSUPPLIED — the shape of every install that never wrote the field — so the default
        /// harness IS the byte-identical arm every pre-#3500 pin in this suite runs on.</summary>
        public string? StoreName { get; set; }

        /// <summary>#3013: the swallowed-read counter, null by default so most pins build an evaluator that
        /// counts nothing (matching AlertEngineTests' ReadFailures seam). #4391 pins set it to see the Raw
        /// Purge Over Horizon read-failure count.</summary>
        public AlertReadFailureCounter? ReadFailures { get; set; }

        /// <summary>#6873: the three database protection switches, read live. Default off, the shipped default.</summary>
        public bool BackupOverdueEnabled { get; set; }
        public bool LogBackupOverdueEnabled { get; set; }
        public bool CheckDbOverdueEnabled { get; set; }
        public Func<DatabaseProtectionGlobalThresholds>? ProtectionThresholds { get; set; }
        /// <summary>#6874: the Agent Alert Gaps switch, read live. Default off, the shipped default.</summary>
        public bool AgentAlertSetupEnabled { get; set; }
        /// <summary>#14043: the Agent Alert Fired switch, read live. Default off, the shipped default.</summary>
        public bool AgentAlertFiredEnabled { get; set; }
        /// <summary>#6875: the Identity Capacity switch, read live. Default off, the shipped default. The bars default to 70 and 90, and an override
        /// resolver (wire, server key, database, global) replaces them for a scope.</summary>
        public bool IdentityCapacityEnabled { get; set; }
        public Func<string, string, string?, int, int>? ResolveThreshold { get; set; }
        /// <summary>#1119: the Report Failure switch and lookback, read live. Default off with the shipped lookback.</summary>
        public bool ReportFailureEnabled { get; set; }
        public int ReportFailureLookbackMinutes { get; set; } = ReportFailureAlert.DefaultLookbackMinutes;

        /// <summary>#1119: when set, the mute check answers per context (a rule that covers one report); otherwise <see cref="Muted"/> answers for all.</summary>
        public Func<AlertMuteContext, bool>? MuteWhen { get; set; }

        /// <summary>#1119: the digest rules' open window, per context (the reason it holds the fire, or null). Unset: no digest rule.</summary>
        public Func<AlertMuteContext, string?>? DigestWhen { get; set; }

        public DateTime Now { get; set; } = new(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc);

        /// <summary>#1681: captures what the evaluator writes to the service log, so the firing/recovery pair
        /// can be asserted rather than assumed.</summary>
        public CapturingLogger Log { get; } = new();

        public DarlingSelfAlertEvaluator Build()
        {
            var e = BuildCore();
            e.HoldSelfHealth = HoldSelfHealth;
            return e;
        }

        /// <summary>#7086: false (the default here) lets the self-health conditions page on a first breach, as the older tests
        /// in this file assume. The hold tests set it true.</summary>
        public bool HoldSelfHealth { get; set; }

        /// <summary>#9000: the Store Growth switch and floors the evaluator reads, at the shipped defaults.</summary>
        public StoreGrowthSettings StoreGrowth { get; set; } = new(true, 5, 2);

        private DarlingSelfAlertEvaluator BuildCore() => new(
            Settings, Deliverer, History,
            c => MuteThrows ? throw new InvalidOperationException("mute check boom") : MuteWhen?.Invoke(c) ?? Muted,
            logger: Log, utcNow: () => Now,
            notifyConnectionChanges: () => NotifyConnectionChanges,
            notifyConnectionDownAtStartup: () => NotifyConnectionDownAtStartup,
            connectionRefireMinutes: () => ConnectionRefireMinutes,
            notifyAgHealth: () => NotifyAgHealth,
            agLagAlertSeconds: () => AgLagAlertSeconds,
            agRedoQueueAlertKb: () => AgRedoQueueAlertKb,
            agDisconnectRefireMinutes: () => AgDisconnectRefireMinutes,
            storeJobCadenceWarnPercent: WireCadenceKnob ? () => StoreJobCadenceWarnPercent : null,
            retentionHoldWarnRatio: WireRetentionHoldKnobs ? () => RetentionHoldWarnRatio : null,
            retentionHoldCriticalRatio: WireRetentionHoldKnobs ? () => RetentionHoldCriticalRatio : null,
            readFailures: ReadFailures,
            storeName: StoreName,
            agentAlertSetupEnabled: () => AgentAlertSetupEnabled,
            agentAlertFiredEnabled: () => AgentAlertFiredEnabled,
            backupOverdueEnabled: () => BackupOverdueEnabled,
            logBackupOverdueEnabled: () => LogBackupOverdueEnabled,
            checkDbOverdueEnabled: () => CheckDbOverdueEnabled,
            protectionThresholds: ProtectionThresholds,
            identityCapacityEnabled: () => IdentityCapacityEnabled,
            resolveThreshold: ResolveThreshold,
            reportFailureEnabled: () => ReportFailureEnabled,
            reportFailureLookbackMinutes: () => ReportFailureLookbackMinutes,
            digestWindowReason: DigestWhen,
            storeGrowthSettings: () => StoreGrowth);
    }

    /* ---------------- #991 Availability Group fixtures ---------------- */

    private const string Ag = "AG1";
    private const string Replica = "NODE2";
    private const string Db = "Sales";

    private static AgReplicaReading ReplicaRow(
        string? role = "SECONDARY", string? connected = "CONNECTED", string replica = Replica, string ag = Ag,
        bool? isLocal = null, string? groupId = null) =>
        new(ag, replica, role, connected, isLocal, groupId);

    private static AgDatabaseReading DatabaseRow(
        long? lagSeconds = 0,
        long? redoKb = 0,
        bool? suspended = false,
        string? suspendReason = null,
        string database = Db,
        string replica = Replica,
        string ag = Ag,
        string? groupId = null) =>
        new(ag, database, replica, lagSeconds, redoKb, suspended, suspendReason, groupId);

    /* ---------------- collection-stopped detection (pure) ---------------- */

    [Fact]
    public void IsCollectionStopped_FreshSuccess_NotStopped()
    {
        var now = new DateTime(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc);
        /* Last success two minutes ago, recent runs all succeeded — healthy. */
        Assert.False(DarlingSelfAlertEvaluator.IsCollectionStopped(now.AddMinutes(-2), 10, 10, now, out var reason));
        Assert.Equal("", reason);
    }

    [Fact]
    public void IsCollectionStopped_NoSuccessWithinStaleWindow_Stopped()
    {
        var now = new DateTime(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc);
        /* Last success 45 minutes ago (>= the 30-minute window), recent runs mixed — stale => stopped. */
        Assert.True(DarlingSelfAlertEvaluator.IsCollectionStopped(now.AddMinutes(-45), 5, 3, now, out var reason));
        Assert.Contains("45 minutes", reason);
    }

    [Fact]
    public void IsCollectionStopped_ExactlyAtStaleWindow_Stopped()
    {
        var now = new DateTime(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc);
        /* Boundary: elapsed == StaleWindow counts as stale (>=). */
        Assert.True(DarlingSelfAlertEvaluator.IsCollectionStopped(
            now - DarlingSelfAlertEvaluator.StaleWindow, 5, 4, now, out _));
    }

    [Fact]
    public void IsCollectionStopped_NeverRan_NotStopped()
    {
        var now = new DateTime(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc);
        /* A freshly-added / never-connected server (no success ever, no runs) must NOT read as stopped —
           the connection-lost alert covers that, and a warming-up server is not "broken". */
        Assert.False(DarlingSelfAlertEvaluator.IsCollectionStopped(null, 0, 0, now, out _));
    }

    [Fact]
    public void IsCollectionStopped_ConsecutiveFailuresNoSuccessEver_Stopped()
    {
        var now = new DateTime(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc);
        /* Connected but every one of the last N runs failed (never a success) => stopped fast, before the
           staleness backstop would trip. */
        Assert.True(DarlingSelfAlertEvaluator.IsCollectionStopped(
            null, DarlingSelfAlertEvaluator.ConsecutiveFailureThreshold, 0, now, out var reason));
        Assert.Contains("failed", reason);
    }

    [Fact]
    public void IsCollectionStopped_ConsecutiveFailuresButSomeSuccessInWindow_NotStopped()
    {
        var now = new DateTime(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc);
        /* The last N runs include at least one success and the last success is recent — not stopped
           (a single failing collector among healthy ones must not trip the server-level alert). */
        Assert.False(DarlingSelfAlertEvaluator.IsCollectionStopped(
            now.AddMinutes(-1), DarlingSelfAlertEvaluator.ConsecutiveFailureThreshold, 2, now, out _));
    }

    [Fact]
    public void IsCollectionStopped_FewFailuresRecentSuccess_NotStopped()
    {
        var now = new DateTime(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc);
        /* Fewer than the consecutive threshold and a recent success — a brief hiccup, not stopped. */
        Assert.False(DarlingSelfAlertEvaluator.IsCollectionStopped(now.AddMinutes(-1), 3, 0, now, out _));
    }

    /* ---------------- collection-stopped edge ---------------- */

    [Fact]
    public async Task CollectionStopped_FiresOnce_AndTheCooldownDoesNotRepeatIt()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyCollectionStoppedAsync(ServerId, Name, stopped: true, "no recent collection", Ct);
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Collection Stopped", fired.MetricName);
        Assert.Equal("collecting", fired.ThresholdValue);
        Assert.Equal(AlertSeverityLevel.Critical, fired.Severity);
        Assert.Equal(Key, fired.ServerKey);

        /* Still stopped one minute later — inside the 5-minute cooldown, no re-fire (the EDGE: once,
           not every sweep). */
        h.Now = h.Now.AddMinutes(1);
        await e.ApplyCollectionStoppedAsync(ServerId, Name, stopped: true, "no recent collection", Ct);
        Assert.Single(h.Deliverer.Outcomes);

        /* #5489: a state alert. The cooldown passing does not repeat a standing outage (connection_refire_minutes
           does, and it is off here); this pinned a repeat every cooldown before. */
        h.Now = h.Now.AddMinutes(5);
        await e.ApplyCollectionStoppedAsync(ServerId, Name, stopped: true, "no recent collection", Ct);
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task CollectionStopped_Recovery_WritesOneResumedHistoryRow()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyCollectionStoppedAsync(ServerId, Name, stopped: true, "no recent collection", Ct);
        Assert.Empty(h.History.Records);

        /* Recovery: exactly one "Collection Resumed" audit row, no email/webhook (it went to the history
           store, not the deliverer). */
        await e.ApplyCollectionStoppedAsync(ServerId, Name, stopped: false, "", Ct);
        var resumed = Assert.Single(h.History.Records);
        Assert.Equal("Collection Resumed", resumed.MetricName);
        /* #3169: a resolution has no send channel, and says so rather than claiming a delivery. */
        Assert.False(resumed.AlertSent);
        Assert.Equal(AlertDelivery.ChannelNotApplicable, resumed.NotificationType);
        Assert.Single(h.Deliverer.Outcomes); /* only the original fire went to the deliverer */

        /* Still healthy on the next sweep — no duplicate resumed row (resolution is edge-triggered too). */
        await e.ApplyCollectionStoppedAsync(ServerId, Name, stopped: false, "", Ct);
        Assert.Single(h.History.Records);
    }

    [Fact]
    public async Task CollectionStopped_Muted_RecordedMutedNotSuppressed()
    {
        var h = new Harness { Muted = true };
        var e = h.Build();

        await e.ApplyCollectionStoppedAsync(ServerId, Name, stopped: true, "no recent collection", Ct);
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.True(fired.Muted); /* the deliverer skips channels but still records — same as the engine */
    }

    /* ---------------- collection-stopped across a service restart (#4757) ---------------- */

    /// <summary>
    /// One collection-stopped pass minus the store read, fed the signals <c>EvaluateStoreAlertsAsync</c> reads.
    /// Returns the judgement, which the same clock and signals give again. The default recent-run window is ten runs of which nine succeeded, so only the staleness arm can decide it.
    /// </summary>
    private static async Task<bool> CollectionStoppedPassAsync(
        DarlingSelfAlertEvaluator evaluator, DateTime? lastSuccess, int recentRuns = 10, int recentSuccess = 9)
    {
        await evaluator.JudgeAndApplyCollectionStoppedAsync(ServerId, Name, lastSuccess, recentRuns, recentSuccess, Ct);
        return evaluator.JudgeCollectionStopped(ServerId, lastSuccess, recentRuns, recentSuccess, out _);
    }

    private static AlertOutcome SingleCollectionStopped(Harness h) =>
        Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Collection Stopped");

    [Fact]
    public async Task CollectionStopped_TextCountsFromTheStoresLastSuccess_NotTheServiceStart()
    {
        var h = new Harness();
        var start = h.Now;
        var e = h.Build();

        /* Down for 12 days before this service start. The firing rule still waits out the window from the
           start (#4757), but the sentence says how long the store has gone without a success (#5489): it
           used to read "30 minutes" here, a clock restarted by the restart. */
        var lastSuccess = start.AddDays(-12);

        Assert.False(await CollectionStoppedPassAsync(e, lastSuccess));
        h.Now = start.AddMinutes(30);
        Assert.True(await CollectionStoppedPassAsync(e, lastSuccess));
        var fired = SingleCollectionStopped(h);
        Assert.StartsWith("No successful collection in 12 days", fired.CurrentValue, StringComparison.Ordinal);
        Assert.DoesNotContain("minutes", fired.CurrentValue, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(1, "1 minute")]
    [InlineData(47, "47 minutes")]
    [InlineData(119, "119 minutes")]
    [InlineData(120, "2 hours")]
    [InlineData(5 * 60 + 40, "5 hours")]
    [InlineData(47 * 60, "47 hours")]
    [InlineData(2 * 24 * 60, "2 days")]
    [InlineData(12 * 24 * 60 + 3 * 60, "12 days 3 hours")]
    [InlineData(12 * 24 * 60 + 60, "12 days 1 hour")]
    public void FormatSilence_ReadsLongGapsInDaysAndHours(int minutes, string expected)
    {
        Assert.Equal(expected, DarlingSelfAlertEvaluator.FormatSilence(TimeSpan.FromMinutes(minutes)));
    }

    [Fact]
    public async Task CollectionStopped_ServerDownAcrossARestart_FiresOnceTheWindowPassesAfterTheStart()
    {
        var h = new Harness();
        var start = h.Now;
        var e = h.Build();

        /* The server went down three hours before the service restarted and has stayed down. Its recent
           window still holds old successes, so the failure-streak arm cannot decide: only the staleness arm
           can fire this one. */
        var lastSuccess = start.AddHours(-3);

        Assert.False(await CollectionStoppedPassAsync(e, lastSuccess));
        h.Now = start.AddMinutes(29);
        Assert.False(await CollectionStoppedPassAsync(e, lastSuccess));
        Assert.Empty(h.Deliverer.Outcomes);

        h.Now = start.AddMinutes(30);
        Assert.True(await CollectionStoppedPassAsync(e, lastSuccess));
        var fired = SingleCollectionStopped(h);
        Assert.Equal(AlertSeverityLevel.Critical, fired.Severity);
        Assert.StartsWith("No successful collection in 3 hours", fired.CurrentValue, StringComparison.Ordinal);

        /* Still down a minute later: a state alert (#5493) sends once per occurrence, so the standing alert stays at the one fire. */
        h.Now = start.AddMinutes(31);
        Assert.True(await CollectionStoppedPassAsync(e, lastSuccess));
        SingleCollectionStopped(h);
    }

    [Fact]
    public async Task CollectionStopped_HealthyServerWhoseLastSuccessPredatesTheRestart_StaysSilent()
    {
        var h = new Harness();
        var start = h.Now;
        var e = h.Build();

        /* The service was down for 45 minutes, so the server's newest success is 45 minutes older than the
           start. It is stale only because Darling is the collector and was not running. */
        Assert.False(await CollectionStoppedPassAsync(e, start.AddMinutes(-45)));

        /* The first fresh collection lands ten minutes in, and successes keep landing after it. */
        h.Now = start.AddMinutes(10);
        Assert.False(await CollectionStoppedPassAsync(e, start.AddMinutes(10)));
        h.Now = start.AddMinutes(40);
        Assert.False(await CollectionStoppedPassAsync(e, start.AddMinutes(38)));
        h.Now = start.AddHours(3);
        Assert.False(await CollectionStoppedPassAsync(e, start.AddMinutes(178)));

        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);
    }

    [Fact]
    public async Task CollectionStopped_ServerThatStopsAfterTheRestart_StillFiresFromItsLastSuccess()
    {
        var h = new Harness();
        var start = h.Now;
        var e = h.Build();

        /* The collectors were healthy for an hour after the start, then the server dropped out. The staleness
           runs from that last success, not from the service start. */
        var lastSuccess = start.AddMinutes(60);
        h.Now = start.AddMinutes(89);
        Assert.False(await CollectionStoppedPassAsync(e, lastSuccess));
        h.Now = start.AddMinutes(90);
        Assert.True(await CollectionStoppedPassAsync(e, lastSuccess));
        Assert.StartsWith("No successful collection in 30 minutes", SingleCollectionStopped(h).CurrentValue, StringComparison.Ordinal);
    }

    [Fact]
    public async Task CollectionStopped_NeverSucceededServer_IsNotFlaggedByTheStalenessArm()
    {
        var h = new Harness();
        var start = h.Now;
        var e = h.Build();

        /* No success row at all (freshly added, or never reachable): a null last success stays null however
           long the service has been watching, and the connection-lost alert covers that server. */
        Assert.False(await CollectionStoppedPassAsync(e, null, recentRuns: 0, recentSuccess: 0));
        h.Now = start.AddHours(6);
        Assert.False(await CollectionStoppedPassAsync(e, null, recentRuns: 0, recentSuccess: 0));
        Assert.False(await CollectionStoppedPassAsync(e, null, recentRuns: 3, recentSuccess: 0));
        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task CollectionStopped_StoredFailureStreak_WaitsForTheFirstOnlineEdge()
    {
        var h = new Harness();
        var e = h.Build();

        /* The last ten STORED runs all failed and no success is on record. Those are pre-restart rows until a
           fresh run lands, so the streak stays quiet until the service has seen the server online. */
        var streak = DarlingSelfAlertEvaluator.ConsecutiveFailureThreshold;
        Assert.False(await CollectionStoppedPassAsync(e, null, streak, recentSuccess: 0));
        Assert.Empty(h.Deliverer.Outcomes);

        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: true, error: null, Ct);
        Assert.True(await CollectionStoppedPassAsync(e, null, streak, recentSuccess: 0));
        Assert.StartsWith("The last 10 collector runs all failed", SingleCollectionStopped(h).CurrentValue, StringComparison.Ordinal);
    }

    [Fact]
    public async Task CollectionStopped_DownAcrossARestartWithAStoredFailureStreak_FiresFromTheStalenessArmAtStartPlusTheWindow()
    {
        var h = new Harness();
        var start = h.Now;
        var e = h.Build();

        /* The stored streak is the pre-restart rows again, and the server never comes online, so the streak
           is never armed. The staleness arm still fires it one window after the start. */
        var streak = DarlingSelfAlertEvaluator.ConsecutiveFailureThreshold;
        var lastSuccess = start.AddHours(-3);
        Assert.False(await CollectionStoppedPassAsync(e, lastSuccess, streak, recentSuccess: 0));
        h.Now = start.AddMinutes(29);
        Assert.False(await CollectionStoppedPassAsync(e, lastSuccess, streak, recentSuccess: 0));
        Assert.Empty(h.Deliverer.Outcomes);

        h.Now = start.AddMinutes(30);
        Assert.True(await CollectionStoppedPassAsync(e, lastSuccess, streak, recentSuccess: 0));
        Assert.StartsWith("No successful collection in 3 hours", SingleCollectionStopped(h).CurrentValue, StringComparison.Ordinal);
    }

    [Fact]
    public async Task CollectionStopped_AfterForget_TheNextPassIsJudgedFromThatPassNotTheOldRows()
    {
        var h = new Harness();
        var start = h.Now;
        var e = h.Build();

        /* The service has been up for two hours when the server is removed and enabled again. It keeps its
           server_id and its days-old collection_log rows, which must not page CRITICAL the moment it returns. */
        h.Now = start.AddHours(2);
        e.Forget(ServerId);
        var oldRows = start.AddDays(-3);

        Assert.False(await CollectionStoppedPassAsync(e, oldRows));
        h.Now = start.AddHours(2).AddMinutes(29);
        Assert.False(await CollectionStoppedPassAsync(e, oldRows));
        Assert.Empty(h.Deliverer.Outcomes);

        /* One window after that first pass with nothing collected, it fires. */
        h.Now = start.AddHours(2).AddMinutes(30);
        Assert.True(await CollectionStoppedPassAsync(e, oldRows));
        SingleCollectionStopped(h);

        /* The tombstone belongs to the forgotten server: a neighbour is still judged from the service start. */
        Assert.True(e.JudgeCollectionStopped(ServerId + 1, oldRows, 10, 9, out _));
    }

    [Fact]
    public async Task ReconcileServers_ServerEnabledWhileTheServiceRuns_IsWatchedFromItsFirstPassNotTheServiceStart()
    {
        var h = new Harness();
        var start = h.Now;
        var e = h.Build();

        var worker = (DarlingWorker)System.Runtime.CompilerServices.RuntimeHelpers.GetUninitializedObject(typeof(DarlingWorker));
        typeof(DarlingWorker).GetField("_logger", BindingFlags.NonPublic | BindingFlags.Instance)!
            .SetValue(worker, Microsoft.Extensions.Logging.Abstractions.NullLogger<DarlingWorker>.Instance);
        typeof(DarlingWorker).GetField("_collectorFaultStacks", BindingFlags.NonPublic | BindingFlags.Instance)!
            .SetValue(worker, new CollectorFaultStackLog());
        typeof(DarlingWorker).GetField("_selfAlerts", BindingFlags.NonPublic | BindingFlags.Instance)!
            .SetValue(worker, e);

        /* Disabled across a restart, so no removal ever ran Forget in this process, then enabled five hours in. */
        var loopState = typeof(DarlingWorker).GetNestedType("ServerLoopState", BindingFlags.NonPublic)!;
        var servers = Activator.CreateInstance(typeof(List<>).MakeGenericType(loopState))!;
        var enabledLater = new MonitoredServer { Name = Name, Host = "later.invalid", StoredServerId = ServerId };
        h.Now = start.AddHours(5);
        typeof(DarlingWorker).GetMethod("ReconcileServers", BindingFlags.NonPublic | BindingFlags.Instance)!
            .Invoke(worker, new object[] { servers, new List<MonitoredServer> { enabledLater } });

        var oldRows = start.AddDays(-2);
        Assert.False(await CollectionStoppedPassAsync(e, oldRows));
        Assert.Empty(h.Deliverer.Outcomes);

        h.Now = start.AddHours(5).AddMinutes(30);
        Assert.True(await CollectionStoppedPassAsync(e, oldRows));
        SingleCollectionStopped(h);
    }

    /* ---------------- capture-down edge ---------------- */

    [Fact]
    public async Task CaptureDown_FiresOnce_ThenRestoredHistoryRow()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyCaptureDownAsync(ServerId, Name, new[] { "Blocking", "Deadlock" }, Array.Empty<string>(), Ct);
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Capture Down", fired.MetricName);
        Assert.Equal("Blocking and Deadlock", fired.CurrentValue);
        Assert.Equal(AlertSeverityLevel.Critical, fired.Severity);
        Assert.Contains("The Blocking and Deadlock Extended Events sessions are missing", fired.DetailText, StringComparison.Ordinal);

        /* Still down a minute later: a state alert (#5493) sends once per occurrence, no re-fire. */
        h.Now = h.Now.AddMinutes(1);
        await e.ApplyCaptureDownAsync(ServerId, Name, new[] { "Blocking", "Deadlock" }, Array.Empty<string>(), Ct);
        Assert.Single(h.Deliverer.Outcomes);

        /* Sessions back — one "Capture Restored" audit row. */
        await e.ApplyCaptureDownAsync(ServerId, Name, Array.Empty<string>(), Array.Empty<string>(), Ct);
        var restored = Assert.Single(h.History.Records);
        Assert.Equal("Capture Restored", restored.MetricName);
    }

    [Fact]
    public async Task CaptureDown_BlockingAndDeadlockDisabled_DoesNotFire()
    {
        var h = new Harness();
        h.Settings.BlockingEnabled = false;
        h.Settings.DeadlockEnabled = false;
        var e = h.Build();

        await e.ApplyCaptureDownAsync(ServerId, Name, new[] { "Blocking" }, Array.Empty<string>(), Ct);
        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task CaptureDown_OneMissingSession_ReadsInTheSingular()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyCaptureDownAsync(ServerId, Name, new[] { "Blocking" }, Array.Empty<string>(), Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Contains("The Blocking Extended Events session is missing", fired.DetailText, StringComparison.Ordinal);
        Assert.Equal("Blocking capture is not running. XE session missing", fired.ShortMessage);

        /* Two sessions: the short message agrees the way the detail does (#6703's round-1 review). */
        var h2 = new Harness();
        await h2.Build().ApplyCaptureDownAsync(ServerId, Name, new[] { "Blocking", "Deadlock" }, Array.Empty<string>(), Ct);
        var both = Assert.Single(h2.Deliverer.Outcomes);
        Assert.Contains("Extended Events sessions are missing", both.DetailText, StringComparison.Ordinal);
        Assert.EndsWith("capture is not running. XE sessions missing", both.ShortMessage, StringComparison.Ordinal);
    }

    /* ---------------- capture-down on a server whose engine does not run the collector (#6912) ---------------- */

    private static readonly (int EngineEdition, string? EngineKind, PerformanceMonitor.Collectors.AwsRdsKind AwsRdsKind) PlainSqlServer =
        (2, null, PerformanceMonitor.Collectors.AwsRdsKind.None);

    private static readonly (int EngineEdition, string? EngineKind, PerformanceMonitor.Collectors.AwsRdsKind AwsRdsKind) RdsWebOrExpress =
        (2, null, PerformanceMonitor.Collectors.AwsRdsKind.RdsWebOrExpress);

    /* The pass the worker runs, with the store read replaced by what collection_log said and the registry read by the server's engine facts. */
    private static async Task CaptureDownPassAsync(
        DarlingSelfAlertEvaluator e, string[] missing,
        (int EngineEdition, string? EngineKind, PerformanceMonitor.Collectors.AwsRdsKind AwsRdsKind) engine)
    {
        e.CaptureDownReadOverride = (_, _, _) => Task.FromResult<IReadOnlyList<string>>(missing);
        e.CaptureDownEngineReadOverride = (_, _, _) => Task.FromResult(engine);
        await e.EvaluateStoreAlertsAsync(null!, ServerId, Name, connected: true, Ct);
    }

    [Fact]
    public async Task CaptureDown_ClientTimeoutsMissingOnRdsWebOrExpress_FiresNothing()
    {
        var h = new Harness();
        var e = h.Build();

        /* The attention collector stopped on this edition, so its last SESSION_MISSING row stays the newest forever. */
        await CaptureDownPassAsync(e, new[] { "Client timeouts" }, RdsWebOrExpress);

        Assert.DoesNotContain(h.Deliverer.Outcomes, o => o.MetricName == "Capture Down");
    }

    [Fact]
    public async Task CaptureDown_EngineFactsReadFails_MakesNoClaim_AndCaptureDownStillFires()
    {
        var h = new Harness();
        var e = h.Build();

        /* #6912: a faulting registry read (a store statement_timeout is not retried) must not silence the alert for the pass.
           No engine claim means nothing is dropped, so the pre-gate answer stands. */
        e.CaptureDownReadOverride = (_, _, _) => Task.FromResult<IReadOnlyList<string>>(new[] { "Client timeouts" });
        e.CaptureDownEngineReadOverride = (_, _, _) => throw new InvalidOperationException("the servers read faulted");
        await e.EvaluateStoreAlertsAsync(null!, ServerId, Name, connected: true, Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Capture Down");
        Assert.Contains("Client timeouts", fired.DetailText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task CaptureDown_ActiveAlertOnAServerWhoseEngineDoesNotRunTheCapture_ResolvesSayingSo()
    {
        var h = new Harness();
        var e = h.Build();

        /* Fired before the service learned this server was an RDS Web or Express instance. */
        await CaptureDownPassAsync(e, new[] { "Client timeouts" }, PlainSqlServer);
        Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Capture Down");

        await CaptureDownPassAsync(e, new[] { "Client timeouts" }, RdsWebOrExpress);

        var cleared = Assert.Single(h.History.Records);
        Assert.Equal("Capture Cleared", cleared.MetricName);
        Assert.Contains("Client timeouts capture does not run on this server's engine", cleared.DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain("running again", cleared.DetailText, StringComparison.Ordinal);
        Assert.True(PerformanceMonitor.Common.AlertMetricClassifier.IsResolution(cleared.MetricName));
    }

    [Fact]
    public async Task CaptureDown_ClientTimeoutsMissingOnPlainSqlServer_StillFires_AndSaysNothingAboutBlockingOrDeadlocks()
    {
        var h = new Harness();
        var e = h.Build();

        await CaptureDownPassAsync(e, new[] { "Client timeouts" }, PlainSqlServer);

        var fired = Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Capture Down");
        Assert.Equal("Client timeouts", fired.CurrentValue);
        Assert.Contains("client timeouts and cancels capture", fired.DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain("locking", fired.DetailText, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("deadlock", fired.DetailText, StringComparison.OrdinalIgnoreCase);
        /* #8528: with no ensure failure on record the detail says what the collector found and what the service does next; it names a
           grant only when the service's own ensure was refused for permission. */
        Assert.Contains("found the Client timeouts session stopped, absent or unreadable", fired.DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain("ALTER ANY EVENT SESSION", fired.DetailText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task CaptureDown_BlockingAndDeadlockMissing_DetailNamesBothAlertKinds()
    {
        var h = new Harness();
        var e = h.Build();

        await CaptureDownPassAsync(e, new[] { "Blocking", "Deadlock" }, PlainSqlServer);

        var fired = Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Capture Down");
        Assert.Contains("blocking alerts can never fire", fired.DetailText, StringComparison.Ordinal);
        Assert.Contains("deadlock alerts can never fire", fired.DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain("client timeouts", fired.DetailText, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task CaptureDown_RealRecovery_NamesTheCaptureThatCameBack_AndTheEngineIsNotReadForAnEmptyAnswer()
    {
        var h = new Harness();
        var e = h.Build();
        await CaptureDownPassAsync(e, new[] { "Client timeouts" }, PlainSqlServer);
        Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Capture Down");

        var engineReads = 0;
        e.CaptureDownReadOverride = (_, _, _) => Task.FromResult<IReadOnlyList<string>>(Array.Empty<string>());
        e.CaptureDownEngineReadOverride = (_, _, _) =>
        {
            engineReads++;
            return Task.FromResult(PlainSqlServer);
        };
        await e.EvaluateStoreAlertsAsync(null!, ServerId, Name, connected: true, Ct);

        var restored = Assert.Single(h.History.Records);
        Assert.Equal("Capture Restored", restored.MetricName);
        Assert.Contains("Client timeouts capture is running again", restored.DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain("Blocking/deadlock", restored.DetailText, StringComparison.Ordinal);
        Assert.Equal(0, engineReads);
    }

    /* ---------------- agent-not-running edge (#1433 Phase 2) ---------------- */

    [Fact]
    public async Task AgentNotRunning_FiresOnce_ThenQuiet_ThenReFiresOnlyOnTheConnectionRefire()
    {
        var h = new Harness { ConnectionRefireMinutes = 5 };
        var e = h.Build();

        await e.ApplyAgentNotRunningAsync(ServerId, Name, agentRunningFresh: false, agentEverSeenRunning: true, Ct);
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Agent Not Running", fired.MetricName);
        Assert.Equal("Stopped", fired.CurrentValue);
        Assert.Equal("Running", fired.ThresholdValue);
        Assert.Equal(AlertSeverityLevel.Critical, fired.Severity);
        Assert.Equal(Key, fired.ServerKey);

        /* Still stopped a minute later — the EDGE: one send per occurrence, no re-fire. */
        h.Now = h.Now.AddMinutes(1);
        await e.ApplyAgentNotRunningAsync(ServerId, Name, agentRunningFresh: false, agentEverSeenRunning: true, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        /* #5493: a state alert. With connection_refire_minutes at 5 it re-fires once that interval has passed. */
        h.Now = h.Now.AddMinutes(5);
        await e.ApplyAgentNotRunningAsync(ServerId, Name, agentRunningFresh: false, agentEverSeenRunning: true, Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task AgentNotRunning_Recovery_WritesOneRestartedHistoryRow()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyAgentNotRunningAsync(ServerId, Name, agentRunningFresh: false, agentEverSeenRunning: true, Ct);
        Assert.Empty(h.History.Records);

        /* Agent back up: exactly one "Agent Restarted" audit row, no email/webhook. */
        await e.ApplyAgentNotRunningAsync(ServerId, Name, agentRunningFresh: true, agentEverSeenRunning: true, Ct);
        var restarted = Assert.Single(h.History.Records);
        Assert.Equal("Agent Restarted", restarted.MetricName);
        Assert.False(restarted.AlertSent);
        Assert.Equal(AlertDelivery.ChannelNotApplicable, restarted.NotificationType);
        Assert.Single(h.Deliverer.Outcomes);

        /* Still running on the next sweep — no duplicate resolution (edge-triggered). */
        await e.ApplyAgentNotRunningAsync(ServerId, Name, agentRunningFresh: true, agentEverSeenRunning: true, Ct);
        Assert.Single(h.History.Records);
    }

    /* ---------------- agent capability gate: never-seen-running stays silent ---------------- */

    /// <summary>
    /// THE fixture-container shape, and the field-noise case this gate exists for: a target where Agent has never
    /// been observed running — a container built with Agent off, Express, a Linux-minimal image. Before the gate
    /// this fired a Critical alert on EVERY sweep forever (observed on the AG fixture: identical alerts every 5
    /// minutes from first contact). It must be silent, permanently, and never accumulate a standing down-state.
    /// </summary>
    [Fact]
    public async Task AgentNotRunning_NeverSeenRunning_StaysSilentForever()
    {
        var h = new Harness();
        var e = h.Build();

        for (var sweep = 0; sweep < 5; sweep++)
        {
            await e.ApplyAgentNotRunningAsync(ServerId, Name, agentRunningFresh: false, agentEverSeenRunning: false, Ct);
            h.Now = h.Now.AddMinutes(10); /* well past the cooldown, so silence is the gate and not the cooldown */
        }

        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);
    }

    /// <summary>
    /// A never-seen-running server whose Agent later starts must NOT emit "Agent Restarted": no alert ever fired,
    /// so there is nothing to resolve. Suppressing the fire while still recording a standing down-state would
    /// produce exactly that phantom recovery.
    /// </summary>
    [Fact]
    public async Task AgentNotRunning_NeverSeenRunning_ThenStarts_EmitsNoPhantomRecovery()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyAgentNotRunningAsync(ServerId, Name, agentRunningFresh: false, agentEverSeenRunning: false, Ct);
        await e.ApplyAgentNotRunningAsync(ServerId, Name, agentRunningFresh: true, agentEverSeenRunning: false, Ct);

        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);
    }

    /// <summary>
    /// Once Agent HAS been seen running, the server is a real Agent user and the alert behaves exactly as before —
    /// the gate must not silence the case the alert exists for. This is the transition a container makes the first
    /// time someone actually starts Agent on it.
    /// </summary>
    [Fact]
    public async Task AgentNotRunning_AfterAgentIsSeenRunning_AlertsNormallyOnceItStops()
    {
        var h = new Harness();
        var e = h.Build();

        /* Silent while it has never run... */
        await e.ApplyAgentNotRunningAsync(ServerId, Name, agentRunningFresh: false, agentEverSeenRunning: false, Ct);
        Assert.Empty(h.Deliverer.Outcomes);

        /* ...Agent runs (the caller memoizes this), then stops: now it is a real signal. */
        await e.ApplyAgentNotRunningAsync(ServerId, Name, agentRunningFresh: true, agentEverSeenRunning: true, Ct);
        await e.ApplyAgentNotRunningAsync(ServerId, Name, agentRunningFresh: false, agentEverSeenRunning: true, Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Agent Not Running", fired.MetricName);
        Assert.Equal(AlertSeverityLevel.Critical, fired.Severity);
    }

    /// <summary>
    /// The gate never overrides the staleness rule: a null (no fresh reading) still refuses to judge, whichever
    /// side of the gate the server is on.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AgentNotRunning_NoFreshReading_NeverJudges_RegardlessOfGate(bool everSeenRunning)
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyAgentNotRunningAsync(ServerId, Name, agentRunningFresh: null, agentEverSeenRunning: everSeenRunning, Ct);

        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);
    }

    [Fact]
    public async Task AgentNotRunning_NoFreshReading_DoesNotFireOrClearStandingAlert()
    {
        var h = new Harness();
        var e = h.Build();

        /* Fire on a fresh stopped reading. */
        await e.ApplyAgentNotRunningAsync(ServerId, Name, agentRunningFresh: false, agentEverSeenRunning: true, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        /* No fresh reading (stale snapshot / never collected) — must NEITHER clear the standing alert (no
           resolution row) NOR fire. The collection-stopped alert owns staleness. */
        h.Now = h.Now.AddMinutes(10);
        await e.ApplyAgentNotRunningAsync(ServerId, Name, agentRunningFresh: null, agentEverSeenRunning: true, Ct);
        Assert.Empty(h.History.Records);

        /* The standing state persisted through the null gap: a fresh stopped reading ten minutes on is the same
           occurrence, so it does not alert again (#5493). It would have been a second first-fire if null had
           wrongly reset the state. */
        await e.ApplyAgentNotRunningAsync(ServerId, Name, agentRunningFresh: false, agentEverSeenRunning: true, Ct);
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task AgentNotRunning_AlertsDisabled_DoesNotFire()
    {
        var h = new Harness();
        h.Settings.AlertsEnabled = false;
        var e = h.Build();

        await e.ApplyAgentNotRunningAsync(ServerId, Name, agentRunningFresh: false, agentEverSeenRunning: true, Ct);
        Assert.Empty(h.Deliverer.Outcomes);
    }

    /* ---------------- connection lost / restored edge ---------------- */

    /* ---------------- #1659: already-down-at-first-sight + standing-outage re-fire ---------------- */

    [Fact]
    public async Task Connection_AlreadyDownAtFirstSight_OptIn_FiresOnTheFirstOutcome()
    {
        var h = new Harness { NotifyConnectionDownAtStartup = true };
        var e = h.Build();

        /* Unknown -> Offline with the opt-in: the outage is announced at first sight instead of being a
           silent baseline — the case where the service starts mid-outage and would otherwise never alert. */
        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: false, error: "no route", Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Server Unreachable", fired.MetricName);
        Assert.Contains("Already unreachable when monitoring started", fired.DetailText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Connection_Refire_FiresAfterTheInterval_NotBefore_AndUnderTheSameMetricName()
    {
        var h = new Harness { ConnectionRefireMinutes = 10 };
        var e = h.Build();

        /* Establish online, then lose it: the classic edge fires once. */
        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: true, error: null, Ct);
        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: false, error: "no route", Ct);
        Assert.Single(h.Deliverer.Outcomes);

        /* Inside the window: offline->offline stays quiet. */
        h.Now = h.Now.AddMinutes(5);
        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: false, error: "no route", Ct);
        Assert.Single(h.Deliverer.Outcomes);

        /* Past the window: the standing outage re-announces — SAME metric name, so webhook automation
           keyed on "Server Unreachable" re-triggers; the detail says it is a re-fire. */
        h.Now = h.Now.AddMinutes(6);
        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: false, error: "no route", Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Equal("Server Unreachable", h.Deliverer.Outcomes[1].MetricName);
        Assert.Contains("Still unreachable", h.Deliverer.Outcomes[1].DetailText, StringComparison.Ordinal);

        /* Restore clears the re-fire clock and fires the classic restore. */
        h.Now = h.Now.AddMinutes(1);
        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: true, error: null, Ct);
        Assert.Equal(3, h.Deliverer.Outcomes.Count);
        Assert.Equal("Server Restored", h.Deliverer.Outcomes[2].MetricName);
    }

    [Fact]
    public async Task Connection_Refire_ClockStampsOnDeliveryOnly_SoASuppressedDecisionDoesNotConsumeTheWindow()
    {
        var h = new Harness { ConnectionRefireMinutes = 10, NotifyConnectionChanges = false };
        var e = h.Build();

        /* Down while the notify toggle is OFF: state advances, nothing delivers, nothing stamps. */
        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: true, error: null, Ct);
        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: false, error: "no route", Ct);
        Assert.Empty(h.Deliverer.Outcomes);

        /* Toggle on mid-outage: the very next offline->offline poll is due immediately (no recorded down
           alert to measure the window from), so the outage is announced rather than silently aged. */
        h.NotifyConnectionChanges = true;
        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: false, error: "no route", Ct);
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Server Unreachable", fired.MetricName);
    }

    [Fact]
    public async Task Connection_FirstConnect_IsSilentBaseline()
    {
        var h = new Harness();
        var e = h.Build();

        /* Unknown -> Online on the first-ever connect: no "restored" (there was no prior loss),
           mirroring the Dashboard's skip-first-check. */
        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: true, error: null, Ct);
        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task Connection_DownAtStartup_StaysDown_NeverFires()
    {
        var h = new Harness();
        var e = h.Build();

        /* Unknown -> Offline (baseline) then Offline -> Offline: a server simply down at startup never
           pages; only a transition FROM a known-online state does. */
        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: false, error: "no route", Ct);
        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: false, error: "no route", Ct);
        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task Connection_Lost_FiresOnce_RepeatedFailedReconnectDoesNotReFire()
    {
        var h = new Harness();
        var e = h.Build();

        /* Establish an online baseline (silent). */
        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: true, error: null, Ct);
        Assert.Empty(h.Deliverer.Outcomes);

        /* Online -> Offline: fire "Server Unreachable" ONCE. */
        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: false, error: "Login timeout expired", Ct);
        var lost = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Server Unreachable", lost.MetricName);
        Assert.Equal(AlertSeverityLevel.Critical, lost.Severity);
        Assert.Equal("Login timeout expired", lost.CurrentValue);

        /* Offline -> Offline (the 60s retry keeps failing): the EDGE — no re-fire. */
        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: false, error: "Login timeout expired", Ct);
        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: false, error: "Login timeout expired", Ct);
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task Connection_Restored_FiresOnce_AfterALoss()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: true, error: null, Ct);   /* baseline */
        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: false, error: "boom", Ct); /* lost */
        Assert.Single(h.Deliverer.Outcomes);

        /* Offline -> Online: fire "Server Restored" once (Severity null so the shared map renders it green). */
        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: true, error: null, Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        var restored = h.Deliverer.Outcomes[1];
        Assert.Equal("Server Restored", restored.MetricName);
        Assert.Null(restored.Severity);

        /* Staying online does not re-fire. */
        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: true, error: null, Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task Connection_Lost_NotDelivered_WhenNotifyConnectionChangesOff()
    {
        /* V20: the connection-change notify toggle gates DELIVERY of the connect edge, independently of the
           per-alert enables. Off -> even a genuine online->offline transition delivers nothing. */
        var h = new Harness { NotifyConnectionChanges = false };
        var e = h.Build();

        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: true, error: null, Ct);   /* baseline */
        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: false, error: "boom", Ct); /* lost — muted by the toggle */

        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task Connection_NotifyOff_StillTracksState_SoLaterEnabledRestoreFires()
    {
        /* The gate suppresses delivery only, NOT the state machine (mirrors the master-switch posture): a loss
           missed while the toggle was off still advances the state, so flipping it back on and reconnecting
           fires "Server Restored" from the correct baseline rather than replaying nothing. */
        var h = new Harness { NotifyConnectionChanges = false };
        var e = h.Build();

        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: true, error: null, Ct);   /* Online baseline */
        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: false, error: "boom", Ct); /* Offline (state advanced, no delivery) */
        Assert.Empty(h.Deliverer.Outcomes);

        h.NotifyConnectionChanges = true; /* operator re-enables the toggle */

        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: true, error: null, Ct);   /* Offline -> Online: restore fires */
        var restored = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Server Restored", restored.MetricName);
    }

    [Fact]
    public async Task Connection_Forget_ResetsToBaseline()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: true, error: null, Ct);  /* Online baseline */
        e.Forget(ServerId);

        /* After Forget the next offline is a fresh Unknown->Offline baseline again — no spurious "lost". */
        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: false, error: "gone", Ct);
        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task Connection_ThrowingMuteCheck_IsIsolated_AndStateStillAdvances()
    {
        /* The connection edge fires straight from the un-guarded sweep loop (TryConnectAsync), whose OWN catch
           re-calls this with online:false — so a throwing mute-check here (a broken rule's Matches()) would
           propagate out and stop collection for the whole fleet. The delivery portion must isolate it, and
           because the state machine advances BEFORE the fire, the edge must still transition correctly. */
        var h = new Harness();
        var e = h.Build();

        /* Online baseline (Unknown->Online is silent; no mute check reached). */
        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: true, error: null, Ct);
        Assert.Empty(h.Deliverer.Outcomes);

        /* Now the mute check throws: Online->Offline WOULD fire "Server Unreachable" -> mute throws.
           Must NOT propagate (would kill the loop), and nothing is delivered (throw precedes delivery). */
        h.MuteThrows = true;
        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: false, error: "boom", Ct);
        Assert.Empty(h.Deliverer.Outcomes);

        /* The state STILL advanced to Offline despite the throwing fire: with the mute check healthy again,
           Offline->Online now fires "Server Restored" — it would NOT if the state were stuck at Online. */
        h.MuteThrows = false;
        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: true, error: null, Ct);
        var restored = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Server Restored", restored.MetricName);
    }

    /* ---------------- store disk pressure (fleet-level, pure decision) ---------------- */

    private const long Gib = 1024L * 1024 * 1024;

    [Fact]
    public void IsDiskPressure_BelowThreshold_Pressure()
    {
        /* 5% free (< the 10% warn threshold) reads as pressure; the reason names the percentage. */
        Assert.True(DarlingSelfAlertEvaluator.IsDiskPressure(5 * Gib, 100 * Gib, out var reason, out var percentFree));
        Assert.Contains("5", reason);
        Assert.Contains("%", reason);

        /* #1881: the percentage is now HANDED BACK rather than only spelled into the prose, so the fire
           site can store it as a real numeric instead of leaving the history store to re-find it by
           scanning the sentence for digits. */
        Assert.Equal(5.0, percentFree, precision: 6);
    }

    [Fact]
    public void IsDiskPressure_ExactlyAtThreshold_NotPressure()
    {
        /* Boundary: exactly 10% free is NOT pressure (strictly-less-than the threshold). */
        Assert.False(DarlingSelfAlertEvaluator.IsDiskPressure(10 * Gib, 100 * Gib, out _, out var percentFree));

        /* Measured whenever the total is usable, firing or not — see IsDiskPressure's remarks for why
           this must not collapse to 0 on the not-pressure path. */
        Assert.Equal(10.0, percentFree, precision: 6);
    }

    [Fact]
    public void IsDiskPressure_JustBelowThreshold_Pressure()
    {
        /* 9.9% free trips it — the threshold is a real edge, not a wide band. The volume is small enough
           (100 GiB) that the #3528 GB floor is far above the free space, so the percent is what decides. */
        Assert.True(DarlingSelfAlertEvaluator.IsDiskPressure(
            (long)(9.9 * Gib), 100 * Gib, out _, out var percentFree));
        Assert.Equal(9.9, percentFree, precision: 6);
    }

    [Fact]
    public void IsDiskPressure_BigVolumeAtLowPercent_IsNotPressure_TheGbFloorQualifies()
    {
        /* #3528's own example, scaled: 99 GiB free on a 1000 GiB store volume is 9.9% — below the percent
           threshold — but 99 GiB of runway is nothing to page CRITICAL about, and it is ABOVE the shipped
           50 GB floor, so the composed shipped default stays quiet. Before #3528 this exact call fired. */
        Assert.False(DarlingSelfAlertEvaluator.IsDiskPressure(99 * Gib, 1000 * Gib, out _, out var percentFree));

        /* Measured whenever the total is usable, firing or not (#1881). */
        Assert.Equal(9.9, percentFree, precision: 6);

        /* The floor only QUALIFIES: once free space is genuinely below it too, the same volume fires. */
        Assert.True(DarlingSelfAlertEvaluator.IsDiskPressure(45 * Gib, 1000 * Gib, out _, out _));
    }

    [Fact]
    public void IsDiskPressure_FloorOfZero_RestoresThePercentOnlyCondition()
    {
        /* 0 removes the floor (the pvs_floor_gb reading), so the pre-#3528 percent-only behaviour is one
           setting away — and the percent-only overload is that same condition, pinned equal here. */
        Assert.True(DarlingSelfAlertEvaluator.IsDiskPressure(
            99 * Gib, 1000 * Gib, DarlingSelfAlertEvaluator.DiskFreeWarnPercent, 0.0, out _, out _));
        Assert.True(DarlingSelfAlertEvaluator.IsDiskPressure(
            99 * Gib, 1000 * Gib, DarlingSelfAlertEvaluator.DiskFreeWarnPercent, out _, out _));
    }

    [Fact]
    public void IsDiskPressure_PlentyFree_NotPressure()
    {
        Assert.False(DarlingSelfAlertEvaluator.IsDiskPressure(50 * Gib, 100 * Gib, out _, out _));
    }

    [Fact]
    public void IsDiskPressure_NonPositiveTotal_NotPressure()
    {
        /* An undeterminable total ("can't tell") never reads as pressure. */
        Assert.False(DarlingSelfAlertEvaluator.IsDiskPressure(0, 0, out _, out var percentFree));

        /* Nothing was measured, so nothing is reported. The caller no-ops on this path before it can
           reach a fire site, so the 0 is never stored. */
        Assert.Equal(0.0, percentFree, precision: 6);
    }

    [Fact]
    public void IsDiskPressure_FullVolume_ReportsZeroPercentFree()
    {
        /* #1881's reason for keeping "Store Disk Pressure" OUT of AlertMetricClassifier.IsStateOnly: a
           genuine 0 here means a FULL volume, the one reading that must never be rendered as an em dash.
           Pinned at the source so the invariant is visible where the number is produced. */
        Assert.True(DarlingSelfAlertEvaluator.IsDiskPressure(0, 100 * Gib, out _, out var percentFree));
        Assert.Equal(0.0, percentFree, precision: 6);
    }

    /* ---------------- store disk pressure edge ---------------- */

    [Fact]
    public async Task DiskPressure_FiresOnce_ThenStaysQuietAtUnchangedLevel_ReFiresOnlyOnWorsening()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyDiskPressureAsync(5 * Gib, 100 * Gib, storeSizeBytes: 20 * Gib, Ct);
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Store Disk Pressure", fired.MetricName);
        Assert.Equal(AlertSeverityLevel.Critical, fired.Severity);
        Assert.Equal("store", fired.ServerKey);   /* the fleet sentinel key, not a real server_id */

        /* Still low one minute later — inside the 5-minute cooldown, no re-fire (the EDGE: once, not every sweep). */
        h.Now = h.Now.AddMinutes(1);
        await e.ApplyDiskPressureAsync(5 * Gib, 100 * Gib, null, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        /* #2101: the cooldown elapsing is NOT enough — a standing breach at an UNCHANGED level stays
           quiet (the field report: 7.3% free re-notified every 15 minutes for hours). */
        h.Now = h.Now.AddMinutes(5);
        await e.ApplyDiskPressureAsync(5 * Gib, 100 * Gib, null, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        /* Worsened less than the 1pp margin (5.0% → 4.5%) — jitter, still quiet. */
        h.Now = h.Now.AddMinutes(5);
        await e.ApplyDiskPressureAsync(45 * Gib, 1000 * Gib, null, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        /* Genuinely worsened (5.0% → 3.5%, past the margin) — re-fires, and re-anchors the watermark. */
        h.Now = h.Now.AddMinutes(5);
        await e.ApplyDiskPressureAsync(35 * Gib, 1000 * Gib, null, Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task DiskPressure_ReadsTheGbFloorThroughTheSettingsSeam()
    {
        var h = new Harness();
        var e = h.Build();

        /* 9% free on a 1 TiB store volume: the percent is breached, but ~92 GiB of runway sits above the
           fake's 50 GB floor — the sweep stays quiet. This drives the SEAM (the store-backed knob the
           sweep reads), not the constant the pure tests pin, and the fired threshold text below is what
           proves which condition judged. */
        await e.ApplyDiskPressureAsync(92 * Gib, 1024 * Gib, null, Ct);
        Assert.Empty(h.Deliverer.Outcomes);

        /* An operator setting the floor to 0 restores the percent-only condition on the next sweep —
           read live through the by-reference seam, no rebuild. */
        h.Settings.SelfDiskFreeWarnGb = 0;
        await e.ApplyDiskPressureAsync(92 * Gib, 1024 * Gib, null, Ct);
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Store Disk Pressure", fired.MetricName);
        /* With the floor off the threshold string names the percent alone... */
        Assert.Equal("10% free", fired.ThresholdValue);

        /* ...and with it on, a breach BELOW both gates fires and the string names both. */
        var h2 = new Harness();
        var e2 = h2.Build();
        await e2.ApplyDiskPressureAsync(40 * Gib, 1024 * Gib, null, Ct);
        var both = Assert.Single(h2.Deliverer.Outcomes);
        Assert.Equal("10% free and under 50 GB", both.ThresholdValue);
    }

    /* ---------------- custom-alert-rule health edge (#3304) ---------------- */

    private static CustomAlertHealthReport HealthReport(int broken, int neverFiring)
    {
        var b = Enumerable.Range(1, broken)
            .Select(i => new CustomAlertRuleHealthIssue(i, $"broken {i}", "invalid metric: unknown measure 'x'"))
            .ToList();
        var n = Enumerable.Range(100, neverFiring)
            .Select(i => new CustomAlertRuleHealthIssue(i, $"nofire {i}", "armed but scoped only to servers that are not currently monitored, so it never evaluates"))
            .ToList();
        return new CustomAlertHealthReport(b, n);
    }

    [Fact]
    public async Task CustomRuleHealth_ManyBroken_AggregatesToOneAlert_AndNeverEmitsTheCompiledSql()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyCustomRuleHealthAsync(HealthReport(broken: 3, neverFiring: 0), Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);   // ONE alert for all three, not one-per-rule
        Assert.Equal(DarlingSelfAlertEvaluator.CustomRuleHealthMetric, fired.MetricName);
        Assert.Equal(AlertSeverityLevel.Warning, fired.Severity);
        Assert.Equal("customalerts", fired.ServerKey);      // fleet sentinel key, not a real server_id
        Assert.Equal(DarlingSelfAlertEvaluator.StoreServerLabel, fired.ServerName);
        Assert.Equal("3", fired.CurrentValue);              // the count of unhealthy rules
        Assert.StartsWith("3 custom alert rules need attention:", fired.ShortMessage, StringComparison.Ordinal);
        Assert.Contains("Rule 1", fired.DetailText);
        Assert.Contains("Rule 3", fired.DetailText);
        // The detail carries the rule id/name + reason, NEVER the compiled SQL.
        Assert.DoesNotContain("SELECT", fired.DetailText!, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task CustomRuleHealth_OneRule_ReadsInTheSingular()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyCustomRuleHealthAsync(HealthReport(broken: 1, neverFiring: 0), Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("1 custom alert rule needs attention: 1 no longer compiles, 0 armed but never fire", fired.ShortMessage);

        /* Every clause agrees with its own count, not only the head (#6703's round-1 review). */
        var h2 = new Harness();
        await h2.Build().ApplyCustomRuleHealthAsync(HealthReport(broken: 1, neverFiring: 1), Ct);
        Assert.Equal("2 custom alert rules need attention: 1 no longer compiles, 1 armed but never fires",
            Assert.Single(h2.Deliverer.Outcomes).ShortMessage);

        var h3 = new Harness();
        await h3.Build().ApplyCustomRuleHealthAsync(HealthReport(broken: 0, neverFiring: 2), Ct);
        Assert.Equal("2 custom alert rules need attention: 0 no longer compile, 2 armed but never fire",
            Assert.Single(h3.Deliverer.Outcomes).ShortMessage);
    }

    [Fact]
    public async Task CustomRuleHealth_ListsNeverFiringRules_UnderTheirOwnHeading()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyCustomRuleHealthAsync(HealthReport(broken: 0, neverFiring: 2), Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Contains("Armed but never fires", fired.DetailText);
        Assert.Contains("not currently monitored", fired.DetailText);
    }

    [Fact]
    public async Task CustomRuleHealth_Resolves_WhenEveryRuleHealthyAgain()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyCustomRuleHealthAsync(HealthReport(2, 0), Ct);
        Assert.Single(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);          // the fire routes through the (recording) deliverer, not history

        // All healthy now: ONE resolution row, no additional fire.
        await e.ApplyCustomRuleHealthAsync(CustomAlertHealthReport.Empty, Ct);
        Assert.Single(h.Deliverer.Outcomes);      // unchanged
        var resolution = Assert.Single(h.History.Records);
        Assert.Equal(DarlingSelfAlertEvaluator.CustomRuleHealthResolvedMetric, resolution.MetricName);

        // A second all-healthy sweep is idempotent — the edge already cleared.
        await e.ApplyCustomRuleHealthAsync(CustomAlertHealthReport.Empty, Ct);
        Assert.Single(h.History.Records);
    }

    [Fact]
    public async Task CustomRuleHealth_Disabled_DoesNothing()
    {
        var h = new Harness();
        h.Settings.AlertsEnabled = false;
        var e = h.Build();

        await e.ApplyCustomRuleHealthAsync(HealthReport(3, 1), Ct);

        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);
    }

    [Fact]
    public async Task CustomRuleHealth_StandingCondition_ReFiresOnlyOnTheConnectionRefire()
    {
        var h = new Harness { ConnectionRefireMinutes = 5 };
        var e = h.Build();

        await e.ApplyCustomRuleHealthAsync(HealthReport(1, 0), Ct);
        Assert.Single(h.Deliverer.Outcomes);

        // One minute on, inside connection_refire_minutes (5): no re-fire (fire once on entry, not every sweep).
        h.Now = h.Now.AddMinutes(1);
        await e.ApplyCustomRuleHealthAsync(HealthReport(1, 0), Ct);
        Assert.Single(h.Deliverer.Outcomes);

        // connection_refire_minutes (5) has passed, still unhealthy: re-fires the standing reminder.
        h.Now = h.Now.AddMinutes(5);
        await e.ApplyCustomRuleHealthAsync(HealthReport(2, 0), Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task CustomRuleHealth_CapsTheListedRules_ButTheCountReflectsAll()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyCustomRuleHealthAsync(HealthReport(broken: 30, neverFiring: 0), Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Contains("more", fired.DetailText!, StringComparison.OrdinalIgnoreCase);  // "+N more" tail
        Assert.Equal("30", fired.CurrentValue);   // the count is not truncated by the list cap
    }

    /* ---------------- stale mute rules (#3306) ---------------- */

    /// <summary>
    /// A mute rule at a chosen age. <paramref name="ageDays"/> is measured back from the harness clock's
    /// default instant; the age is what the condition judges, so every fixture states it explicitly rather
    /// than relying on <see cref="MuteRule"/>'s <c>DateTime.UtcNow</c> default.
    /// </summary>
    private static MuteRule Mute(
        double ageDays,
        string? metric = "High CPU",
        DateTime? expiresAtUtc = null,
        bool enabled = true,
        string? reason = "seeded fixture reason",
        string id = "rule-a") =>
        new()
        {
            Id = id,
            Enabled = enabled,
            CreatedAtUtc = MuteClock.AddDays(-ageDays),
            ExpiresAtUtc = expiresAtUtc,
            Reason = reason,
            MetricName = metric,
        };

    /// <summary>The harness's default clock instant, TAKEN FROM THE HARNESS rather than restated, so a
    /// fixture's age is measured against the same "now" the evaluator will read. A literal here would
    /// drift the instant a test changed <see cref="Harness.Now"/>'s default, and every age assertion
    /// below would shift with it silently.</summary>
    private static readonly DateTime MuteClock = new Harness().Now;

    private static double StaleDays => DarlingSelfAlertEvaluator.StaleMuteAge.TotalDays;

    [Fact]
    public async Task StaleMute_UnboundedRulePastTheAge_FiresOnce_WithTheCountAndTheFleetKey()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyStaleMuteRulesAsync(new[] { Mute(StaleDays + 1) }, Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(DarlingSelfAlertEvaluator.StaleMuteMetric, fired.MetricName);
        Assert.Equal("mutestale", fired.ServerKey);       // fleet sentinel key, not a real server_id
        Assert.Equal(DarlingSelfAlertEvaluator.StoreServerLabel, fired.ServerName);
        Assert.Equal("1", fired.CurrentValue);
        Assert.Equal(1d, fired.NumericCurrentValue);
        Assert.Equal(0d, fired.NumericThresholdValue);
        Assert.Equal(AlertSeverityLevel.Warning, fired.Severity);   // scoped rule: one signal hidden
        Assert.Contains("Rule rule-a", fired.DetailText);
        Assert.Contains("never expires", fired.DetailText);
        Assert.StartsWith("1 mute rule has been suppressing", fired.ShortMessage, StringComparison.Ordinal);
    }

    [Fact]
    public async Task StaleMute_TwoRules_ReadInThePlural()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyStaleMuteRulesAsync(new[] { Mute(StaleDays + 1), Mute(StaleDays + 2, id: "rule-b") }, Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.StartsWith("2 mute rules have been suppressing", fired.ShortMessage, StringComparison.Ordinal);
    }

    /* ---------------- managed store settings needing attention (#4215) ---------------- */

    private static DarlingSelfAlertEvaluator.StoreSettingsReport BuildStoreSettingsReport(
        bool isManagedStore = true, bool usedLastGood = false, bool handEdited = false,
        ManagedConfMigrationOutcome? verification = null,
        params string[] rejected) =>
        new(isManagedStore, usedLastGood, handEdited, rejected, verification);

    [Fact]
    public async Task StoreSettings_UsedLastGoodConf_Fires()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyStoreSettingsAsync(BuildStoreSettingsReport(usedLastGood: true), Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(DarlingSelfAlertEvaluator.StoreSettingsMetric, fired.MetricName);
        Assert.Equal("storesettings", fired.ServerKey);        // fleet sentinel key, not a real server_id
        Assert.Equal(DarlingSelfAlertEvaluator.StoreServerLabel, fired.ServerName);
        Assert.Contains("last-good copy", fired.DetailText);
    }

    [Fact]
    public async Task StoreSettings_HandEdited_Fires()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyStoreSettingsAsync(BuildStoreSettingsReport(handEdited: true), Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Contains("hand-edited", fired.DetailText);
    }

    [Fact]
    public async Task StoreSettings_RejectedValue_Fires_AndNamesTheSetting()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyStoreSettingsAsync(BuildStoreSettingsReport(rejected: ["shared_buffers"]), Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Contains("shared_buffers", fired.DetailText);
        Assert.Contains("rejected", fired.DetailText);
    }

    [Fact]
    public async Task StoreSettings_VerificationFailed_Fires_AndNamesTheFileAndKeys()
    {
        var h = new Harness();
        var e = h.Build();

        var verification = new ManagedConfMigrationOutcome(
            ManagedConfVerificationStatus.Failed, ["shared_buffers"], "C:\\pgdata\\postgresql.conf.bak",
            ManagedConfMigrationStep.A);
        await e.ApplyStoreSettingsAsync(BuildStoreSettingsReport(verification: verification), Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Contains("darling-managed.conf", fired.DetailText);
        Assert.Contains("shared_buffers", fired.DetailText);
        Assert.Contains("restored", fired.DetailText);
    }

    [Fact]
    public async Task StoreSettings_VerificationUnknown_Active_DoesNotResolve()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyStoreSettingsAsync(BuildStoreSettingsReport(handEdited: true), Ct);
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.Add(DarlingSelfAlertEvaluator.StoreSettingsRefire).AddMinutes(1);
        var unknown = new ManagedConfMigrationOutcome(ManagedConfVerificationStatus.Unknown, [], null, ManagedConfMigrationStep.A);
        await e.ApplyStoreSettingsAsync(
            new DarlingSelfAlertEvaluator.StoreSettingsReport(true, false, false, [], unknown), Ct);

        Assert.Single(h.Deliverer.Outcomes);   // no re-fire
        Assert.Empty(h.History.Records);       // and no resolve
    }

    [Fact]
    public async Task StoreSettings_VerificationUnknown_Inactive_NeverFires()
    {
        var h = new Harness();
        var e = h.Build();

        var unknown = new ManagedConfMigrationOutcome(ManagedConfVerificationStatus.Unknown, [], null, ManagedConfMigrationStep.A);
        await e.ApplyStoreSettingsAsync(
            new DarlingSelfAlertEvaluator.StoreSettingsReport(true, false, false, [], unknown), Ct);

        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);
    }

    [Fact]
    public async Task StoreSettings_VerificationUnknown_WithHandEdit_Fires_HandEditReasonOnly()
    {
        var h = new Harness();
        var e = h.Build();

        var unknown = new ManagedConfMigrationOutcome(ManagedConfVerificationStatus.Unknown, [], null, ManagedConfMigrationStep.A);
        await e.ApplyStoreSettingsAsync(
            new DarlingSelfAlertEvaluator.StoreSettingsReport(true, false, true, [], unknown), Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Contains("hand-edited", fired.DetailText);
        Assert.DoesNotContain("pg_file_settings", fired.DetailText);
        Assert.DoesNotContain("rejected", fired.DetailText);
    }

    [Fact]
    public async Task StoreSettings_VerificationFailed_ThenClears_Resolves()
    {
        var h = new Harness();
        var e = h.Build();

        var verification = new ManagedConfMigrationOutcome(
            ManagedConfVerificationStatus.Failed, ["shared_buffers"], null, ManagedConfMigrationStep.A);
        await e.ApplyStoreSettingsAsync(BuildStoreSettingsReport(verification: verification), Ct);
        Assert.Single(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);

        await e.ApplyStoreSettingsAsync(BuildStoreSettingsReport(), Ct);
        Assert.Single(h.Deliverer.Outcomes);       // unchanged: no re-fire on the resolving sweep
        var resolution = Assert.Single(h.History.Records);
        Assert.Equal(DarlingSelfAlertEvaluator.StoreSettingsResolvedMetric, resolution.MetricName);
    }

    /// <summary>Fixes commit 9ae7410c: a Step B Failed verification's reason names that the running server
    /// keeps the new values until its next restart; a Step A Failed reason does not carry that note (Step A
    /// never leaves a mismatched write running -- the restore already happened before the server started on
    /// it).</summary>
    [Fact]
    public async Task StoreSettings_VerificationFailed_StepB_ReasonNamesRunningServerKeepsNewValues()
    {
        var h = new Harness();
        var e = h.Build();

        var verification = new ManagedConfMigrationOutcome(
            ManagedConfVerificationStatus.Failed, ["shared_buffers"], "C:\\pgdata\\postgresql.conf.bak",
            ManagedConfMigrationStep.B);
        await e.ApplyStoreSettingsAsync(BuildStoreSettingsReport(verification: verification), Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Contains("the running server keeps the new values until its next restart", fired.DetailText);
    }

    [Fact]
    public async Task StoreSettings_VerificationFailed_StepA_ReasonDoesNotNameRunningServer()
    {
        var h = new Harness();
        var e = h.Build();

        var verification = new ManagedConfMigrationOutcome(
            ManagedConfVerificationStatus.Failed, ["shared_buffers"], "C:\\pgdata\\postgresql.conf.bak",
            ManagedConfMigrationStep.A);
        await e.ApplyStoreSettingsAsync(BuildStoreSettingsReport(verification: verification), Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.DoesNotContain("the running server keeps the new values until its next restart", fired.DetailText);
    }

    [Fact]
    public async Task StoreSettings_AllFourConditions_CurrentValueIsFour()
    {
        var h = new Harness();
        var e = h.Build();

        var verification = new ManagedConfMigrationOutcome(
            ManagedConfVerificationStatus.Failed, ["shared_buffers"], null, ManagedConfMigrationStep.A);
        await e.ApplyStoreSettingsAsync(
            new DarlingSelfAlertEvaluator.StoreSettingsReport(true, true, true, ["work_mem"], verification), Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("4", fired.CurrentValue);
        Assert.Equal(4d, fired.NumericCurrentValue);
    }

    [Fact]
    public async Task StoreSettings_ExternalStore_NeverFires()
    {
        var h = new Harness();
        var e = h.Build();

        // Every condition true, but IsManagedStore is false — a BYO store never raises this.
        await e.ApplyStoreSettingsAsync(
            new DarlingSelfAlertEvaluator.StoreSettingsReport(false, true, true, ["shared_buffers"]), Ct);

        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);
    }

    [Fact]
    public async Task StoreSettings_Resolves_WhenEveryConditionClears()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyStoreSettingsAsync(BuildStoreSettingsReport(handEdited: true), Ct);
        Assert.Single(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);

        await e.ApplyStoreSettingsAsync(BuildStoreSettingsReport(), Ct);
        Assert.Single(h.Deliverer.Outcomes);       // unchanged: no re-fire on the resolving sweep
        var resolution = Assert.Single(h.History.Records);
        Assert.Equal(DarlingSelfAlertEvaluator.StoreSettingsResolvedMetric, resolution.MetricName);
    }

    [Fact]
    public async Task StoreSettings_Disabled_DoesNothing()
    {
        var h = new Harness();
        h.Settings.AlertsEnabled = false;
        var e = h.Build();

        await e.ApplyStoreSettingsAsync(BuildStoreSettingsReport(handEdited: true), Ct);

        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);
    }

    /* ---------------- #4215: a failed rejected-settings read must not false-resolve ---------------- */

    /// <summary>
    /// The rule this pins (#4215): an active alert whose ONLY
    /// standing condition is a rejected setting must stay active — never resolve, and never re-fire with
    /// stale names — when the next tick's read of the rejected-verdict names fails (<c>RejectedSettingNames</c>
    /// null). Null means UNKNOWN, not empty: the rejected condition neither fires nor resolves on its own,
    /// and with the other two conditions also false, the family keeps its CURRENT state exactly as it stood.
    /// Before the fix, <c>ReadRejectedManagedConfSettingNamesAsync</c> collapsed a failed read to an empty
    /// list, which made <c>RejectedSettingNames.Count == 0</c> read as "no rejected settings" —
    /// indistinguishable from a genuine clear — and this test would have shown a false "Store Settings
    /// Resolved" on the failed-read tick.
    /// </summary>
    [Fact]
    public async Task StoreSettings_RejectedValue_StaysActive_WhenTheNextReadFails()
    {
        var h = new Harness();
        var e = h.Build();

        // Tick 1: a rejected setting is the ONLY condition standing. Fires.
        await e.ApplyStoreSettingsAsync(BuildStoreSettingsReport(rejected: ["shared_buffers"]), Ct);
        Assert.Single(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);

        // Tick 2 (past the refire interval): the read FAILED (null), not empty. Must stay active with
        // NEITHER a resolve NOR a stale re-fire — the family's current state holds untouched.
        h.Now = h.Now.Add(DarlingSelfAlertEvaluator.StoreSettingsRefire).AddMinutes(1);
        await e.ApplyStoreSettingsAsync(
            new DarlingSelfAlertEvaluator.StoreSettingsReport(true, false, false, null), Ct);

        Assert.Single(h.Deliverer.Outcomes);   // no re-fire on unknown-name data
        Assert.Empty(h.History.Records);       // no resolution written
    }

    /// <summary>
    /// The other half of the pin: the family DOES resolve, but only once a SUCCESSFUL read comes back with
    /// no rejected rows — a failed read in between must not have resolved it, and must not have re-fired it
    /// either.
    /// </summary>
    [Fact]
    public async Task StoreSettings_RejectedValue_Resolves_OnlyAfterASuccessfulEmptyRead()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyStoreSettingsAsync(BuildStoreSettingsReport(rejected: ["shared_buffers"]), Ct);
        Assert.Single(h.Deliverer.Outcomes);

        // A failed read in between: still active, still not resolved, and not re-fired.
        h.Now = h.Now.Add(DarlingSelfAlertEvaluator.StoreSettingsRefire).AddMinutes(1);
        await e.ApplyStoreSettingsAsync(
            new DarlingSelfAlertEvaluator.StoreSettingsReport(true, false, false, null), Ct);
        Assert.Empty(h.History.Records);
        Assert.Single(h.Deliverer.Outcomes);

        // A successful read that comes back empty: NOW it resolves.
        await e.ApplyStoreSettingsAsync(BuildStoreSettingsReport(), Ct);
        var resolution = Assert.Single(h.History.Records);
        Assert.Equal(DarlingSelfAlertEvaluator.StoreSettingsResolvedMetric, resolution.MetricName);
    }

    /// <summary>
    /// NEW pin (a): the hand-edit case. An alert active ONLY because of the hand-edit condition, with the
    /// last good rejected read empty (no rejected names ever recorded). The hand edit clears AND the
    /// rejected read fails in the same tick — this must NOT resolve, because the rejected
    /// condition's unknown state can't decide anything either way and the family must keep its current
    /// (active) state. The next tick, a SUCCESSFUL empty rejected read alongside the still-clear hand edit
    /// resolves it.
    /// </summary>
    [Fact]
    public async Task StoreSettings_HandEditClears_ButRejectedReadFails_StaysActive_ThenResolves()
    {
        var h = new Harness();
        var e = h.Build();

        // Tick 1: hand-edited only, rejected read succeeded empty. Fires.
        await e.ApplyStoreSettingsAsync(BuildStoreSettingsReport(handEdited: true), Ct);
        Assert.Single(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);

        // Tick 2: the hand edit is gone AND the rejected read failed (null). Must NOT resolve.
        h.Now = h.Now.Add(DarlingSelfAlertEvaluator.StoreSettingsRefire).AddMinutes(1);
        await e.ApplyStoreSettingsAsync(
            new DarlingSelfAlertEvaluator.StoreSettingsReport(true, false, false, null), Ct);
        Assert.Empty(h.History.Records);
        Assert.Single(h.Deliverer.Outcomes);

        // Tick 3: the hand edit is still gone and a SUCCESSFUL empty rejected read arrives. Resolves.
        h.Now = h.Now.Add(DarlingSelfAlertEvaluator.StoreSettingsRefire).AddMinutes(1);
        await e.ApplyStoreSettingsAsync(BuildStoreSettingsReport(), Ct);
        var resolution = Assert.Single(h.History.Records);
        Assert.Equal(DarlingSelfAlertEvaluator.StoreSettingsResolvedMetric, resolution.MetricName);
    }

    /// <summary>
    /// NEW pin (b): no stale re-fire. An active alert (rejected-only), then consecutive FAILED rejected
    /// reads across multiple refire intervals, must give no new fire or re-fire rows at all: unknown data
    /// must never be re-stated as if it were current.
    /// </summary>
    [Fact]
    public async Task StoreSettings_RejectedValue_ConsecutiveFailedReads_NeverReFire()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyStoreSettingsAsync(BuildStoreSettingsReport(rejected: ["shared_buffers"]), Ct);
        Assert.Single(h.Deliverer.Outcomes);

        for (var i = 0; i < 3; i++)
        {
            h.Now = h.Now.Add(DarlingSelfAlertEvaluator.StoreSettingsRefire).AddMinutes(1);
            await e.ApplyStoreSettingsAsync(
                new DarlingSelfAlertEvaluator.StoreSettingsReport(true, false, false, null), Ct);
        }

        Assert.Single(h.Deliverer.Outcomes);   // no re-fire across any of the failed-read ticks
        Assert.Empty(h.History.Records);
    }

    /// <summary>
    /// NEW pin (c): inactive stays inactive. A family with NOTHING standing (no last-good-conf fallback, no
    /// hand edit) and a FAILED rejected read must not fire — unknown rejected names can't manufacture a
    /// condition that was never there.
    /// </summary>
    [Fact]
    public async Task StoreSettings_Inactive_RejectedReadFails_NeverFires()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyStoreSettingsAsync(
            new DarlingSelfAlertEvaluator.StoreSettingsReport(true, false, false, null), Ct);

        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);
    }

    /* ---------------- web dashboard TLS certificate expiry (#3514) ---------------- */

    private static readonly DateTime CertClock = new(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc);

    /// <summary>A SERVED certificate (the host's lifetime verdict was Usable): NotBefore a year back, the
    /// given NotAfter. The expiry arms care only about NotAfter.</summary>
    private static DarlingSelfAlertEvaluator.WebTlsCertReport Cert(
        DateTime notAfterUtc, string subject = "CN=Darling Web", string thumbprint = "ABC123DEF456") =>
        new(
            Configured: true,
            NotBeforeUtc: new DateTimeOffset(CertClock.AddDays(-365), TimeSpan.Zero),
            NotAfterUtc: new DateTimeOffset(notAfterUtc, TimeSpan.Zero),
            Subject: subject,
            Thumbprint: thumbprint,
            RefusedNotYetValid: false);

    /// <summary>A certificate the host REFUSED at load because its window had not opened (#3517): the host's
    /// verdict rides the flag; NotAfter is far out, which is exactly what made it read as healthy before.</summary>
    private static DarlingSelfAlertEvaluator.WebTlsCertReport NotYetValidCert(
        DateTime notBeforeUtc, string thumbprint = "FUTURE0123") =>
        new(
            Configured: true,
            NotBeforeUtc: new DateTimeOffset(notBeforeUtc, TimeSpan.Zero),
            NotAfterUtc: new DateTimeOffset(notBeforeUtc.AddDays(365), TimeSpan.Zero),
            Subject: "CN=Darling Web (rotation)",
            Thumbprint: thumbprint,
            RefusedNotYetValid: true);

    private static readonly DarlingSelfAlertEvaluator.WebTlsCertReport NoWebTlsCert =
        new(
            Configured: false,
            NotBeforeUtc: default,
            NotAfterUtc: default,
            Subject: string.Empty,
            Thumbprint: string.Empty,
            RefusedNotYetValid: false);

    private static double WebTlsWarnDays => DarlingSelfAlertEvaluator.WebTlsCertWarnWindow.TotalDays;

    [Fact]
    public async Task WebTlsCert_WithinTheWindow_FiresWarning_WithTheFleetKeyAndTheCertRef()
    {
        var h = new Harness { Now = CertClock };
        var e = h.Build();

        await e.ApplyWebTlsCertificateAsync(Cert(CertClock.AddDays(10)), Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(DarlingSelfAlertEvaluator.WebTlsCertExpiryMetric, fired.MetricName);
        Assert.Equal("webtlscert", fired.ServerKey);   // fleet sentinel key, not a real server_id
        Assert.Equal(DarlingSelfAlertEvaluator.StoreServerLabel, fired.ServerName);
        Assert.Equal(AlertSeverityLevel.Warning, fired.Severity);
        Assert.Contains("10 day", fired.ShortMessage);
        Assert.Contains("ABC123DEF456", fired.DetailText);   // the thumbprint ties it to the host's own log line
        Assert.Empty(h.History.Records);
    }

    [Fact]
    public async Task WebTlsCert_Expired_FiresCritical_NamingTheLoopbackConsequence()
    {
        var h = new Harness { Now = CertClock };
        var e = h.Build();

        await e.ApplyWebTlsCertificateAsync(Cert(CertClock.AddDays(-2)), Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(AlertSeverityLevel.Critical, fired.Severity);
        Assert.Contains("EXPIRED", fired.ShortMessage);
        Assert.Contains("loopback-only", fired.DetailText);
    }

    [Fact]
    public async Task WebTlsCert_ComfortablyBeyondTheWindow_StaysSilent()
    {
        var h = new Harness { Now = CertClock };

        await h.Build().ApplyWebTlsCertificateAsync(Cert(CertClock.AddDays(WebTlsWarnDays + 60)), Ct);

        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);
    }

    /// <summary>The warning window is inclusive at its far edge (the web host's own <c>ExpiryWarning</c> begins
    /// AT 30 days), so a certificate exactly that far out warns and one a minute further stays silent.</summary>
    [Fact]
    public async Task WebTlsCert_ExactlyAtTheWindow_Warns_AMinutePastIt_StaysSilent()
    {
        var atEdge = new Harness { Now = CertClock };
        await atEdge.Build().ApplyWebTlsCertificateAsync(Cert(CertClock.AddDays(WebTlsWarnDays)), Ct);
        Assert.Single(atEdge.Deliverer.Outcomes);

        var pastEdge = new Harness { Now = CertClock };
        await pastEdge.Build().ApplyWebTlsCertificateAsync(Cert(CertClock.AddDays(WebTlsWarnDays).AddMinutes(1)), Ct);
        Assert.Empty(pastEdge.Deliverer.Outcomes);
    }

    [Fact]
    public async Task WebTlsCert_NoCertificateConfigured_StaysSilent()
    {
        var h = new Harness { Now = CertClock };

        await h.Build().ApplyWebTlsCertificateAsync(NoWebTlsCert, Ct);

        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);
    }

    [Fact]
    public async Task WebTlsCert_MasterSwitchOff_StaysSilentEvenWhenExpired()
    {
        var h = new Harness { Now = CertClock };
        h.Settings.AlertsEnabled = false;

        await h.Build().ApplyWebTlsCertificateAsync(Cert(CertClock.AddDays(-5)), Ct);

        Assert.Empty(h.Deliverer.Outcomes);
    }

    /// <summary>A standing condition: fire on entry, hold within the daily refire even across sweeps, re-state
    /// once past it — the <see cref="DarlingSelfAlertEvaluator.WebTlsCertRefire"/> contract.</summary>
    [Fact]
    public async Task WebTlsCert_FiresOnceThenHolds_ReStatesAfterTheDailyRefire()
    {
        var h = new Harness { Now = CertClock };
        var e = h.Build();

        await e.ApplyWebTlsCertificateAsync(Cert(CertClock.AddDays(10)), Ct);
        await e.ApplyWebTlsCertificateAsync(Cert(CertClock.AddDays(10)), Ct);   // same sweep instant
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = CertClock.Add(DarlingSelfAlertEvaluator.WebTlsCertRefire).AddMinutes(1);
        await e.ApplyWebTlsCertificateAsync(Cert(CertClock.AddDays(10)), Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    /// <summary>
    /// The REACHABLE resolution path: the dashboard stops serving TLS (a runtime disable, or a
    /// failed/degraded start) → the web host's <c>WebTlsCertificateState.Clear()</c> nulls the snapshot →
    /// the worker builds a <c>Configured=false</c> report → this resolves the active alert exactly once,
    /// titled with the recognized "Renewed" suffix so the history styles it green.
    ///
    /// <para>The #3514 adversarial review established that this is the ONLY in-process resolution. An
    /// in-place renewal (a fresh certificate past the window on the SAME running process) cannot happen: the
    /// served certificate is fixed for the process's life (network/TLS is restart-only), and renewal is a
    /// restart, which starts a fresh evaluator with an empty active-state map and so writes no resolution
    /// row. An earlier test fed a "renewed past the window" report the seam can never produce and was
    /// removed; the <c>Configured=false</c> arm the follow-up <c>Clear()</c> makes real is what this pins.</para>
    /// </summary>
    [Fact]
    public async Task WebTlsCert_DashboardStopsServingTls_ResolvesTheActiveAlert()
    {
        var h = new Harness { Now = CertClock };
        var e = h.Build();

        await e.ApplyWebTlsCertificateAsync(Cert(CertClock.AddDays(5)), Ct);   // fires
        Assert.Single(h.Deliverer.Outcomes);

        await e.ApplyWebTlsCertificateAsync(NoWebTlsCert, Ct);   // host Clear()ed the snapshot on stop/degrade

        var resolution = Assert.Single(h.History.Records);
        Assert.Equal(DarlingSelfAlertEvaluator.WebTlsCertRenewedMetric, resolution.MetricName);
    }

    /// <summary>The seam the review said was untested end-to-end: the worker's report builder maps a null
    /// <c>WebTlsCertificateState</c> snapshot (nothing served, or cleared on stop) to <c>Configured=false</c>
    /// and a live snapshot to <c>Configured=true</c> with its fields — so the Clear-on-stop actually reaches
    /// the evaluator's resolve arm. Pure static builder, the <c>BuildStoreUpgradeReport</c> precedent.</summary>
    [Fact]
    public void BuildWebTlsCertReport_MapsNullToUnconfigured_AndASnapshotToItsFields()
    {
        var none = DarlingWorker.BuildWebTlsCertReport(null);
        Assert.False(none.Configured);
        Assert.False(none.RefusedNotYetValid);

        var fromUtc = new DateTimeOffset(2026, 1, 2, 3, 4, 5, TimeSpan.Zero);
        var whenUtc = new DateTimeOffset(2027, 1, 2, 3, 4, 5, TimeSpan.Zero);
        var snap = new WebTlsCertificateState.Snapshot(fromUtc, whenUtc, "CN=x", "THUMB", RefusedNotYetValid: false);
        var report = DarlingWorker.BuildWebTlsCertReport(snap);
        Assert.True(report.Configured);
        Assert.Equal(fromUtc, report.NotBeforeUtc);
        Assert.Equal(whenUtc, report.NotAfterUtc);
        Assert.Equal("CN=x", report.Subject);
        Assert.Equal("THUMB", report.Thumbprint);
        Assert.False(report.RefusedNotYetValid);

        /* #3517: the host's not-yet-valid verdict crosses the seam untouched — the builder neither drops it nor
           re-derives it from the dates (here NotBefore is in the past relative to nothing; the flag is the
           host's word and that is what the evaluator fires on). */
        var refused = DarlingWorker.BuildWebTlsCertReport(
            new WebTlsCertificateState.Snapshot(fromUtc, whenUtc, "CN=x", "THUMB", RefusedNotYetValid: true));
        Assert.True(refused.RefusedNotYetValid);
    }

    /// <summary><c>WebTlsCertificateState</c> is the host→worker seam: Publish sets, Clear (the #3514 follow-up)
    /// resets to null so a stopped dashboard stops advertising a cert it no longer serves.</summary>
    [Fact]
    public void WebTlsCertificateState_PublishThenClear_ReadsBackNull()
    {
        var state = new WebTlsCertificateState();
        Assert.Null(state.Read());

        state.Publish(
            new DateTimeOffset(2029, 1, 1, 0, 0, 0, TimeSpan.Zero),
            new DateTimeOffset(2030, 1, 1, 0, 0, 0, TimeSpan.Zero),
            "CN=x", "THUMB", refusedNotYetValid: false);
        Assert.NotNull(state.Read());

        state.Clear();
        Assert.Null(state.Read());
    }

    /* ---------------- web dashboard TLS certificate not yet valid (#3517) ---------------- */

    /// <summary>
    /// The #3517 gap: a certificate the host refused at load for a future <c>NotBefore</c> has a far-out
    /// <c>NotAfter</c>, so on the expiry test alone it was the healthiest certificate imaginable while the LAN
    /// dashboard sat loopback-only. The host's carried verdict fires the SAME family — same fleet key, same
    /// metric, so an operator's mute rule for it still applies — at Critical, and the text says what happened
    /// (not yet valid, until when, loopback-only), why (clock, or a future-dated certificate) and what to do
    /// (fix it, then restart — the host will not re-decide on its own).
    /// </summary>
    [Fact]
    public async Task WebTlsCert_RefusedNotYetValid_FiresCritical_UnderTheExpiryFamilyKey_NamingTheCauseAndTheRestart()
    {
        var h = new Harness { Now = CertClock };
        var e = h.Build();

        await e.ApplyWebTlsCertificateAsync(NotYetValidCert(CertClock.AddDays(3)), Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(DarlingSelfAlertEvaluator.WebTlsCertExpiryMetric, fired.MetricName);   // the family, not a new metric
        Assert.Equal("webtlscert", fired.ServerKey);                                          // the family's fleet key
        Assert.Equal(DarlingSelfAlertEvaluator.StoreServerLabel, fired.ServerName);
        Assert.Equal(AlertSeverityLevel.Critical, fired.Severity);                            // as unreachable as expired
        Assert.Contains("NOT YET VALID", fired.ShortMessage);
        Assert.Contains("loopback-only", fired.ShortMessage);
        Assert.DoesNotContain("EXPIRED", fired.ShortMessage);
        Assert.Contains($"{CertClock.AddDays(3):u}", fired.DetailText);   // until when
        Assert.Contains("LOOPBACK-ONLY", fired.DetailText);               // what happened
        Assert.Contains("clock", fired.DetailText);                       // why (likely)
        Assert.Contains("future rotation", fired.DetailText);             // why (the other one)
        Assert.Contains("restart the service", fired.DetailText);         // what to do
        Assert.Contains("FUTURE0123", fired.DetailText);                  // ties to the host's own log line
        Assert.Equal(0d, fired.NumericCurrentValue);   // state-only, like every firing of this family
        Assert.Empty(h.History.Records);
    }

    /// <summary>The verdict is the host's, not the clock's: once <c>NotBefore</c> has passed the host is STILL
    /// loopback-only (it decided at load and does not revisit), so the alert must keep standing rather than
    /// resolve on the date — and its text switches to the fact that now matters, that a restart is needed.</summary>
    [Fact]
    public async Task WebTlsCert_RefusedNotYetValid_WindowOpensLater_StillFires_SaysTheHostDecidedAtLoad()
    {
        var h = new Harness { Now = CertClock };
        var e = h.Build();
        var notBefore = CertClock.AddHours(2);

        await e.ApplyWebTlsCertificateAsync(NotYetValidCert(notBefore), Ct);   // fires on entry
        Assert.Single(h.Deliverer.Outcomes);

        /* The window opened and the daily refire has elapsed; the host has NOT restarted, so the snapshot it
           published at load is unchanged and still says refused. */
        h.Now = CertClock.Add(DarlingSelfAlertEvaluator.WebTlsCertRefire).AddMinutes(1);
        await e.ApplyWebTlsCertificateAsync(NotYetValidCert(notBefore), Ct);

        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Empty(h.History.Records);   // no false resolution on the date
        var restated = h.Deliverer.Outcomes[1];
        Assert.Equal(AlertSeverityLevel.Critical, restated.Severity);
        Assert.Contains("after the service started", restated.DetailText);
        Assert.Contains("until it is restarted", restated.DetailText);
    }

    /// <summary>A served certificate (the host's verdict was Usable) with a future-looking but past-relative
    /// NotBefore and a far-out NotAfter is healthy — the arm keys off the carried verdict alone, so a Usable
    /// verdict with any NotBefore raises nothing. The #3514 silence contract, restated over the new field.</summary>
    [Fact]
    public async Task WebTlsCert_ServedAndFarOut_StaysSilent_WhateverNotBeforeSays()
    {
        var h = new Harness { Now = CertClock };

        /* NotBefore AHEAD of the clock but the host said Usable (it is the host's clock that decides, and the
           evaluator must not second-guess it from the date). */
        var servedDespiteDate = NotYetValidCert(CertClock.AddDays(3)) with { RefusedNotYetValid = false };
        await h.Build().ApplyWebTlsCertificateAsync(servedDespiteDate, Ct);

        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);
    }

    /// <summary>The transition the issue asked for: not-yet-valid → the host stops serving (Clear() on stop,
    /// or the operator fixes the clock/certificate and the restart's stop half runs first) → the family's ONE
    /// resolution, under the same metric pairing the triage endpoint and the history already know.</summary>
    [Fact]
    public async Task WebTlsCert_RefusedNotYetValid_ThenNoLongerServing_ResolvesUnderTheFamilyPairing()
    {
        var h = new Harness { Now = CertClock };
        var e = h.Build();

        await e.ApplyWebTlsCertificateAsync(NotYetValidCert(CertClock.AddDays(3)), Ct);   // fires
        Assert.Single(h.Deliverer.Outcomes);

        await e.ApplyWebTlsCertificateAsync(NoWebTlsCert, Ct);   // host Clear()ed the snapshot

        var resolution = Assert.Single(h.History.Records);
        Assert.Equal(DarlingSelfAlertEvaluator.WebTlsCertRenewedMetric, resolution.MetricName);

        /* Once resolved, a fresh usable publish (the restart's start half, same process — a dashboard toggle)
           is healthy and writes nothing more. */
        await e.ApplyWebTlsCertificateAsync(Cert(CertClock.AddDays(400)), Ct);
        Assert.Single(h.Deliverer.Outcomes);
        Assert.Single(h.History.Records);
    }

    /// <summary>The back-to-back rebind: Stop and Start ran inside one supervisor tick, so the sweep never saw
    /// the null and goes straight from the refused snapshot to a served one. That is the Configured=true
    /// resolution arm, and its line has to be true of THIS transition too — "being served", not only "outside
    /// the expiry window".</summary>
    [Fact]
    public async Task WebTlsCert_RefusedNotYetValid_ThenServedDirectly_ResolvesWithALineTrueOfBothArms()
    {
        var h = new Harness { Now = CertClock };
        var e = h.Build();

        await e.ApplyWebTlsCertificateAsync(NotYetValidCert(CertClock.AddDays(3)), Ct);
        Assert.Single(h.Deliverer.Outcomes);

        await e.ApplyWebTlsCertificateAsync(Cert(CertClock.AddDays(400)), Ct);   // re-published usable, no null in between

        var resolution = Assert.Single(h.History.Records);
        Assert.Equal(DarlingSelfAlertEvaluator.WebTlsCertRenewedMetric, resolution.MetricName);
        Assert.Contains("being served", resolution.DetailText, StringComparison.Ordinal);
    }

    /// <summary>Expired outranks not-yet-valid when a refused-at-start certificate is then outlived by the
    /// process: a clock fix cannot cure an expired certificate, so that is the fact to lead with.</summary>
    [Fact]
    public async Task WebTlsCert_RefusedNotYetValid_ButNowAlsoExpired_ReadsAsExpired()
    {
        var h = new Harness { Now = CertClock };
        var e = h.Build();

        /* NotBefore 400 days back, NotAfter 35 days back — a certificate that was not yet valid when this
           (very long-lived) process started and has since expired outright. */
        var refusedThenLapsed = NotYetValidCert(CertClock.AddDays(-400));   // NotAfter = NotBefore + 365 = 35 days ago
        await e.ApplyWebTlsCertificateAsync(refusedThenLapsed, Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(AlertSeverityLevel.Critical, fired.Severity);
        Assert.Contains("EXPIRED", fired.ShortMessage);
        Assert.DoesNotContain("NOT YET VALID", fired.ShortMessage);
    }

    /// <summary>
    /// #5288: the web alert's rendered text is shipped surface (an operator's webhook automation, mute rules and
    /// muscle memory read it), and the evaluator now renders it from a per-listener descriptor shared with the
    /// MCP twin. Every arm's words are pinned in full, exactly as they stood before the descriptor existed, so
    /// the generalization cannot move a character of the web text.
    /// </summary>
    [Fact]
    public async Task WebTlsCert_RenderedText_IsExactlyWhatShippedBeforeTheMcpTwin()
    {
        var thresholdDays = $"{(int)DarlingSelfAlertEvaluator.WebTlsCertWarnWindow.TotalDays} days";

        /* In the warning window. */
        var inWindow = new Harness { Now = CertClock };
        var inWindowEvaluator = inWindow.Build();
        await inWindowEvaluator.ApplyWebTlsCertificateAsync(Cert(CertClock.AddDays(10)), Ct);
        var warned = Assert.Single(inWindow.Deliverer.Outcomes);
        Assert.Equal("expires 2026-07-11 12:00:00Z (in 10 days)", warned.CurrentValue);
        Assert.Equal(thresholdDays, warned.ThresholdValue);
        Assert.Equal("web dashboard TLS certificate expires in 10 days (2026-07-11 12:00:00Z)", warned.ShortMessage);
        Assert.Equal(
            "The web dashboard's TLS certificate expires on 2026-07-11 12:00:00Z, in 10 days. When it lapses the LAN "
            + "dashboard stops serving (it fails closed to loopback-only with the token still required, never plain HTTP), so renew it and restart the "
            + "service before then. Certificate: subject CN=Darling Web, thumbprint ABC123DEF456.",
            warned.DetailText);

        /* Expired. */
        var expired = new Harness { Now = CertClock };
        var expiredEvaluator = expired.Build();
        await expiredEvaluator.ApplyWebTlsCertificateAsync(Cert(CertClock.AddDays(-2)), Ct);
        var lapsed = Assert.Single(expired.Deliverer.Outcomes);
        Assert.Equal("expired 2026-06-29 12:00:00Z", lapsed.CurrentValue);
        Assert.Equal(thresholdDays, lapsed.ThresholdValue);
        Assert.Equal("web dashboard TLS certificate EXPIRED 2026-06-29 12:00:00Z (2 days ago)", lapsed.ShortMessage);
        Assert.Equal(
            "The web dashboard's TLS certificate expired on 2026-06-29 12:00:00Z. An expired certificate fails every TLS "
            + "handshake, so the LAN dashboard is unreachable now and binds loopback-only on the next service restart, with the token still required. "
            + "Install a renewed certificate and restart the service. "
            + "Certificate: subject CN=Darling Web, thumbprint ABC123DEF456.",
            lapsed.DetailText);

        /* Refused as not yet valid, both tenses of the clock line. */
        const string refusedCert = "Certificate: subject CN=Darling Web (rotation), thumbprint FUTURE0123.";
        const string refusedTail =
            " Correct the system clock or install the currently-valid certificate, then restart the service so the "
            + "host loads it again. " + refusedCert;
        var ahead = new Harness { Now = CertClock };
        await ahead.Build().ApplyWebTlsCertificateAsync(NotYetValidCert(CertClock.AddDays(3)), Ct);
        var early = Assert.Single(ahead.Deliverer.Outcomes);
        Assert.Equal("not valid until 2026-07-04 12:00:00Z; not being served", early.CurrentValue);
        Assert.Equal("valid at service start", early.ThresholdValue);
        Assert.Equal(
            "web dashboard TLS certificate NOT YET VALID (valid from 2026-07-04 12:00:00Z): LAN dashboard is loopback-only",
            early.ShortMessage);
        Assert.Equal(
            "The web dashboard's configured TLS certificate was not yet valid when the service started (not valid until "
            + "2026-07-04 12:00:00Z), so the host refused to serve it and the LAN dashboard is bound LOOPBACK-ONLY. "
            + "Unreachable from the network, and it will not fall back to plain HTTP. The token is still required on the loopback listener. The window opens 2026-07-04 12:00:00Z: "
            + "if that is in the past by any wall clock you trust, this host's clock is behind; if it is genuinely ahead, "
            + "the certificate installed is one issued for a future rotation." + refusedTail,
            early.DetailText);

        var opened = new Harness { Now = CertClock.AddDays(5) };
        await opened.Build().ApplyWebTlsCertificateAsync(NotYetValidCert(CertClock.AddDays(3)), Ct);
        var late = Assert.Single(opened.Deliverer.Outcomes);
        Assert.Equal(
            "The web dashboard's configured TLS certificate was not yet valid when the service started (not valid until "
            + "2026-07-04 12:00:00Z), so the host refused to serve it and the LAN dashboard is bound LOOPBACK-ONLY. "
            + "Unreachable from the network, and it will not fall back to plain HTTP. The token is still required on the loopback listener. The window opened 2026-07-04 12:00:00Z, "
            + "after the service started. The host judged the certificate once, at load, and stays loopback-only on "
            + "that verdict until it is restarted." + refusedTail,
            late.DetailText);

        /* The two resolution lines. */
        await inWindowEvaluator.ApplyWebTlsCertificateAsync(Cert(CertClock.AddDays(400)), Ct);
        var renewed = Assert.Single(inWindow.History.Records);
        Assert.Equal("Web TLS Certificate Renewed", renewed.MetricName);
        Assert.Equal(
            "The web dashboard's TLS certificate is being served and is outside the expiry window", renewed.DetailText);

        await expiredEvaluator.ApplyWebTlsCertificateAsync(NoWebTlsCert, Ct);
        var gone = Assert.Single(expired.History.Records);
        Assert.Equal("The web dashboard is no longer serving a TLS certificate to watch", gone.DetailText);
    }

    /* ---------------- MCP endpoint TLS certificate expiry (#5288) ---------------- */

    private const string McpCertThumbprint = "MCP9876FEDC";

    /// <summary>A certificate the MCP host SERVES: the web helper's shape under the MCP listener's own
    /// subject and thumbprint, so a failure names the listener it came from.</summary>
    private static DarlingSelfAlertEvaluator.WebTlsCertReport McpCert(DateTime notAfterUtc) =>
        Cert(notAfterUtc, "CN=Darling MCP", McpCertThumbprint);

    /// <summary>A certificate the MCP host REFUSED at load because its window had not opened (#3517's arm, for
    /// the MCP listener): the host's verdict rides the flag, NotAfter is far out.</summary>
    private static DarlingSelfAlertEvaluator.WebTlsCertReport McpNotYetValidCert(DateTime notBeforeUtc) =>
        new(
            Configured: true,
            NotBeforeUtc: new DateTimeOffset(notBeforeUtc, TimeSpan.Zero),
            NotAfterUtc: new DateTimeOffset(notBeforeUtc.AddDays(365), TimeSpan.Zero),
            Subject: "CN=Darling MCP (rotation)",
            Thumbprint: "MCPFUTURE01",
            RefusedNotYetValid: true);

    [Fact]
    public async Task McpTlsCert_InWindow_Warns()
    {
        var h = new Harness { Now = CertClock };
        var e = h.Build();

        await e.ApplyMcpTlsCertificateAsync(McpCert(CertClock.AddDays(10)), Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        /* The metric string and the key are the webhook-automation identity: pinned as literals, not through the
           constants, so a rename of either has to be a deliberate edit here. */
        Assert.Equal("MCP TLS Certificate Expiring", fired.MetricName);
        Assert.Equal(DarlingSelfAlertEvaluator.McpTlsCertExpiryMetric, fired.MetricName);
        Assert.Equal("mcptlscert", fired.ServerKey);   // its OWN fleet sentinel, never the web alert's
        Assert.Equal(DarlingSelfAlertEvaluator.StoreServerLabel, fired.ServerName);
        Assert.Equal(AlertSeverityLevel.Warning, fired.Severity);
        Assert.Equal("MCP server TLS certificate expires in 10 days (2026-07-11 12:00:00Z)", fired.ShortMessage);
        Assert.Contains("The MCP server's TLS certificate expires on", fired.DetailText);
        Assert.Contains("the LAN MCP endpoint stops serving", fired.DetailText);
        Assert.Contains(McpCertThumbprint, fired.DetailText);   // ties the alert to the host's own log line
        Assert.DoesNotContain("dashboard", fired.ShortMessage + fired.DetailText);
        Assert.Equal(0d, fired.NumericCurrentValue);   // state-only, like every firing of this family
        Assert.Equal(0d, fired.NumericThresholdValue);
        Assert.Empty(h.History.Records);
    }

    [Fact]
    public async Task McpTlsCert_Expired_FiresCritical()
    {
        var h = new Harness { Now = CertClock };
        var e = h.Build();

        await e.ApplyMcpTlsCertificateAsync(McpCert(CertClock.AddDays(-2)), Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(DarlingSelfAlertEvaluator.McpTlsCertExpiryMetric, fired.MetricName);
        Assert.Equal("mcptlscert", fired.ServerKey);
        Assert.Equal(AlertSeverityLevel.Critical, fired.Severity);
        Assert.Equal("MCP server TLS certificate EXPIRED 2026-06-29 12:00:00Z (2 days ago)", fired.ShortMessage);
        Assert.Contains("The MCP server's TLS certificate expired on", fired.DetailText);
        Assert.Contains("the LAN MCP endpoint is unreachable now and binds loopback-only", fired.DetailText);
        Assert.DoesNotContain("dashboard", fired.ShortMessage + fired.DetailText);
    }

    [Fact]
    public async Task McpTlsCert_NotYetValid_FiresCritical()
    {
        var h = new Harness { Now = CertClock };
        var e = h.Build();

        await e.ApplyMcpTlsCertificateAsync(McpNotYetValidCert(CertClock.AddDays(3)), Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(DarlingSelfAlertEvaluator.McpTlsCertExpiryMetric, fired.MetricName);   // the family, not a third metric
        Assert.Equal("mcptlscert", fired.ServerKey);
        Assert.Equal(AlertSeverityLevel.Critical, fired.Severity);   // as unreachable as expired
        Assert.Equal(
            "MCP server TLS certificate NOT YET VALID (valid from 2026-07-04 12:00:00Z): LAN MCP endpoint is loopback-only",
            fired.ShortMessage);
        Assert.Contains("The MCP server's configured TLS certificate was not yet valid", fired.DetailText);
        Assert.Contains("the LAN MCP endpoint is bound LOOPBACK-ONLY", fired.DetailText);
        Assert.Contains("restart the service", fired.DetailText);
        Assert.Contains("MCPFUTURE01", fired.DetailText);
        Assert.DoesNotContain("dashboard", fired.ShortMessage + fired.DetailText);
        Assert.Empty(h.History.Records);

        /* The verdict is the host's, not the clock's: past the date the alert still stands (same as the web arm). */
        h.Now = CertClock.AddDays(5);
        await e.ApplyMcpTlsCertificateAsync(McpNotYetValidCert(CertClock.AddDays(3)), Ct);
        Assert.Empty(h.History.Records);
    }

    /// <summary>The recovery half: a healthy served certificate (renewed past the window) and a listener that
    /// stopped serving one each resolve the active MCP alert exactly once, under the MCP resolution title and
    /// the MCP key, never the web pair.</summary>
    [Fact]
    public async Task McpTlsCert_Renewed_ResolvesWithMcpMetric()
    {
        var h = new Harness { Now = CertClock };
        var e = h.Build();

        await e.ApplyMcpTlsCertificateAsync(McpCert(CertClock.AddDays(5)), Ct);   // fires
        Assert.Single(h.Deliverer.Outcomes);

        await e.ApplyMcpTlsCertificateAsync(McpCert(CertClock.AddDays(400)), Ct);   // re-published, outside the window

        var resolution = Assert.Single(h.History.Records);
        Assert.Equal("MCP TLS Certificate Renewed", resolution.MetricName);
        Assert.Equal(DarlingSelfAlertEvaluator.McpTlsCertRenewedMetric, resolution.MetricName);
        Assert.Equal("mcptlscert", resolution.ServerId);
        Assert.Equal(
            "The MCP server's TLS certificate is being served and is outside the expiry window", resolution.DetailText);

        /* One edge, one resolution: a further healthy sweep writes nothing more. */
        await e.ApplyMcpTlsCertificateAsync(McpCert(CertClock.AddDays(400)), Ct);
        Assert.Single(h.History.Records);

        /* The other resolve arm: the MCP host stopped serving TLS (its state was Clear()ed). */
        var stopped = new Harness { Now = CertClock };
        var e2 = stopped.Build();
        await e2.ApplyMcpTlsCertificateAsync(McpCert(CertClock.AddDays(5)), Ct);
        await e2.ApplyMcpTlsCertificateAsync(NoWebTlsCert, Ct);
        var gone = Assert.Single(stopped.History.Records);
        Assert.Equal(DarlingSelfAlertEvaluator.McpTlsCertRenewedMetric, gone.MetricName);
        Assert.Equal("The MCP server is no longer serving a TLS certificate to watch", gone.DetailText);
    }

    /* ---------------- a certificate that cannot be loaded (#5288) ---------------- */

    private const string LoadFailureReason =
        "mcp.network.tls.pfxPath 'mcp.pfx' could not be loaded (the password is incorrect)";

    /// <summary>The report the worker builds when the MCP host published a load refusal, through the same state
    /// class and builder the sweep uses, so the verdict is read exactly as production reads it.</summary>
    private static DarlingSelfAlertEvaluator.WebTlsCertReport McpLoadRefusalReport(string reason = LoadFailureReason)
    {
        var state = new McpTlsCertificateState();
        state.PublishLoadRefusal(reason);
        return DarlingWorker.BuildWebTlsCertReport(state.Read());
    }

    [Fact]
    public async Task McpTlsCert_LoadRefusal_FiresCritical_NamingTheReasonAndTheRestart()
    {
        var h = new Harness { Now = CertClock };
        var e = h.Build();

        await e.ApplyMcpTlsCertificateAsync(McpLoadRefusalReport(), Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(DarlingSelfAlertEvaluator.McpTlsCertExpiryMetric, fired.MetricName);   // the family, not a new metric
        Assert.Equal("mcptlscert", fired.ServerKey);
        Assert.Equal(AlertSeverityLevel.Critical, fired.Severity);
        Assert.Equal(
            "MCP server TLS certificate COULD NOT BE LOADED: LAN MCP endpoint is loopback-only", fired.ShortMessage);
        Assert.Contains(LoadFailureReason, fired.DetailText);
        Assert.Contains("refused to expose the LAN MCP endpoint: it is bound LOOPBACK-ONLY", fired.DetailText);
        Assert.Contains("restart the service", fired.DetailText);
        Assert.DoesNotContain("expired", fired.ShortMessage + fired.DetailText, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("0001", fired.ShortMessage + fired.DetailText);   // blank dates are never rendered
        Assert.Empty(h.History.Records);
    }

    /// <summary>A live in-window expiry alert, then the host restarts and the new certificate fails to load: the
    /// alert is raised Critical at once and is NOT resolved as "Renewed" while the endpoint is down.</summary>
    [Fact]
    public async Task McpTlsCert_LoadFailureAfterWindowAlert_FiresCriticalNotRenewed()
    {
        var h = new Harness { Now = CertClock };
        var e = h.Build();

        await e.ApplyMcpTlsCertificateAsync(McpCert(CertClock.AddDays(10)), Ct);   // the 30-day warning is standing
        var warning = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(AlertSeverityLevel.Warning, warning.Severity);

        h.Now = CertClock.AddMinutes(30);   // well inside the daily re-state interval of the warning
        await e.ApplyMcpTlsCertificateAsync(McpLoadRefusalReport(), Ct);

        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Equal(AlertSeverityLevel.Critical, h.Deliverer.Outcomes[1].Severity);
        Assert.Contains("COULD NOT BE LOADED", h.Deliverer.Outcomes[1].ShortMessage);
        Assert.Empty(h.History.Records);   // no "MCP TLS Certificate Renewed" while the endpoint is down

        /* The refusal re-states on its own daily interval, not on every sweep. */
        await e.ApplyMcpTlsCertificateAsync(McpLoadRefusalReport(), Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        h.Now = CertClock.Add(DarlingSelfAlertEvaluator.WebTlsCertRefire).AddMinutes(31);
        await e.ApplyMcpTlsCertificateAsync(McpLoadRefusalReport(), Ct);
        Assert.Equal(3, h.Deliverer.Outcomes.Count);
        Assert.Empty(h.History.Records);

        /* The operator fixes the certificate and restarts: a healthy served certificate resolves it, once. */
        await e.ApplyMcpTlsCertificateAsync(McpCert(CertClock.AddDays(400)), Ct);
        var resolution = Assert.Single(h.History.Records);
        Assert.Equal(DarlingSelfAlertEvaluator.McpTlsCertRenewedMetric, resolution.MetricName);
    }

    /// <summary>The verdict decides, not the dates: a load refusal that arrives beside far-out dates is still not
    /// healthy, and a live in-window alert is not resolved by it.</summary>
    [Fact]
    public async Task McpTlsCert_LoadRefusal_IsNotHealthy_WhateverDatesItCarries()
    {
        var h = new Harness { Now = CertClock };
        var e = h.Build();
        var refusedWithFarDates = McpCert(CertClock.AddDays(400)) with { LoadRefusal = LoadFailureReason };

        await e.ApplyMcpTlsCertificateAsync(McpCert(CertClock.AddDays(10)), Ct);   // a standing warning
        await e.ApplyMcpTlsCertificateAsync(refusedWithFarDates, Ct);

        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Equal(AlertSeverityLevel.Critical, h.Deliverer.Outcomes[1].Severity);
        Assert.Empty(h.History.Records);   // not resolved as Renewed
    }

    [Fact]
    public async Task WebTlsCert_LoadRefusal_FiresCritical_UnderTheWebFamilyKey_AndTheReasonIsOneLine()
    {
        var h = new Harness { Now = CertClock };
        var e = h.Build();
        var state = new WebTlsCertificateState();
        state.PublishLoadRefusal("first line\nDatabase: master\r\n" + new string('x', 600));

        await e.ApplyWebTlsCertificateAsync(DarlingWorker.BuildWebTlsCertReport(state.Read()), Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(DarlingSelfAlertEvaluator.WebTlsCertExpiryMetric, fired.MetricName);
        Assert.Equal("webtlscert", fired.ServerKey);
        Assert.Equal(AlertSeverityLevel.Critical, fired.Severity);
        Assert.StartsWith("web dashboard TLS certificate COULD NOT BE LOADED", fired.ShortMessage, StringComparison.Ordinal);
        Assert.DoesNotContain("\n", fired.DetailText);   // the mute pre-fill parses the detail line by line
        Assert.DoesNotContain(new string('x', 400), fired.DetailText);   // capped
        Assert.Contains("first line Database: master", fired.DetailText);
    }

    [Fact]
    public void LoadRefusal_CrossesTheSeamUntouched_AndPublishingOrClearingReplacesIt()
    {
        var state = new McpTlsCertificateState();
        state.PublishLoadRefusal("could not be loaded");

        var report = DarlingWorker.BuildWebTlsCertReport(state.Read());
        Assert.True(report.Configured);
        Assert.Equal("could not be loaded", report.LoadRefusal);
        Assert.False(report.RefusedNotYetValid);
        Assert.Equal(string.Empty, report.Thumbprint);

        /* A later successful publish replaces the verdict; a clear removes it. */
        state.Publish(
            new DateTimeOffset(2029, 1, 1, 0, 0, 0, TimeSpan.Zero),
            new DateTimeOffset(2030, 1, 1, 0, 0, 0, TimeSpan.Zero),
            "CN=x", "THUMB", refusedNotYetValid: false);
        Assert.Null(DarlingWorker.BuildWebTlsCertReport(state.Read()).LoadRefusal);

        state.PublishLoadRefusal("again");
        state.Clear();
        Assert.False(DarlingWorker.BuildWebTlsCertReport(state.Read()).Configured);
    }

    /// <summary>
    /// One certificate served by BOTH listeners raises TWO alerts, each under its own key and metric and each
    /// naming its own listener, and each resolves on its own: a listener drops to loopback-only on its own, so
    /// the web alert clearing says nothing about the MCP endpoint, and the daily re-state is per listener. One
    /// shared key would fail the second fire here (the first listener's active flag and stamp would swallow it).
    /// </summary>
    [Fact]
    public async Task SharedCertificate_TwoListeners_FireAndResolveSeparately()
    {
        var h = new Harness { Now = CertClock };
        var e = h.Build();
        var shared = Cert(CertClock.AddDays(10), "CN=Darling Shared", "SHARED0123");

        await e.ApplyWebTlsCertificateAsync(shared, Ct);
        await e.ApplyMcpTlsCertificateAsync(shared, Ct);

        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        var web = Assert.Single(h.Deliverer.Outcomes, o => o.ServerKey == "webtlscert");
        var mcp = Assert.Single(h.Deliverer.Outcomes, o => o.ServerKey == "mcptlscert");
        Assert.Equal(DarlingSelfAlertEvaluator.WebTlsCertExpiryMetric, web.MetricName);
        Assert.Equal(DarlingSelfAlertEvaluator.McpTlsCertExpiryMetric, mcp.MetricName);
        Assert.StartsWith("web dashboard TLS certificate expires in 10 days", web.ShortMessage, StringComparison.Ordinal);
        Assert.StartsWith("MCP server TLS certificate expires in 10 days", mcp.ShortMessage, StringComparison.Ordinal);
        Assert.Contains("SHARED0123", web.DetailText);   // the same certificate, named by both
        Assert.Contains("SHARED0123", mcp.DetailText);

        /* The same sweep again: each listener holds on its own stamp, so nothing re-fires. */
        await e.ApplyWebTlsCertificateAsync(shared, Ct);
        await e.ApplyMcpTlsCertificateAsync(shared, Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);

        /* The web dashboard stops serving it (a web restart or disable clears the WEB state only): the web alert
           resolves under the web pair, and the MCP alert is still standing, so its next sweep is silent. */
        await e.ApplyWebTlsCertificateAsync(NoWebTlsCert, Ct);
        var webResolution = Assert.Single(h.History.Records);
        Assert.Equal(DarlingSelfAlertEvaluator.WebTlsCertRenewedMetric, webResolution.MetricName);
        Assert.Equal("webtlscert", webResolution.ServerId);

        await e.ApplyMcpTlsCertificateAsync(shared, Ct);
        Assert.Single(h.History.Records);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);

        /* A day on, the MCP alert (still standing) re-states on its own stamp; the resolved web alert is silent. */
        h.Now = CertClock.Add(DarlingSelfAlertEvaluator.WebTlsCertRefire).AddMinutes(1);
        await e.ApplyWebTlsCertificateAsync(NoWebTlsCert, Ct);
        await e.ApplyMcpTlsCertificateAsync(shared, Ct);
        Assert.Equal(3, h.Deliverer.Outcomes.Count);
        Assert.Equal("mcptlscert", h.Deliverer.Outcomes[^1].ServerKey);

        /* Then the MCP side resolves on its own, under the MCP pair, and the web resolution is not repeated. */
        await e.ApplyMcpTlsCertificateAsync(NoWebTlsCert, Ct);
        Assert.Equal(2, h.History.Records.Count);
        Assert.Equal(DarlingSelfAlertEvaluator.McpTlsCertRenewedMetric, h.History.Records[1].MetricName);
        Assert.Equal("mcptlscert", h.History.Records[1].ServerId);
    }

    /// <summary>The MCP alert's words, pinned in full beside the web pin above: the MCP nouns are "MCP server"
    /// and "LAN MCP endpoint", and nothing else in the text moves.</summary>
    [Fact]
    public async Task McpTlsCert_RenderedText_NamesTheMcpServerAndTheLanMcpEndpoint()
    {
        var thresholdDays = $"{(int)DarlingSelfAlertEvaluator.WebTlsCertWarnWindow.TotalDays} days";
        const string certRef = "Certificate: subject CN=Darling MCP, thumbprint " + McpCertThumbprint + ".";

        var inWindow = new Harness { Now = CertClock };
        await inWindow.Build().ApplyMcpTlsCertificateAsync(McpCert(CertClock.AddDays(10)), Ct);
        var warned = Assert.Single(inWindow.Deliverer.Outcomes);
        Assert.Equal("expires 2026-07-11 12:00:00Z (in 10 days)", warned.CurrentValue);
        Assert.Equal(thresholdDays, warned.ThresholdValue);
        Assert.Equal(
            "The MCP server's TLS certificate expires on 2026-07-11 12:00:00Z, in 10 days. When it lapses the LAN MCP "
            + "endpoint stops serving (it fails closed to loopback-only with the token still required, never plain HTTP), so renew it and restart the "
            + "service before then. " + certRef,
            warned.DetailText);

        var expired = new Harness { Now = CertClock };
        await expired.Build().ApplyMcpTlsCertificateAsync(McpCert(CertClock.AddDays(-2)), Ct);
        var lapsed = Assert.Single(expired.Deliverer.Outcomes);
        Assert.Equal("expired 2026-06-29 12:00:00Z", lapsed.CurrentValue);
        Assert.Equal(
            "The MCP server's TLS certificate expired on 2026-06-29 12:00:00Z. An expired certificate fails every TLS "
            + "handshake, so the LAN MCP endpoint is unreachable now and binds loopback-only on the next service restart, with the token still required. "
            + "Install a renewed certificate and restart the service. " + certRef,
            lapsed.DetailText);

        var refused = new Harness { Now = CertClock };
        await refused.Build().ApplyMcpTlsCertificateAsync(McpNotYetValidCert(CertClock.AddDays(3)), Ct);
        var early = Assert.Single(refused.Deliverer.Outcomes);
        Assert.Equal("not valid until 2026-07-04 12:00:00Z; not being served", early.CurrentValue);
        Assert.Equal("valid at service start", early.ThresholdValue);
        Assert.Equal(
            "The MCP server's configured TLS certificate was not yet valid when the service started (not valid until "
            + "2026-07-04 12:00:00Z), so the host refused to serve it and the LAN MCP endpoint is bound LOOPBACK-ONLY. "
            + "Unreachable from the network, and it will not fall back to plain HTTP. The token is still required on the loopback listener. The window opens 2026-07-04 12:00:00Z: "
            + "if that is in the past by any wall clock you trust, this host's clock is behind; if it is genuinely ahead, "
            + "the certificate installed is one issued for a future rotation. Correct the system clock or install the "
            + "currently-valid certificate, then restart the service so the host loads it again. "
            + "Certificate: subject CN=Darling MCP (rotation), thumbprint MCPFUTURE01.",
            early.DetailText);
    }

    /// <summary>Both listeners' Evaluate wrappers isolate a throw (a broken mute rule must never stop the
    /// collection sweep) and each logs its OWN listener's line, while the Apply bodies underneath let the same
    /// throw out, so the isolation is the wrapper's. The web line is the one it has always logged.</summary>
    [Fact]
    public async Task TlsCertEvaluateWrappers_IsolateAThrow_AndEachLogsItsOwnListenersLine()
    {
        var web = new Harness { Now = CertClock, MuteThrows = true };
        await web.Build().EvaluateWebTlsCertificateAsync(Cert(CertClock.AddDays(10)), Ct);   // must not throw
        Assert.Empty(web.Deliverer.Outcomes);
        Assert.Contains(
            web.Log.Entries,
            x => x.Level == Microsoft.Extensions.Logging.LogLevel.Error
                && x.Message == "Web TLS certificate self-alert failed: mute check boom");
        Assert.DoesNotContain(web.Log.Entries, x => x.Message.StartsWith("MCP TLS", StringComparison.Ordinal));

        var mcp = new Harness { Now = CertClock, MuteThrows = true };
        await mcp.Build().EvaluateMcpTlsCertificateAsync(McpCert(CertClock.AddDays(10)), Ct);   // must not throw
        Assert.Empty(mcp.Deliverer.Outcomes);
        Assert.Contains(
            mcp.Log.Entries,
            x => x.Level == Microsoft.Extensions.Logging.LogLevel.Error
                && x.Message == "MCP TLS certificate self-alert failed: mute check boom");
        Assert.DoesNotContain(mcp.Log.Entries, x => x.Message.StartsWith("Web TLS", StringComparison.Ordinal));

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            new Harness { Now = CertClock, MuteThrows = true }.Build()
                .ApplyWebTlsCertificateAsync(Cert(CertClock.AddDays(10)), Ct));
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            new Harness { Now = CertClock, MuteThrows = true }.Build()
                .ApplyMcpTlsCertificateAsync(McpCert(CertClock.AddDays(10)), Ct));
    }

    /// <summary>Both wrappers' catch-alls hand the logger the exception itself, so the entry carries its type,
    /// stack and inner exception, not only the text the {Message} placeholder formats into the line.</summary>
    [Fact]
    public async Task TlsCertEvaluateWrappers_LogTheExceptionItself_NotOnlyItsMessage()
    {
        var web = new Harness { Now = CertClock, MuteThrows = true };
        await web.Build().EvaluateWebTlsCertificateAsync(Cert(CertClock.AddDays(10)), Ct);
        Assert.Contains(
            web.Log.Entries,
            x => x.Level == Microsoft.Extensions.Logging.LogLevel.Error
                && x.Message.Contains("Web TLS certificate", StringComparison.Ordinal)
                && x.Exception is InvalidOperationException { Message: "mute check boom" });

        var mcp = new Harness { Now = CertClock, MuteThrows = true };
        await mcp.Build().EvaluateMcpTlsCertificateAsync(McpCert(CertClock.AddDays(10)), Ct);
        Assert.Contains(
            mcp.Log.Entries,
            x => x.Level == Microsoft.Extensions.Logging.LogLevel.Error
                && x.Message.Contains("MCP TLS certificate", StringComparison.Ordinal)
                && x.Exception is InvalidOperationException { Message: "mute check boom" });
    }

    /// <summary>Master switch off: the MCP alert is as silent as the web one, even for an expired certificate.</summary>
    [Fact]
    public async Task McpTlsCert_MasterSwitchOff_StaysSilentEvenWhenExpired()
    {
        var h = new Harness { Now = CertClock };
        h.Settings.AlertsEnabled = false;

        await h.Build().ApplyMcpTlsCertificateAsync(McpCert(CertClock.AddDays(-5)), Ct);

        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);
    }

    /// <summary>The MCP metric is registered everywhere its web twin is: the family census, the state-only
    /// classifier (its fire site stores the 0 sentinel), the resolution suffix, and the triage page for both the
    /// firing and its resolution title. The census tests catch a missed registration only for names they can see;
    /// this names the new metric directly.</summary>
    [Fact]
    public void McpTlsCert_Metrics_AreRegisteredWhereverTheWebTwinIs()
    {
        var expiring = DarlingSelfAlertEvaluator.McpTlsCertExpiryMetric;
        var renewed = DarlingSelfAlertEvaluator.McpTlsCertRenewedMetric;

        Assert.Equal("MCP TLS Certificate Expiring", expiring);
        Assert.Equal("MCP TLS Certificate Renewed", renewed);
        Assert.NotEqual(DarlingSelfAlertEvaluator.WebTlsCertExpiryMetric, expiring);
        Assert.NotEqual(DarlingSelfAlertEvaluator.WebTlsCertRenewedMetric, renewed);

        Assert.Equal(AlertFamily.SelfMonitor, AlertFamily.Of(expiring));
        Assert.Equal(AlertFamily.Of(DarlingSelfAlertEvaluator.WebTlsCertExpiryMetric), AlertFamily.Of(expiring));

        Assert.True(AlertMetricClassifier.IsStateOnly(expiring));
        Assert.False(AlertMetricClassifier.IsResolution(expiring));
        Assert.True(AlertMetricClassifier.IsResolution(renewed));

        var firing = DarlingTriageEndpoint.SectionsFor(expiring);
        Assert.NotSame(DarlingTriageEndpoint.DefaultSections, firing);
        Assert.Contains(firing, s => s.Read == "get_alert_history");
        Assert.All(firing, s => Assert.True(s.FleetLevel));
        Assert.Same(firing, DarlingTriageEndpoint.SectionsFor(renewed));
    }

    /// <summary>The MCP seam is its own singleton type, not an alias of the web one: publishing to one never
    /// shows in the other and clearing one never clears the other, so a web restart can never resolve an MCP
    /// alert. It speaks the same snapshot type, so the worker's one report builder maps both, and the inherited
    /// <c>WebTlsCertificateState.Snapshot</c> name every web caller uses still resolves.</summary>
    [Fact]
    public void McpTlsCertificateState_IsItsOwnSeam_AndNeverTouchesTheWebState()
    {
        var web = new WebTlsCertificateState();
        var mcp = new McpTlsCertificateState();
        Assert.IsAssignableFrom<ListenerTlsCertificateState>(web);
        Assert.IsAssignableFrom<ListenerTlsCertificateState>(mcp);
        Assert.Same(typeof(WebTlsCertificateState.Snapshot), typeof(McpTlsCertificateState.Snapshot));
        Assert.Null(mcp.Read());

        var from = new DateTimeOffset(2029, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var to = new DateTimeOffset(2030, 1, 1, 0, 0, 0, TimeSpan.Zero);
        mcp.Publish(from, to, "CN=mcp", "MCPTHUMB", refusedNotYetValid: false);
        Assert.NotNull(mcp.Read());
        Assert.Null(web.Read());

        web.Publish(from, to, "CN=web", "WEBTHUMB", refusedNotYetValid: true);
        mcp.Clear();
        Assert.Null(mcp.Read());
        Assert.Equal("WEBTHUMB", web.Read()?.Thumbprint);

        mcp.Publish(from, to, "CN=mcp", "MCPTHUMB", refusedNotYetValid: true);
        var report = DarlingWorker.BuildWebTlsCertReport(mcp.Read());
        Assert.True(report.Configured);
        Assert.True(report.RefusedNotYetValid);   // the host's verdict crosses the seam untouched
        Assert.Equal("MCPTHUMB", report.Thumbprint);
        Assert.False(DarlingWorker.BuildWebTlsCertReport(null).Configured);
    }

    [Fact]
    public async Task StaleMute_AFreshUnboundedRule_StaysSilent()
    {
        var h = new Harness();
        var e = h.Build();

        /* Permanence alone is not the finding — the dialog offers "Never" on purpose, and a mute made
           this morning to hold a flood while a fix ships has an author still watching it. */
        await e.ApplyStaleMuteRulesAsync(new[] { Mute(StaleDays - 0.5) }, Ct);

        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);
    }

    /// <summary>A rule with an expiry has a reviewer built in — the expiry — so age alone is not a finding.
    /// Both directions of bound are covered in one case because the mechanism is the SAME for both: what
    /// excludes them is having a bound at all, not whether the bound has passed.</summary>
    [Fact]
    public async Task StaleMute_ABoundedRule_StaysSilentHoweverOldItIs()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyStaleMuteRulesAsync(
            new[]
            {
                Mute(3650, expiresAtUtc: MuteClock.AddDays(30), id: "rule-future-bound"),
                Mute(3650, expiresAtUtc: MuteClock.AddDays(-1), id: "rule-lapsed-bound"),
            },
            Ct);

        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task StaleMute_ADisabledRule_StaysSilentHoweverOldAndUnboundedItIs()
    {
        var h = new Harness();
        var e = h.Build();

        /* Matches() rejects a disabled rule, so it suppresses nothing and is not a blind spot. */
        await e.ApplyStaleMuteRulesAsync(
            new[] { Mute(StaleDays + 100, enabled: false, id: "rule-disabled") }, Ct);

        Assert.Empty(h.Deliverer.Outcomes);
    }

    /// <summary>
    /// #7183: a recurring window (#7040) and a digest rule (#7083) are permanent by design, so neither is a
    /// forgotten rule however old, blanket or scoped. A plain open-ended mute of the same age still is.
    /// </summary>
    [Fact]
    public async Task StaleMute_RecurringAndDigestRules_AreNotFlagged_HoweverOldOrBlanket()
    {
        var h = new Harness();
        var e = h.Build();

        var blanketRecurring = Mute(StaleDays + 30, metric: null, id: "rule-recurring-blanket");
        MakeRecurring(blanketRecurring);
        var scopedRecurring = Mute(StaleDays + 30, id: "rule-recurring-scoped");
        MakeRecurring(scopedRecurring);
        var blanketDigest = Mute(StaleDays + 30, metric: null, id: "rule-digest-blanket");
        blanketDigest.Action = MuteRuleActions.Digest;
        var scopedDigest = Mute(StaleDays + 30, id: "rule-digest-scoped");
        scopedDigest.Action = MuteRuleActions.Digest;

        await e.ApplyStaleMuteRulesAsync(
            new[] { blanketRecurring, scopedRecurring, blanketDigest, scopedDigest }, Ct);

        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task StaleMute_PlainOpenEndedMutes_StillFlag_BesideRecurringAndDigestRules()
    {
        var h = new Harness();

        var recurring = Mute(StaleDays + 30, metric: null, id: "rule-recurring");
        MakeRecurring(recurring);
        var digest = Mute(StaleDays + 30, metric: null, id: "rule-digest");
        digest.Action = MuteRuleActions.Digest;

        await h.Build().ApplyStaleMuteRulesAsync(
            new[] { recurring, digest, Mute(StaleDays + 1, id: "rule-plain-scoped") }, Ct);

        var scoped = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("1", scoped.CurrentValue);
        Assert.Equal(AlertSeverityLevel.Warning, scoped.Severity);
        Assert.Contains("rule-plain-scoped", scoped.DetailText);
        Assert.DoesNotContain("rule-recurring", scoped.DetailText);
        Assert.DoesNotContain("rule-digest", scoped.DetailText);

        var h2 = new Harness();
        await h2.Build().ApplyStaleMuteRulesAsync(
            new[] { recurring, digest, Mute(StaleDays + 1, metric: null, id: "rule-plain-blanket") }, Ct);

        var blanket = Assert.Single(h2.Deliverer.Outcomes);
        Assert.Equal("1", blanket.CurrentValue);
        Assert.Equal(AlertSeverityLevel.Critical, blanket.Severity);
        Assert.Contains("rule-plain-blanket", blanket.DetailText);
    }

    /// <summary>
    /// #7183: the validator accepts a recurring window of 00:00-23:59 every day, or 00:01-00:00 across midnight,
    /// so those schedules mute nearly around the clock with no expiry. They are no bound, so the stale check
    /// still reports them. A window that leaves an hour a day unmuted, or skips a day, is bounded and is not reported.
    /// </summary>
    [Theory]
    [InlineData(0, 0, 23, 59, null, true)]
    [InlineData(0, 1, 0, 0, null, true)]
    [InlineData(0, 0, 23, 59, 0x7F, true)]
    [InlineData(1, 0, 5, 0, null, false)]
    [InlineData(0, 0, 23, 59, 0x40, false)]
    [InlineData(0, 1, 0, 0, 0x3F, false)]
    [InlineData(0, 0, 22, 59, null, false)]
    public async Task StaleMute_RecurringWindow_IsReportedOnlyWhenItIsNoRealBound(
        int startH, int startM, int endH, int endM, int? days, bool reported)
    {
        var h = new Harness();
        var rule = Mute(StaleDays + 30, metric: null, id: "rule-recurring-window");
        rule.RecurStartTime = new TimeOnly(startH, startM);
        rule.RecurEndTime = new TimeOnly(endH, endM);
        rule.RecurDays = days;
        rule.RecurTimeZone = "UTC";

        await h.Build().ApplyStaleMuteRulesAsync(new[] { rule }, Ct);

        if (reported)
        {
            var outcome = Assert.Single(h.Deliverer.Outcomes);
            Assert.Contains("rule-recurring-window", outcome.DetailText);
        }
        else
        {
            Assert.Empty(h.Deliverer.Outcomes);
        }
    }

    private static void MakeRecurring(MuteRule rule)
    {
        rule.RecurStartTime = new TimeOnly(1, 0);
        rule.RecurEndTime = new TimeOnly(5, 0);
        rule.RecurTimeZone = "UTC";
    }

    /// <summary>
    /// #3432: a rule taken out of force through <c>set_mute_rule_enabled</c> and put back is stale to THIS
    /// condition on the age it actually has. The claim is driven through the real evaluator rather than
    /// asserted about a timestamp, because what a reset costs is measured in what this alert does and does
    /// not say.
    ///
    /// <para>Each transition is visible in the outcome. While disabled the rule is not a blind spot and
    /// nothing fires — the arm the sibling test above pins. Re-enabled, it fires, and the rendered age is
    /// the authored one. A verb that stamped <c>created_at_utc</c> on either transition would leave the rule
    /// a moment old, inside <see cref="DarlingSelfAlertEvaluator.StaleMuteAge"/>, so the final
    /// <c>Assert.Single</c> would find NOTHING: the reset shows up as a missing alert rather than as a
    /// different number, which is exactly how the delete-and-re-create workaround disarms this alert
    /// today.</para>
    /// </summary>
    [Fact]
    public async Task StaleMute_ARuleDisabledAndReEnabledThroughTheMcpVerb_IsStaleOnItsRealAge()
    {
        const string ruleId = "rule-held";
        const double authoredDaysAgo = 30d;
        var authored = MuteClock.AddDays(-authoredDaysAgo);

        var store = new FakeMuteRuleStore().Seed(
            Mute(authoredDaysAgo, id: ruleId));
        Assert.Equal(authored, store.Row(ruleId)!.CreatedAtUtc);

        Assert.Equal("updated", StatusOf(
            await DarlingMcpAlertTools.SetMuteRuleEnabledCore(store, ruleId, enabled: false)));

        var whileDisabled = new Harness();
        await whileDisabled.Build().ApplyStaleMuteRulesAsync(await store.LoadAllAsync(), Ct);
        Assert.Empty(whileDisabled.Deliverer.Outcomes);

        Assert.Equal("updated", StatusOf(
            await DarlingMcpAlertTools.SetMuteRuleEnabledCore(store, ruleId, enabled: true)));

        var h = new Harness();
        await h.Build().ApplyStaleMuteRulesAsync(await store.LoadAllAsync(), Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(DarlingSelfAlertEvaluator.StaleMuteMetric, fired.MetricName);
        Assert.Equal(1d, fired.NumericCurrentValue);
        Assert.Contains($"oldest {authoredDaysAgo:F0} days", fired.DetailText, StringComparison.Ordinal);
        Assert.Equal(authored, store.Row(ruleId)!.CreatedAtUtc);
    }

    /// <summary>
    /// The counterfactual the test above rests on, stated as its own assertion: a rule authored NOW is not
    /// stale, so "the alert still fires" is a claim about the preserved date and not about the rule merely
    /// being enabled and unbounded. Without this, a reset that somehow still fired would be indistinguishable
    /// from a preserved date.
    /// </summary>
    [Fact]
    public async Task StaleMute_ARuleAuthoredAtTheHarnessInstant_IsNotStale_WhichIsWhatAResetWouldCost()
    {
        const string ruleId = "rule-fresh";
        var store = new FakeMuteRuleStore().Seed(Mute(ageDays: 0, id: ruleId));

        Assert.Equal("updated", StatusOf(
            await DarlingMcpAlertTools.SetMuteRuleEnabledCore(store, ruleId, enabled: false)));
        Assert.Equal("updated", StatusOf(
            await DarlingMcpAlertTools.SetMuteRuleEnabledCore(store, ruleId, enabled: true)));

        var h = new Harness();
        await h.Build().ApplyStaleMuteRulesAsync(await store.LoadAllAsync(), Ct);

        Assert.Empty(h.Deliverer.Outcomes);
    }

    /// <summary>
    /// #3450: a rule edited in place through <c>update_mute_rule</c> is stale to THIS condition on the age it
    /// actually has — the enable verb's claim, restated for the verb that moves every OTHER field. The claim
    /// is driven through the real evaluator for the same reason as its sibling: what a reset costs is
    /// measured in what this alert does and does not say, and an edit that stamped <c>created_at_utc</c>
    /// would leave the rule a moment old, so the <c>Assert.Single</c> would find NOTHING — the reset shows up
    /// as a missing alert, which is exactly how delete-and-re-create disarms this alert for every field edit
    /// today.
    /// </summary>
    [Fact]
    public async Task StaleMute_ARuleEditedInPlaceThroughTheMcpVerb_IsStaleOnItsRealAge()
    {
        const string ruleId = "rule-edited";
        const double authoredDaysAgo = 30d;
        var authored = MuteClock.AddDays(-authoredDaysAgo);

        var store = new FakeMuteRuleStore().Seed(Mute(authoredDaysAgo, metric: "Failed Agent Job", id: ruleId));
        Assert.Equal(authored, store.Row(ruleId)!.CreatedAtUtc);

        Assert.Equal("updated", StatusOf(await DarlingMcpAlertTools.UpdateMuteRuleCore(
            store, ruleId, "{\"reason\":\"root cause found\",\"job_name_pattern\":\"nightly\"}")));

        var h = new Harness();
        await h.Build().ApplyStaleMuteRulesAsync(await store.LoadAllAsync(), Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(DarlingSelfAlertEvaluator.StaleMuteMetric, fired.MetricName);
        Assert.Contains($"oldest {authoredDaysAgo:F0} days", fired.DetailText, StringComparison.Ordinal);
        Assert.Equal(authored, store.Row(ruleId)!.CreatedAtUtc);

        /* The counterfactual, on the same terms as the enable verb's: a FRESH rule put through the same edit
           is not stale, so the fire above is a claim about the preserved date and not about the rule merely
           being enabled and unbounded. */
        const string freshId = "rule-edited-fresh";
        var freshStore = new FakeMuteRuleStore().Seed(Mute(ageDays: 0, id: freshId));
        Assert.Equal("updated", StatusOf(await DarlingMcpAlertTools.UpdateMuteRuleCore(
            freshStore, freshId, "{\"reason\":\"root cause found\"}")));

        var fresh = new Harness();
        await fresh.Build().ApplyStaleMuteRulesAsync(await freshStore.LoadAllAsync(), Ct);
        Assert.Empty(fresh.Deliverer.Outcomes);
    }

    /// <summary>
    /// #3450, the expiry arm in BOTH directions through the real evaluator. Adding an <c>expires_at_utc</c>
    /// by edit gives the rule a built-in reviewer, so the condition goes silent (the bounded-rule exclusion
    /// above) — the issue's own example, "adding an expires_at to a rule that should stop being permanent",
    /// done without the delete/recreate that used to be the only headless path. Clearing it with an explicit
    /// null makes the rule permanent again AND stale on its REAL age immediately — which is only true because
    /// neither edit moved <c>created_at_utc</c>; a stamped date would buy the cleared rule a fresh
    /// <c>StaleMuteAge</c> of invisibility.
    /// </summary>
    [Fact]
    public async Task StaleMute_AnExpiryAddedByEdit_SilencesTheCondition_AndClearingItRestoresTheRealAge()
    {
        const string ruleId = "rule-bounded-by-edit";
        var authored = MuteClock.AddDays(-(StaleDays + 5));

        var store = new FakeMuteRuleStore().Seed(Mute(StaleDays + 5, id: ruleId));

        Assert.Equal("updated", StatusOf(await DarlingMcpAlertTools.UpdateMuteRuleCore(
            store, ruleId, $"{{\"expires_at_utc\":\"{MuteClock.AddDays(30):O}\"}}")));

        var whileBounded = new Harness();
        await whileBounded.Build().ApplyStaleMuteRulesAsync(await store.LoadAllAsync(), Ct);
        Assert.Empty(whileBounded.Deliverer.Outcomes);

        Assert.Equal("updated", StatusOf(await DarlingMcpAlertTools.UpdateMuteRuleCore(
            store, ruleId, "{\"expires_at_utc\":null}")));

        var h = new Harness();
        await h.Build().ApplyStaleMuteRulesAsync(await store.LoadAllAsync(), Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(DarlingSelfAlertEvaluator.StaleMuteMetric, fired.MetricName);
        Assert.Equal(authored, store.Row(ruleId)!.CreatedAtUtc);
    }

    private static string StatusOf(string json) => DarlingMcpTestData.StatusOf(json);

    [Fact]
    public async Task StaleMute_ARuleMatchingEveryAlert_ReadsCritical_AndSaysTheStoreLooksHealthyForNoReason()
    {
        var h = new Harness();
        var e = h.Build();

        /* No metric, no server, no pattern: Matches() accepts everything, so the whole store goes quiet.
           That is a different blast radius from hiding one signal, and severity is what carries it. */
        await e.ApplyStaleMuteRulesAsync(
            new[] { Mute(StaleDays + 2, metric: null, id: "rule-blanket") }, Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(AlertSeverityLevel.Critical, fired.Severity);
        Assert.Contains("EVERY alert", fired.DetailText);
        Assert.Contains("(matches all alerts)", fired.DetailText);
    }

    /// <summary>
    /// THE load-bearing pin: the shared mute seam's ANSWER never suppresses this alert, however affirmative.
    /// The seam returns one boolean over every rule and cannot say which rule answered, and a rule that
    /// constrains nothing matches every alert on the store — this one included — so trusting it would let
    /// the condition suppress the only report of its own subject. The muted-and-recorded compromise every
    /// sibling accepts is not enough here, because a row in alert history is exactly the surface you cannot
    /// find without already suspecting the mute.
    ///
    /// <para>Suppression is available (#3348) but only through an EXPLICIT naming, decided from the rule
    /// list rather than from this seam — see the explicit-mute pins below.</para>
    ///
    /// <para>The sibling fire in the SAME harness, under the SAME <c>Muted = true</c>, is the control. Without
    /// it this test would pass just as happily if the harness's mute seam were never wired to anything, which
    /// is the shape a pin that cannot fail takes.</para>
    /// </summary>
    [Fact]
    public async Task StaleMute_IsNotSuppressibleByTheSharedMuteSeam_WhileItsSiblingStillIs()
    {
        var h = new Harness { Muted = true };
        var e = h.Build();

        await e.ApplyCustomRuleHealthAsync(HealthReport(1, 0), Ct);
        var sibling = Assert.Single(h.Deliverer.Outcomes);
        Assert.True(sibling.Muted, "the harness's mute seam must be live, or the assertion below proves nothing");

        await e.ApplyStaleMuteRulesAsync(new[] { Mute(StaleDays + 1) }, Ct);

        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.False(h.Deliverer.Outcomes[1].Muted);
    }

    /// <summary>
    /// And it does not merely ignore the ANSWER — it never asks the question, on EITHER outcome.
    /// <c>ApplyStaleMuteRulesAsync</c> is the un-isolated entry point, so a mute seam that throws would
    /// propagate out of it; that it does not is what distinguishes "never consulted" from "consulted and the
    /// result discarded".
    ///
    /// <para>Both the unsuppressed and the explicitly-suppressed paths are walked against the throwing seam,
    /// because #3348 made the mute decision a <c>bool?</c> that only DEFAULTS to asking. A fire site passing
    /// its own verdict short-circuits the seam on the value it passes — so covering one value would leave
    /// the other free to start consulting it, and the blanket-mute self-suppression would come back through
    /// a path this pin was watching the wrong half of.</para>
    /// </summary>
    [Fact]
    public async Task StaleMute_NeverConsultsTheMuteSeamAtAll_OnEitherVerdict()
    {
        var h = new Harness { MuteThrows = true };
        var e = h.Build();

        await e.ApplyStaleMuteRulesAsync(new[] { Mute(StaleDays + 1) }, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        /* The explicitly-muted verdict, on a SECOND harness so the daily re-fire gate does not swallow it. */
        var explicitlyMuted = new Harness { MuteThrows = true };
        var e2 = explicitlyMuted.Build();

        await e2.ApplyStaleMuteRulesAsync(
            new[] { Mute(StaleDays + 1), ExplicitMute() }, Ct);

        var fired = Assert.Single(explicitlyMuted.Deliverer.Outcomes);
        Assert.True(fired.Muted);
    }

    /* ---------------- the explicit/incidental mute split (#3348) ---------------- */

    /// <summary>
    /// A mute rule whose <c>MetricName</c> NAMES this condition, and nothing else — the escape hatch. An
    /// operator who writes this has decided about THIS alert, which is a different act from one whose rule
    /// happens to cover it.
    /// </summary>
    private static MuteRule ExplicitMute(
        double ageDays = 0,
        string? metric = DarlingSelfAlertEvaluator.StaleMuteMetric,
        string? serverName = null,
        DateTime? expiresAtUtc = null,
        bool enabled = true,
        string id = "rule-explicit") =>
        new()
        {
            Id = id,
            Enabled = enabled,
            CreatedAtUtc = MuteClock.AddDays(-ageDays),
            ExpiresAtUtc = expiresAtUtc,
            Reason = "seeded fixture reason",
            MetricName = metric,
            ServerName = serverName,
        };

    /// <summary>
    /// The escape hatch itself: a rule that NAMES this metric silences its channels, on the same surface
    /// every other alert uses. Before #3348 this was the one alert in the product an operator could not
    /// answer by any route except deleting the rule it was reporting.
    ///
    /// <para>The alert is still DELIVERED-AND-FLAGGED rather than dropped, which is the whole audit trail
    /// for the decision: the history row lands every re-fire and still names the stale rules, so "why did
    /// this stop paging me" is answerable from the record. The asserted <c>Muted</c> flag is what the
    /// deliverer keys its channel skip on.</para>
    /// </summary>
    [Fact]
    public async Task StaleMute_ARuleNamingThisMetric_SuppressesIt_AndIsStillRecorded()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyStaleMuteRulesAsync(
            new[] { Mute(StaleDays + 1), ExplicitMute() }, Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.True(fired.Muted);
        Assert.Equal(DarlingSelfAlertEvaluator.StaleMuteMetric, fired.MetricName);
        Assert.Contains("Rule rule-a", fired.DetailText);   // the report itself is unchanged
    }

    /// <summary>
    /// THE self-suppression pin, stated on its own subject: the blanket mute cannot hide the report OF THAT
    /// BLANKET MUTE. One rule, in the list twice over — it is the thing being reported and the thing that
    /// would do the suppressing — and it is exactly the shape with the largest blast radius, so a version
    /// that honoured it would lose the report precisely where it matters most.
    ///
    /// <para>This holds by construction rather than by care, because a blanket rule constrains no metric and
    /// so cannot pass the explicit-naming filter that is the decision's only input. The severity assertion
    /// is the control that the fixture really is the blanket shape: a rule that had quietly acquired a
    /// constraint would read Warning, and this test would then be pinning the wrong rule shape while still
    /// passing.</para>
    /// </summary>
    [Fact]
    public async Task StaleMute_ABlanketMute_CannotSuppressTheReportOfThatSameBlanketMute()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyStaleMuteRulesAsync(
            new[] { Mute(StaleDays + 2, metric: null, id: "rule-blanket") }, Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.False(fired.Muted);
        Assert.Equal(AlertSeverityLevel.Critical, fired.Severity);
        Assert.Contains("(matches all alerts)", fired.DetailText);
    }

    /// <summary>
    /// An explicit rule is found among incidental ones IN BOTH ARRIVAL ORDERS. <c>FindExplicitMute</c>
    /// returns the first rule that names the metric, so a list holding both a blanket rule and an explicit
    /// one must reach the same verdict either way round.
    ///
    /// <para>Both orders on purpose: the #3306 lane's first ordering mutation survived because arrival order
    /// happened to equal the sorted order, so <c>Reverse()</c> was a no-op. A single-order fixture here
    /// could not tell a scan of the whole list from one that stops at the first rule.</para>
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task StaleMute_FindsTheExplicitRuleAmongBlanketOnes_InEitherArrivalOrder(bool explicitFirst)
    {
        var h = new Harness();
        var e = h.Build();

        var blanket = Mute(StaleDays + 2, metric: null, id: "rule-blanket");
        var named = ExplicitMute();
        var rules = explicitFirst
            ? new[] { named, blanket }
            : new[] { blanket, named };

        await e.ApplyStaleMuteRulesAsync(rules, Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.True(fired.Muted);
    }

    /// <summary>
    /// Naming the metric is necessary but not sufficient: an explicit rule still has to pass the FULL matcher
    /// against this alert's real context, so the narrowing is strictly one-directional and honouring an
    /// explicit mute can never suppress MORE than the ordinary seam would.
    ///
    /// <para>Each case is a rule that names the metric and is turned away by a different arm of
    /// <c>MuteRule.MatchesAt</c> — the wrong server, a disabled rule, a lapsed bound, and a dimension this
    /// fleet-level condition does not have. Without these, "explicit" would mean "names the metric" alone,
    /// and a rule aimed at one monitored server would silence a fleet-wide condition.</para>
    /// </summary>
    [Fact]
    public async Task StaleMute_AnExplicitRuleMustStillMatch_OrItDoesNotSuppress()
    {
        /* Scoped to a monitored server: this condition's server is the synthetic "Monitor Store" sentinel,
           so a rule aimed at a real server is not about it. */
        await AssertNotSuppressed(ExplicitMute(serverName: "some-monitored-server"));

        // Disabled: it suppresses nothing at all, so it cannot be suppressing this.
        await AssertNotSuppressed(ExplicitMute(enabled: false));

        /* A bound that has passed, judged on the INJECTED clock — the reason MuteRule grew MatchesAt. Read
           against the ambient clock instead, this case's verdict would depend on the wall-clock date the
           suite happened to run on. */
        await AssertNotSuppressed(ExplicitMute(ageDays: 30, expiresAtUtc: MuteClock.AddDays(-1)));

        /* A database pattern: this alert has no database dimension, so the rule cannot match it — the same
           answer the ordinary seam gives every alert without one. */
        var withPattern = ExplicitMute();
        withPattern.DatabasePattern = "anything";
        await AssertNotSuppressed(withPattern);

        // A different metric's name is not this metric's name.
        await AssertNotSuppressed(ExplicitMute(metric: "High CPU"));

        /* Empty string is not a naming. It is also not "unconstrained" to the matcher, which tests for null
           — so a rule written this way matches NOTHING, and reading it as explicit would hand the alert an
           off switch whose own rule could never suppress anything else. */
        await AssertNotSuppressed(ExplicitMute(metric: ""));

        static async Task AssertNotSuppressed(MuteRule rule)
        {
            var h = new Harness();
            var e = h.Build();

            await e.ApplyStaleMuteRulesAsync(new[] { Mute(StaleDays + 1), rule }, Ct);

            var fired = Assert.Single(h.Deliverer.Outcomes);
            Assert.False(fired.Muted,
                $"a rule that does not match this alert must not suppress it: {rule.Summary}");
        }
    }

    /// <summary>
    /// The fleet sentinel IS matchable, which is what makes the negative case above a real constraint rather
    /// than an artefact of fleet-level alerts being unmutable by any server-scoped rule. An operator reading
    /// "Monitor Store" out of the alert history and scoping a rule to it gets the suppression they asked for.
    /// </summary>
    [Fact]
    public async Task StaleMute_AnExplicitRuleScopedToTheFleetSentinel_DoesSuppress()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyStaleMuteRulesAsync(
            new[]
            {
                Mute(StaleDays + 1),
                ExplicitMute(serverName: DarlingSelfAlertEvaluator.StoreServerLabel),
            },
            Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.True(fired.Muted);
    }

    /// <summary>
    /// The expiry is read on the EVALUATOR'S clock, which is the whole reason
    /// <see cref="MuteRule.MatchesAt"/> exists — <c>MuteRule.IsExpired</c> consults
    /// <c>DateTime.UtcNow</c>, and this condition judges everything else on an injected instant.
    ///
    /// <para>THE discriminating fixture: a bound that is in the future relative to the harness clock and in
    /// the PAST relative to the wall clock. Against the ambient clock the rule reads lapsed and this reds —
    /// so it is the one case that can tell the two clocks apart. Its sibling, a bound already passed on both
    /// clocks, agrees either way and proves nothing about which was consulted.</para>
    ///
    /// <para>The wall-clock version of this defect would not have failed consistently, which is worse than
    /// failing: it would have passed until the fixture's bound went by, then started reddening on a date
    /// nobody changed anything on.</para>
    /// </summary>
    [Fact]
    public async Task StaleMute_AnExplicitRuleBoundInTheHarnessFuture_StillSuppresses()
    {
        var h = new Harness();
        var e = h.Build();

        var bound = MuteClock.AddDays(30);
        Assert.True(bound < DateTime.UtcNow,
            "the fixture must sit in the harness's future and the wall clock's past, or it cannot tell the two apart");

        await e.ApplyStaleMuteRulesAsync(
            new[] { Mute(StaleDays + 1), ExplicitMute(expiresAtUtc: bound) }, Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.True(fired.Muted);
    }

    /// <summary>
    /// "Explicit" is the MATCHER's own answer about the metric dimension, not a second opinion this condition
    /// formed. <see cref="MuteRule.NamesMetric"/> and <see cref="MuteRule.MatchesAt"/> must agree for a rule
    /// constrained by the metric alone, in both directions, or the split would be an assertion about the
    /// matcher rather than a reading of it — and a rule could be called deliberate while matching nothing,
    /// or incidental while matching.
    ///
    /// <para>Case is part of the claim: the metric arm is <c>OrdinalIgnoreCase</c>, so a differently-cased
    /// spelling of the name is still a naming. A <c>NamesMetric</c> that compared ordinally would let a
    /// lower-cased rule suppress nothing while <c>get_mute_rules</c> showed the operator a rule that reads
    /// exactly right.</para>
    /// </summary>
    [Theory]
    [InlineData("Stale Mute Rules", true)]
    [InlineData("stale mute rules", true)]
    [InlineData("STALE MUTE RULES", true)]
    [InlineData("Stale Mute Rule", false)]
    [InlineData("Stale", false)]
    [InlineData("Stale Mute Rules Cleared", false)]
    [InlineData("", false)]
    [InlineData(null, false)]
    public void MuteRule_NamesMetric_AgreesWithTheMatcherItself(string? ruleMetric, bool names)
    {
        var rule = new MuteRule { MetricName = ruleMetric };
        var context = new AlertMuteContext
        {
            ServerName = DarlingSelfAlertEvaluator.StoreServerLabel,
            MetricName = DarlingSelfAlertEvaluator.StaleMuteMetric,
        };

        Assert.Equal(names, rule.NamesMetric(DarlingSelfAlertEvaluator.StaleMuteMetric));

        /* Constrained by the metric alone, so the matcher's verdict IS its metric arm's verdict — except for
           the null spelling, which constrains nothing and therefore matches while naming nothing. That
           asymmetry is the whole point of the split: matching is not deciding. */
        Assert.Equal(names || ruleMetric is null, rule.MatchesAt(context, MuteClock));
    }

    /// <summary>
    /// A standing condition on its OWN re-fire interval, not the shared alert cooldown. The middle step is
    /// the discriminating one: it sits well past the alert cooldown's own CEILING, so a version that used
    /// <c>CooldownElapsed</c> like every sibling reds here under any configured value rather than only under
    /// the shipped default.
    ///
    /// <para>It stayed daily after #3348 gave the alert an off switch, on reasoning that never depended on
    /// being unsuppressible: the subject is a creation date against a seven-day bound, identical on every
    /// sweep, and a five-minute cadence would make a permanent mute the only survivable configuration —
    /// manufacturing the blind spot the condition exists to report.</para>
    /// </summary>
    [Fact]
    public async Task StaleMute_StandingCondition_ReFiresOnItsOwnDailyInterval_NotTheAlertCooldown()
    {
        var h = new Harness();
        var e = h.Build();
        var rules = new[] { Mute(StaleDays + 1) };

        await e.ApplyStaleMuteRulesAsync(rules, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        /* Past the alert cooldown's clamp ceiling (120 minutes) and still well inside the daily interval. */
        h.Now = h.Now.AddHours(6);
        await e.ApplyStaleMuteRulesAsync(rules, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        // A day on, still unbounded and still old: re-states the standing reminder, once.
        h.Now = h.Now.Add(DarlingSelfAlertEvaluator.StaleMuteRefire);
        await e.ApplyStaleMuteRulesAsync(rules, Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task StaleMute_Resolves_WhenTheRuleIsGone_AndIsIdempotentAfterwards()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyStaleMuteRulesAsync(new[] { Mute(StaleDays + 1) }, Ct);
        Assert.Single(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);           // the fire routes through the (recording) deliverer

        // Deleted: ONE resolution row, no additional fire.
        await e.ApplyStaleMuteRulesAsync(Array.Empty<MuteRule>(), Ct);
        Assert.Single(h.Deliverer.Outcomes);
        var resolution = Assert.Single(h.History.Records);
        Assert.Equal(DarlingSelfAlertEvaluator.StaleMuteResolvedMetric, resolution.MetricName);

        // A second clear sweep is idempotent — the edge already cleared.
        await e.ApplyStaleMuteRulesAsync(Array.Empty<MuteRule>(), Ct);
        Assert.Single(h.History.Records);
    }

    [Fact]
    public async Task StaleMute_Resolves_WhenTheRuleIsGivenAnExpiry_RatherThanDeleted()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyStaleMuteRulesAsync(new[] { Mute(StaleDays + 1) }, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        /* Giving the rule a bound is the OTHER remedy, and the cheaper one — the mute keeps working and
           now reviews itself. It must clear the alert exactly like a delete. The rule is the SAME rule:
           same id, same age, same enabled state, so the bound is the only thing that changed. */
        await e.ApplyStaleMuteRulesAsync(
            new[] { Mute(StaleDays + 1, expiresAtUtc: MuteClock.AddDays(7)) }, Ct);

        var resolution = Assert.Single(h.History.Records);
        Assert.Equal(DarlingSelfAlertEvaluator.StaleMuteResolvedMetric, resolution.MetricName);
    }

    /// <summary>
    /// #3354, the second-order half. This condition reads the LIVE <c>MuteRuleService</c> cache, which is
    /// exactly why it is the surface a wrongly-emptied cache damages most: with the cache empty it finds
    /// nothing stale, clears the edge and writes a RESOLUTION — the surface built to make an invisible mute
    /// visible asserting that nothing is being suppressed, at the moment everything has been un-suppressed.
    ///
    /// <para>So the fixture is a real service over a scripted store rather than a hand-built rule list: the
    /// claim is about what this condition sees AFTER a failed reload, and a list handed in directly cannot
    /// express a failed reload at all.</para>
    ///
    /// <para>Three steps, because the middle one alone would be satisfied by a condition that never
    /// resolves anything. A failed read must not clear it; a SUCCESSFUL empty read — the operator deleting
    /// the rule, which is the whole point of the resolution — still must.</para>
    /// </summary>
    [Fact]
    public async Task StaleMute_AFailedMuteReload_CannotReportAllClear_ButAnEmptyOneStillDoes()
    {
        var h = new Harness();
        var e = h.Build();

        var store = new ScriptedMuteRuleStore()
            .Returning(Mute(StaleDays + 1))
            .Failing()
            .Returning();
        var service = new MuteRuleService(
            store, Microsoft.Extensions.Logging.Abstractions.NullLogger<MuteRuleService>.Instance);

        await service.LoadAsync();
        await e.ApplyStaleMuteRulesAsync(service.GetRules(), Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(DarlingSelfAlertEvaluator.StaleMuteMetric, fired.MetricName);
        Assert.Empty(h.History.Records);

        /* The reload faults. The rules stay in force inside the service, so this condition still sees the
           rule it reported — and writes nothing, because the standing condition has not changed. */
        await Assert.ThrowsAsync<InvalidOperationException>(service.LoadAsync);
        await e.ApplyStaleMuteRulesAsync(service.GetRules(), Ct);

        Assert.Single(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);

        /* The operator deletes it for real. Same evaluator, same edge, and the only thing that differs is
           the store's answer — so the resolution this condition exists to write still gets written. */
        await service.LoadAsync();
        await e.ApplyStaleMuteRulesAsync(service.GetRules(), Ct);

        var resolution = Assert.Single(h.History.Records);
        Assert.Equal(DarlingSelfAlertEvaluator.StaleMuteResolvedMetric, resolution.MetricName);
    }

    [Fact]
    public async Task StaleMute_QuietStore_WritesNothingAtAll()
    {
        var h = new Harness();
        var e = h.Build();

        /* A store that never had a stale mute must not accumulate resolution rows on every tick. */
        await e.ApplyStaleMuteRulesAsync(Array.Empty<MuteRule>(), Ct);
        await e.ApplyStaleMuteRulesAsync(new[] { Mute(1) }, Ct);

        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);
    }

    [Fact]
    public async Task StaleMute_Disabled_DoesNothing()
    {
        var h = new Harness();
        h.Settings.AlertsEnabled = false;
        var e = h.Build();

        await e.ApplyStaleMuteRulesAsync(new[] { Mute(StaleDays + 100) }, Ct);

        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);
    }

    /// <summary>
    /// The list is capped but the count is not, and the lines that survive the cap are the OLDEST — the ones
    /// most worth reading.
    ///
    /// <para>The ages are a scrambled permutation on purpose. With arrival order equal to age order (or its
    /// reverse) the fixture cannot tell a real sort from an accident: a mutation replacing the sort with
    /// <c>Reverse()</c> survived exactly that way, because arrival happened to be youngest-first.</para>
    /// </summary>
    [Fact]
    public async Task StaleMute_CapsTheListedRules_AndKeepsTheOldest_ButTheCountReflectsAll()
    {
        var h = new Harness();
        var e = h.Build();

        /* 7 is coprime with 31, so (i * 7) % 31 over i = 1..30 is a permutation of 1..30 in scrambled
           order — 30 distinct ages, none of them in arrival sequence. */
        var many = Enumerable.Range(1, 30)
            .Select(i => Mute(StaleDays + ((i * 7) % 31), id: $"rule-{i}"))
            .ToArray();
        var oldest = many.OrderBy(r => r.CreatedAtUtc).First();
        var youngest = many.OrderByDescending(r => r.CreatedAtUtc).First();

        await e.ApplyStaleMuteRulesAsync(many, Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("30", fired.CurrentValue);      // the count is not truncated by the list cap
        Assert.Contains("more", fired.DetailText!, StringComparison.OrdinalIgnoreCase);
        Assert.Contains($"Rule {oldest.Id}:", fired.DetailText);
        Assert.DoesNotContain($"Rule {youngest.Id}:", fired.DetailText);
        Assert.Contains(
            $"oldest {(MuteClock - oldest.CreatedAtUtc).TotalDays:F0} days", fired.DetailText);
    }

    /// <summary>
    /// The reason and the pattern fields are operator-authored free text, and the alert's
    /// <c>detail_text</c> is later re-parsed by <see cref="AlertMuteContext.PopulateFromDetailText"/> for the
    /// viewer's mute-from-history pre-fill. A crafted value carrying a newline plus a label could otherwise
    /// forge a mute-context field — the #3304 spoof, one surface over.
    /// </summary>
    [Fact]
    public async Task StaleMute_SanitizesTheOperatorText_DefeatingTheMuteSpoof()
    {
        var h = new Harness();
        var e = h.Build();

        var rule = Mute(StaleDays + 1, reason: "Innocent\nDatabase: master", id: "rule-spoof");
        rule.DatabasePattern = "also\nWait Type: PAGEIOLATCH_SH";

        await e.ApplyStaleMuteRulesAsync(new[] { rule }, Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        var ctx = new AlertMuteContext();
        ctx.PopulateFromDetailText(fired.DetailText);
        Assert.Null(ctx.DatabaseName);
        Assert.Null(ctx.WaitType);
    }

    /// <summary>
    /// The severity tier rests on <see cref="MuteRule.MatchesEveryAlert"/> meaning what it says, so pin the
    /// claim itself: a rule that reports matching every alert really does accept an arbitrary one.
    ///
    /// <para>The per-dimension half is DERIVED FROM THE TYPE rather than listing the fields, because the
    /// failure this guards is a SEVENTH match dimension added to <c>Matches</c> and missed by the description
    /// list — and a test that enumerates the same set the code does cannot see that. Every existing dimension
    /// is a writable <c>string?</c>, so walking those (bar the two that are not dimensions) covers a new one
    /// for free: constrained by it alone, the rule would still claim to match everything, and this reds.</para>
    /// </summary>
    [Fact]
    public void MuteRule_MatchesEveryAlert_AgreesWithSummary_AndWithMatchesItself()
    {
        var anyAlert = new AlertMuteContext
        {
            ServerName = "ANY-SERVER",
            MetricName = "High CPU",
            DatabaseName = "AnyDb",
            QueryText = "SELECT 1",
            WaitType = "PAGEIOLATCH_SH",
            JobName = "AnyJob",
        };

        var unconstrained = new MuteRule();
        Assert.True(unconstrained.MatchesEveryAlert);
        Assert.Equal("(matches all alerts)", unconstrained.Summary);
        Assert.True(unconstrained.Matches(anyAlert));

        /* Not a match dimension: the rule's identity and the operator's note. RecurTimeZone is not one either:
           it names the clock a recurring window reads (#7040) and narrows when a rule applies, not which alerts
           it matches. Action (#7083) is not one either: it says what a matching alert is handed to (a mute or the
           daily digest), not which alerts match. Everything else that is a writable string IS one, which is what
           makes this loop cover a dimension added later. */
        var notDimensions = new[] { nameof(MuteRule.Id), nameof(MuteRule.Reason), nameof(MuteRule.RecurTimeZone), nameof(MuteRule.Action) };
        var dimensions = typeof(MuteRule).GetProperties()
            .Where(p => p.PropertyType == typeof(string) && p.CanWrite && p.CanRead)
            .Where(p => !notDimensions.Contains(p.Name, StringComparer.Ordinal))
            .ToList();

        Assert.NotEmpty(dimensions);
        foreach (var dimension in dimensions)
        {
            var rule = new MuteRule();
            dimension.SetValue(rule, "constrained");

            Assert.False(rule.MatchesEveryAlert,
                $"a rule constrained by {dimension.Name} alone still claims to match every alert. "
                + "MuteRule.MatchDescriptions does not know about that dimension");
            Assert.NotEqual("(matches all alerts)", rule.Summary);
        }
    }

    /// <summary>The history grids style and render by metric NAME, so the two names must classify the way the
    /// fire site assumes: the firing one is an actionable warning whose value is a whole count, and the
    /// resolution one is recognized as a resolution (otherwise it renders as a live alert).</summary>
    [Fact]
    public void StaleMute_MetricNames_ClassifyAsACountAlertAndAResolution()
    {
        Assert.False(AlertMetricClassifier.IsResolution(DarlingSelfAlertEvaluator.StaleMuteMetric));
        Assert.True(AlertMetricClassifier.IsWarning(DarlingSelfAlertEvaluator.StaleMuteMetric));
        Assert.False(AlertMetricClassifier.IsCritical(DarlingSelfAlertEvaluator.StaleMuteMetric));
        Assert.Equal("3", AlertMetricClassifier.FormatHistoryValue(DarlingSelfAlertEvaluator.StaleMuteMetric, 3));
        /* Not state-only: a stored 0 on this metric would be a real count of zero, not a missing value. */
        Assert.False(AlertMetricClassifier.IsStateOnly(DarlingSelfAlertEvaluator.StaleMuteMetric));

        Assert.True(AlertMetricClassifier.IsResolution(DarlingSelfAlertEvaluator.StaleMuteResolvedMetric));
    }

    /// <summary>Both names must reach a real triage mapping rather than the thin fallback — the drill-down
    /// IS the remedy here (the rule list), so a rename that silently downgraded it would leave the alert
    /// telling an operator to go and look with no link to look through.</summary>
    [Fact]
    public void StaleMute_TriagePage_DrillsIntoTheRuleList_ForBothTheFiringAndTheResolution()
    {
        var firing = DarlingTriageEndpoint.SectionsFor(DarlingSelfAlertEvaluator.StaleMuteMetric);
        Assert.NotSame(DarlingTriageEndpoint.DefaultSections, firing);
        Assert.Contains(firing, s => s.Read == "get_mute_rules");
        /* Fleet-level: these alerts fire under the synthetic store label, which resolves to no server. */
        Assert.All(firing, s => Assert.True(s.FleetLevel));

        Assert.Same(firing, DarlingTriageEndpoint.SectionsFor(DarlingSelfAlertEvaluator.StaleMuteResolvedMetric));
    }

    [Fact]
    public async Task DiskPressure_Recovery_ClearsTheWorseningWatermark_SoTheNextBreachIsFresh()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyDiskPressureAsync(5 * Gib, 100 * Gib, null, Ct);   /* breach at 5% */
        Assert.Single(h.Deliverer.Outcomes);

        await e.ApplyDiskPressureAsync(50 * Gib, 100 * Gib, null, Ct);  /* recovered */

        /* A NEW breach at the same 5% level after recovery must fire — the watermark died with the
           old episode, or a volume that oscillates around the threshold would go permanently silent. */
        h.Now = h.Now.AddMinutes(6);
        await e.ApplyDiskPressureAsync(5 * Gib, 100 * Gib, null, Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task DiskPressure_Recovery_WritesOneResolvedHistoryRow()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyDiskPressureAsync(5 * Gib, 100 * Gib, null, Ct);   /* pressure */
        Assert.Empty(h.History.Records);

        /* Free space recovered: exactly one "Store Disk Pressure Resolved" audit row, no email/webhook. */
        await e.ApplyDiskPressureAsync(50 * Gib, 100 * Gib, null, Ct);
        var resolved = Assert.Single(h.History.Records);
        Assert.Equal("Store Disk Pressure Resolved", resolved.MetricName);
        Assert.False(resolved.AlertSent);
        Assert.Equal(AlertDelivery.ChannelNotApplicable, resolved.NotificationType);
        Assert.Single(h.Deliverer.Outcomes);   /* only the original fire went to the deliverer */

        /* Still healthy on the next sweep — no duplicate resolved row (resolution is edge-triggered too). */
        await e.ApplyDiskPressureAsync(50 * Gib, 100 * Gib, null, Ct);
        Assert.Single(h.History.Records);
    }

    [Fact]
    public async Task DiskPressure_UndeterminableFreeSpace_DoesNotFire()
    {
        /* A remote BYO store whose volume the service cannot see (null free/total) never alarms — even though
           a store size is known, it is context only and never the trigger. */
        var h = new Harness();
        var e = h.Build();

        await e.ApplyDiskPressureAsync(null, null, storeSizeBytes: 999 * Gib, Ct);
        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task DiskPressure_AlertsDisabled_DoesNotFire()
    {
        var h = new Harness();
        h.Settings.AlertsEnabled = false;
        var e = h.Build();

        await e.ApplyDiskPressureAsync(1 * Gib, 100 * Gib, null, Ct);
        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task DiskPressure_ThrowingMuteCheck_IsIsolated_DoesNotPropagate()
    {
        /* MAJOR: the disk-pressure sweep-loop body has no catch-all of its own, and the pre-deliver mute check
           (_isAlertMuted -> a mute rule's Matches()) is NOT internally isolated. EvaluateDiskPressureAsync must
           swallow a throw there — otherwise a single broken mute rule stops collection for the whole fleet. */
        var h = new Harness { MuteThrows = true };
        var e = h.Build();

        /* Must NOT throw (would propagate out of the un-guarded worker loop). */
        await e.EvaluateDiskPressureAsync(5 * Gib, 100 * Gib, storeSizeBytes: 20 * Gib, Ct);

        /* The throw happened in the mute check, before delivery — nothing was delivered, and we're still alive. */
        Assert.Empty(h.Deliverer.Outcomes);

        /* The isolation lives in the Evaluate wrapper (the worker's entry point), not the sibling-style
           un-isolated Apply: a fresh evaluator's Apply lets the same throw propagate. */
        var e2 = new Harness { MuteThrows = true }.Build();
        await Assert.ThrowsAsync<InvalidOperationException>(
            () => e2.ApplyDiskPressureAsync(5 * Gib, 100 * Gib, null, Ct));
    }

    /* ---------------- compression-job self-heal (#1581) ---------------- */

    /// <summary>Records the job_ids passed to the re-arm delegate and returns a configurable success.</summary>
    private sealed class RearmRecorder
    {
        public List<long> Calls { get; } = new();
        public bool Result { get; set; } = true;
        public Func<long, Task<bool>> Delegate => id =>
        {
            Calls.Add(id);
            return Task.FromResult(Result);
        };
    }

    /// <summary>
    /// The pre-#3816 fixture, now returning the whole pass (#3816): the same <c>-infinity</c> compression
    /// rows, plus the census the evaluator's summary line and failure arm read. Both come from the same job
    /// ids on purpose — a stuck job IS a job the pass read, so a census that omitted it would be a shape no
    /// real read produces.
    /// </summary>
    private static StorePolicyJobHealth Stuck(params long[] jobIds) => Reading(StuckJobs(jobIds));

    private static IReadOnlyList<StuckPolicyJob> StuckJobs(params long[] jobIds)
    {
        var list = new List<StuckPolicyJob>();
        foreach (var id in jobIds)
        {
            list.Add(new StuckPolicyJob(
                id, "wait_stats", "next_start is -infinity. The scheduler will never run it again",
                Arm: StuckPolicyJobArm.NextStartNegativeInfinity));
        }

        return list;
    }

    /// <summary>A pass that read these jobs and flagged none (#12628: not the same as an unread pass).</summary>
    private static StorePolicyJobHealth Answered(IReadOnlyList<PolicyJobRunReading> jobs) =>
        new(Array.Empty<StuckPolicyJob>(), jobs);

    /// <summary>One pass whose census is exactly its stuck jobs, plus any extra healthy rows a pin needs.</summary>
    private static StorePolicyJobHealth Reading(
        IReadOnlyList<StuckPolicyJob> stuck, params PolicyJobRunReading[] alsoRead) =>
        new(stuck,
            stuck.Select(j => new PolicyJobRunReading(
                    j.JobId, j.Family, j.HypertableName, Held: false, LastRunStatus: null, TotalFailures: 0))
                .Concat(alsoRead)
                .ToList());

    [Fact]
    public async Task StoreUpgrade_Succeeded_FiresOnceNamingBothVersions()
    {
        var h = new Harness();
        var e = h.Build();

        await e.EvaluateStoreUpgradeAsync(
            new DarlingSelfAlertEvaluator.StoreUpgradeReport(
                Succeeded: true, FromMajor: 17, ToMajor: 18,
                FromTimescale: "2.17.2", ToTimescale: "2.28.1",
                FailedStep: null, FailureMessage: null, WithoutRollbackCopy: false),
            Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Store Runtime Upgrade", fired.MetricName);
        Assert.Equal("storeupgrade", fired.ServerKey);   /* fleet-level, never parses as a server_id */
        Assert.Equal(AlertSeverityLevel.Warning, fired.Severity);
        Assert.Contains("PostgreSQL 18", fired.ShortMessage, StringComparison.Ordinal);
        /* Both extension versions belong in the detail: "which TimescaleDB am I on now" is the first thing
           asked after an upgrade, and #1705 happened because nobody could answer it. */
        Assert.Contains("2.17.2", fired.DetailText, StringComparison.Ordinal);
        Assert.Contains("2.28.1", fired.DetailText, StringComparison.Ordinal);
        /* A copy-mode upgrade keeps a rollback copy, and the alert says so. */
        Assert.Contains("rollback copy", fired.DetailText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task StoreUpgrade_SucceededWithABookkeepingWarning_AlarmsInsteadOfReassuring()
    {
        var h = new Harness();
        var e = h.Build();

        /* A post-commit bookkeeping failure arrives as Succeeded WITH a message: the store IS upgraded and
           verified, but cleanup did not finish. The alert must say so — an operator receiving "upgraded, the
           rollback copy ages out automatically" while the service log says the retention marker could not be
           written is worse than either surface alone, because the alert is the one that reaches them. */
        await e.EvaluateStoreUpgradeAsync(
            new DarlingSelfAlertEvaluator.StoreUpgradeReport(
                Succeeded: true, FromMajor: 17, ToMajor: 18,
                FromTimescale: "2.28.1", ToTimescale: "2.28.1",
                FailedStep: null,
                FailureMessage: "the rollback copy's retention marker could not be written (There is not enough space on the disk.)",
                WithoutRollbackCopy: false),
            Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Store Runtime Upgrade", fired.MetricName);
        /* Escalated: this one needs somebody to go and look. */
        Assert.Equal(AlertSeverityLevel.Critical, fired.Severity);
        Assert.Contains("did NOT complete", fired.ShortMessage, StringComparison.Ordinal);
        /* The actual reason has to survive the hop from the orchestration through the worker's mapping. */
        Assert.Contains("not enough space on the disk", fired.DetailText, StringComparison.Ordinal);
        /* And the reassuring sentence must be REPLACED, not merely appended to — the retention marker is
           precisely what failed, so promising it ages out automatically would be actively wrong. */
        Assert.DoesNotContain("then deleted automatically", fired.DetailText, StringComparison.Ordinal);
        /* The corrected wording: the copy DOES age out, one start later, because the sweep reads a
           missing counter as 1. Telling an operator it never ages out would send them to delete a
           multi-gigabyte directory for no reason — the same class of false operator-facing claim this
           whole round was about, just erring toward extra work instead of false comfort. */
        Assert.Contains("ages out one start later than usual", fired.DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain("will not age out on its own", fired.DetailText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task StoreUpgrade_HardLinkMode_SaysThereIsNoRollback()
    {
        var h = new Harness();
        var e = h.Build();

        await e.EvaluateStoreUpgradeAsync(
            new DarlingSelfAlertEvaluator.StoreUpgradeReport(
                Succeeded: true, FromMajor: 17, ToMajor: 18,
                FromTimescale: "2.28.1", ToTimescale: "2.28.1",
                FailedStep: null, FailureMessage: null, WithoutRollbackCopy: true),
            Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        /* The one thing an operator must know after a link-mode upgrade: the way back is a backup, and if
           they do not have one they need to find out NOW rather than when they need it. */
        Assert.Contains("NO rollback copy", fired.DetailText, StringComparison.Ordinal);
        Assert.Contains("restore from backup", fired.DetailText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task StoreUpgrade_Failed_FiresCriticalNamingTheStep_AndSaysTheStoreStillRuns()
    {
        var h = new Harness();
        var e = h.Build();

        await e.EvaluateStoreUpgradeAsync(
            new DarlingSelfAlertEvaluator.StoreUpgradeReport(
                Succeeded: false, FromMajor: 17, ToMajor: 18,
                FromTimescale: "2.28.1", ToTimescale: "2.28.1",
                FailedStep: "pg_upgrade-check", FailureMessage: "pg_upgrade --check failed (exit 1)",
                WithoutRollbackCopy: false),
            Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Store Runtime Upgrade", fired.MetricName);
        Assert.Equal(AlertSeverityLevel.Critical, fired.Severity);
        /* Naming the failed step is the difference between an actionable page and "something broke". */
        Assert.Contains("pg_upgrade-check", fired.ShortMessage, StringComparison.Ordinal);
        Assert.Contains("pg_upgrade-check", fired.DetailText, StringComparison.Ordinal);
        /* And the reassurance that matters at 3am: the monitor is still monitoring, and nothing was lost. */
        Assert.Contains("collecting normally", fired.DetailText, StringComparison.Ordinal);
        Assert.Contains("no data was lost", fired.DetailText, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task StoreUpgrade_RespectsTheMasterAlertsSwitch()
    {
        var h = new Harness();
        h.Settings.AlertsEnabled = false;
        var e = h.Build();

        await e.EvaluateStoreUpgradeAsync(
            new DarlingSelfAlertEvaluator.StoreUpgradeReport(
                true, 17, 18, "2.28.1", "2.28.1", null, null, false),
            Ct);

        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task CompressionJobs_FirstDetection_RearmsOnce_AndFiresCritical()
    {
        var h = new Harness();
        var e = h.Build();
        var rearm = new RearmRecorder();

        await e.ApplyPolicyJobsStuckAsync(Stuck(1001), rearm.Delegate, Ct);

        /* Re-armed exactly once. */
        Assert.Equal(1001L, Assert.Single(rearm.Calls));

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Compression Job Stuck", fired.MetricName);
        Assert.Equal(AlertSeverityLevel.Critical, fired.Severity);
        Assert.Equal("compressjob:1001", fired.ServerKey);  /* prefixed so it never parses as a server_id */
        Assert.Contains("auto-re-armed", fired.ShortMessage, StringComparison.Ordinal);
    }

    [Fact]
    public async Task CompressionJobs_ReHangAfterSelfHeal_Escalates_AndStopsRearming()
    {
        var h = new Harness();
        var e = h.Build();
        var rearm = new RearmRecorder();

        /* Check 1: detect + re-arm + fire. */
        await e.ApplyPolicyJobsStuckAsync(Stuck(1001), rearm.Delegate, Ct);

        /* Check 2 (an hour later): STILL stuck = a re-hang. Escalate, and do NOT re-arm again. */
        h.Now = h.Now.AddHours(1);
        await e.ApplyPolicyJobsStuckAsync(Stuck(1001), rearm.Delegate, Ct);

        Assert.Single(rearm.Calls);  /* never re-armed a second time */
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        var escalated = h.Deliverer.Outcomes[1];
        Assert.Equal(AlertSeverityLevel.Critical, escalated.Severity);
        Assert.Contains("re-hung", escalated.ShortMessage, StringComparison.Ordinal);
    }

    [Fact]
    public async Task CompressionJobs_AfterEscalation_NeverRearms_ReFiresOnlyOnTheConnectionRefire()
    {
        var h = new Harness { ConnectionRefireMinutes = 5 };
        var e = h.Build();
        var rearm = new RearmRecorder();

        await e.ApplyPolicyJobsStuckAsync(Stuck(1001), rearm.Delegate, Ct);  /* detect + re-arm */
        h.Now = h.Now.AddHours(1);
        await e.ApplyPolicyJobsStuckAsync(Stuck(1001), rearm.Delegate, Ct);  /* escalate (fire) */
        Assert.Equal(2, h.Deliverer.Outcomes.Count);

        /* One minute after the escalation, inside connection_refire_minutes (5): no re-fire, no re-arm. */
        h.Now = h.Now.AddMinutes(1);
        await e.ApplyPolicyJobsStuckAsync(Stuck(1001), rearm.Delegate, Ct);
        Assert.Single(rearm.Calls);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);

        /* connection_refire_minutes (5) has passed: re-fires (still no re-arm). */
        h.Now = h.Now.AddMinutes(5);
        await e.ApplyPolicyJobsStuckAsync(Stuck(1001), rearm.Delegate, Ct);
        Assert.Single(rearm.Calls);
        Assert.Equal(3, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task CompressionJobs_RearmFailure_EscalatesImmediately_AndNeverRetriesRearm()
    {
        var h = new Harness();
        var e = h.Build();
        var rearm = new RearmRecorder { Result = false };  /* alter_job fails (e.g. permission) */

        await e.ApplyPolicyJobsStuckAsync(Stuck(1001), rearm.Delegate, Ct);

        /* Tried once, failed -> escalated with an "auto-re-arm FAILED" alert. */
        Assert.Single(rearm.Calls);
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(AlertSeverityLevel.Critical, fired.Severity);
        Assert.Contains("FAILED", fired.ShortMessage, StringComparison.Ordinal);

        /* Next check: never retries the re-arm (already escalated). */
        h.Now = h.Now.AddHours(1);
        await e.ApplyPolicyJobsStuckAsync(Stuck(1001), rearm.Delegate, Ct);
        Assert.Single(rearm.Calls);
    }

    [Fact]
    public async Task CompressionJobs_Recovery_WritesOneResolutionRow_AndClearsState()
    {
        var h = new Harness();
        var e = h.Build();
        var rearm = new RearmRecorder();

        await e.ApplyPolicyJobsStuckAsync(Stuck(1001), rearm.Delegate, Ct);  /* stuck */
        Assert.Empty(h.History.Records);

        /* No longer stuck: exactly one "Compression Job Recovered" audit row (BuildResolutionRecord maps the
           resolution Title onto the history MetricName, mirroring the disk-pressure recovery). */
        await e.ApplyPolicyJobsStuckAsync(Answered(Stuck(1001).Jobs), rearm.Delegate, Ct); /* read, job healthy (#12628) */
        var resolved = Assert.Single(h.History.Records);
        Assert.Equal("Compression Job Recovered", resolved.MetricName);
        Assert.False(resolved.AlertSent); /* #3169: a resolution has no send channel to have used */
        Assert.Contains("running on schedule again", resolved.DetailText, StringComparison.Ordinal);

        /* Still healthy next check — no duplicate resolution (edge-triggered), and a re-stuck job would be a
           fresh first-detection again (state was cleared) -> a new re-arm. */
        await e.ApplyPolicyJobsStuckAsync(Stuck(), rearm.Delegate, Ct);
        Assert.Single(h.History.Records);

        await e.ApplyPolicyJobsStuckAsync(Stuck(1001), rearm.Delegate, Ct);
        Assert.Equal(2, rearm.Calls.Count);  /* re-stuck after recovery -> re-armed fresh */
    }

    /* ---------------- #7076: the restart seed of a stuck policy job, and the close of an ended episode ---------------- */

    private static Harness HarnessWithOpenJobRow(string? step)
    {
        var h = new Harness();
        h.History.OpenFireFor = (key, metric) => metric == "Compression Job Stuck" && key == "compressjob:1001"
            ? new AlertHistoryFire(
                h.Now.AddDays(-2), 0,
                step is null ? null : AlertContextSerializer.Serialize(new AlertContext { PolicyJobStep = step }))
            : null;
        return h;
    }

    [Fact]
    public async Task CompressionJobs_FirstPass_SeededReArmed_SendsTheReHungPageOnce_WithoutReArmingAgain()
    {
        var h = HarnessWithOpenJobRow(AlertContextSerializer.PolicyJobStepReArmed);
        var e = h.Build();
        var rearm = new RearmRecorder();

        await e.ApplyPolicyJobsStuckAsync(Stuck(1001), rearm.Delegate, Ct);

        Assert.Empty(rearm.Calls);
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Contains("re-hung after self-heal", fired.ShortMessage, StringComparison.Ordinal);
        Assert.Equal(AlertContextSerializer.PolicyJobStepEscalated, fired.Context?.PolicyJobStep);

        /* The re-hang was announced, so the job is now escalated: the next pass sends nothing and still does not re-arm. */
        await e.ApplyPolicyJobsStuckAsync(Stuck(1001), rearm.Delegate, Ct);
        Assert.Empty(rearm.Calls);
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Theory]
    [InlineData("Escalated")]
    [InlineData(null)]
    public async Task CompressionJobs_FirstPass_SeededEscalated_NeitherReArmsNorPages(string? step)
    {
        var h = HarnessWithOpenJobRow(step);
        var e = h.Build();
        var rearm = new RearmRecorder();

        await e.ApplyPolicyJobsStuckAsync(Stuck(1001), rearm.Delegate, Ct);
        await e.ApplyPolicyJobsStuckAsync(Stuck(1001), rearm.Delegate, Ct);

        Assert.Empty(rearm.Calls);
        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Contains(h.History.OpenFireQuestions, q => q.ServerKey == "compressjob:1001" && q.Metric == "Compression Job Stuck");
    }

    [Fact]
    public async Task CompressionJobs_FirstPass_HealthyJobWithAnOpenRow_WritesItsResolution_SoALaterStickIsANewEpisode()
    {
        var h = HarnessWithOpenJobRow(AlertContextSerializer.PolicyJobStepEscalated);
        var e = h.Build();
        var rearm = new RearmRecorder();
        var healthy = Reading(StuckJobs(), new PolicyJobRunReading(
            1001, TimescaleSupport.StorePolicyJobFamily.Compression, "wait_stats", Held: false, LastRunStatus: null, TotalFailures: 0));

        await e.ApplyPolicyJobsStuckAsync(healthy, rearm.Delegate, Ct);

        var resolved = Assert.Single(h.History.Records);
        Assert.Equal("Compression Job Recovered", resolved.MetricName);
        Assert.Equal("compressjob:1001", resolved.AlertKey);

        /* Checked once: the same healthy job on the next pass reads the history no more. */
        var asked = h.History.OpenFireQuestions.Count;
        await e.ApplyPolicyJobsStuckAsync(healthy, rearm.Delegate, Ct);
        Assert.Equal(asked, h.History.OpenFireQuestions.Count);
        Assert.Single(h.History.Records);
    }

    [Fact]
    public async Task CompressionJobs_HealthyJobWithNoOpenRow_WritesNoResolution()
    {
        var h = new Harness();
        var e = h.Build();
        var healthy = Reading(StuckJobs(), new PolicyJobRunReading(
            1001, TimescaleSupport.StorePolicyJobFamily.Compression, "wait_stats", Held: false, LastRunStatus: null, TotalFailures: 0));

        await e.ApplyPolicyJobsStuckAsync(healthy, new RearmRecorder().Delegate, Ct);

        Assert.Empty(h.History.Records);
        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task CompressionJobs_AlertsDisabled_DoesNotFireOrRearm()
    {
        var h = new Harness();
        h.Settings.AlertsEnabled = false;
        var e = h.Build();
        var rearm = new RearmRecorder();

        await e.ApplyPolicyJobsStuckAsync(Stuck(1001), rearm.Delegate, Ct);

        Assert.Empty(rearm.Calls);
        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task CompressionJobs_MultipleStuckJobs_EachRearmedOncePerCheck()
    {
        var h = new Harness();
        var e = h.Build();
        var rearm = new RearmRecorder();

        await e.ApplyPolicyJobsStuckAsync(Stuck(1001, 1002, 1003), rearm.Delegate, Ct);

        Assert.Equal(new[] { 1001L, 1002L, 1003L }, rearm.Calls);
        Assert.Equal(3, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task CompressionJobs_EvaluateWrapper_IsolatesAThrowingSeam_DoesNotPropagate()
    {
        /* The worker's compression sweep opens the connection OUTSIDE the evaluator; the Evaluate wrapper must
           still swallow a throw from the mute check OR the re-arm delegate so it can never propagate out of the
           un-guarded sweep loop and stop collection for the whole fleet. */
        var h = new Harness { MuteThrows = true };
        var e = h.Build();

        /* A throwing mute check (inside FireAsync, after a successful re-arm) is isolated. */
        await e.EvaluatePolicyJobsAsync(Stuck(1001), _ => Task.FromResult(true), Ct);
        Assert.Empty(h.Deliverer.Outcomes);

        /* A throwing re-arm delegate is isolated too. */
        var e2 = new Harness().Build();
        await e2.EvaluatePolicyJobsAsync(Stuck(1002), _ => throw new InvalidOperationException("boom"), Ct);
    }

    /* ---------------- #3591: a crash-backoff row the scheduler recovers by itself ---------------- */

    /// <summary>The 2.26.4+ shape of the -infinity row: the reader marks it SchedulerRetries with the version's sentence.</summary>
    private static StorePolicyJobHealth CrashBackoff(params long[] jobIds) => Reading(CrashBackoffJobs(jobIds));

    private static IReadOnlyList<StuckPolicyJob> CrashBackoffJobs(params long[] jobIds) =>
        jobIds.Select(id => new StuckPolicyJob(
            id, "wait_stats", TimescaleSupport.NextStartNegativeInfinityCrashBackoffReason, SchedulerRetries: true,
            Arm: StuckPolicyJobArm.NextStartNegativeInfinity)).ToList();

    [Fact]
    public async Task CompressionJobs_SchedulerRetries_FirstSight_NoRearm_NoPage_LoggedAtInformation()
    {
        /* Measured on a 2.28.1 rig: alter_job(next_start => now()) against a job in crash backoff RESETS the
           backoff (the retry moved from crash+5:00 to re-arm+5:04, for the re-armed job and its un-re-armed
           sibling) and overwrites the -infinity, so a re-arm here would be a later retry and two untrue
           messages. First sight is remembered and written to the log; the scheduler gets one check cadence. */
        var h = new Harness();
        var e = h.Build();
        var rearm = new RearmRecorder();

        await e.ApplyPolicyJobsStuckAsync(CrashBackoff(1001), rearm.Delegate, Ct);

        Assert.Empty(rearm.Calls);
        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);
        /* #3816 added the unconditional per-pass summary line at Information, so this pin now names the
           entry it is about instead of asserting that Information has exactly one member. The claim is
           unchanged: the crash-backoff row produced a LOG line and no alert. */
        var info = Assert.Single(
            h.Log.Entries,
            x => x.Level == Microsoft.Extensions.Logging.LogLevel.Information
                && x.Message.Contains("crash backoff", StringComparison.Ordinal));
        Assert.Contains("1001", info.Message, StringComparison.Ordinal);
        Assert.Contains("not re-armed, not alerted", info.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task CompressionJobs_SchedulerRetries_StillThereAnHourOn_EscalatesOnce_NeverRearms()
    {
        /* The scheduler's own retry did not clear it within a check cadence — the jittered backoff fell past
           the check, or the job crashed again and its backoff doubled. Either is a human's to read about in
           the PostgreSQL log; neither is helped by alter_job. One Critical page, then the escalated state's
           connection_refire_minutes re-fires (off here), and no re-arm at any point. */
        var h = new Harness();
        var e = h.Build();
        var rearm = new RearmRecorder();

        await e.ApplyPolicyJobsStuckAsync(CrashBackoff(1001), rearm.Delegate, Ct);
        h.Now = h.Now.AddHours(1);
        await e.ApplyPolicyJobsStuckAsync(CrashBackoff(1001), rearm.Delegate, Ct);

        Assert.Empty(rearm.Calls);
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Compression Job Stuck", fired.MetricName);
        Assert.Equal(AlertSeverityLevel.Critical, fired.Severity);
        Assert.Equal("compressjob:1001", fired.ServerKey);
        Assert.Contains("still in crash backoff", fired.ShortMessage, StringComparison.Ordinal);
        Assert.Contains("escalated", fired.ShortMessage, StringComparison.Ordinal);
        Assert.DoesNotContain("re-armed", fired.ShortMessage, StringComparison.Ordinal);

        /* Escalated: an hour later, still there, still no re-arm. #5493: the escalation page was this occurrence's
           alert, so nothing more is sent while refire is off. */
        h.Now = h.Now.AddHours(1);
        await e.ApplyPolicyJobsStuckAsync(CrashBackoff(1001), rearm.Delegate, Ct);
        Assert.Empty(rearm.Calls);
        Assert.Single(h.Deliverer.Outcomes);

        /* With connection_refire_minutes on, the standing job is paged again once the interval passed. */
        h.ConnectionRefireMinutes = 30;
        await e.ApplyPolicyJobsStuckAsync(CrashBackoff(1001), rearm.Delegate, Ct);
        Assert.Empty(rearm.Calls);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Contains("after escalation", h.Deliverer.Outcomes[1].ShortMessage, StringComparison.Ordinal);
    }

    [Fact]
    public async Task CompressionJobs_SchedulerRetries_ClearsBeforeTheSecondCheck_NoResolutionRow_StateDropped()
    {
        /* The expected path on the fleet: the scheduler re-ran the job inside the hour. Nothing was paged, so
           nothing is "Recovered" — a lone resolution with no alert before it is the message shape #3575
           removed. The state is gone, so a later genuine sighting is a fresh first sight. */
        var h = new Harness();
        var e = h.Build();
        var rearm = new RearmRecorder();

        await e.ApplyPolicyJobsStuckAsync(CrashBackoff(1001), rearm.Delegate, Ct);
        h.Now = h.Now.AddHours(1);
        await e.ApplyPolicyJobsStuckAsync(Stuck(), rearm.Delegate, Ct);

        Assert.Empty(rearm.Calls);
        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);
        Assert.Contains(h.Log.Entries, x => x.Level == Microsoft.Extensions.Logging.LogLevel.Information
            && x.Message.Contains("running on schedule again", StringComparison.Ordinal));

        /* Fresh first sight afterwards: deferred again, not escalated — the state was dropped. */
        h.Now = h.Now.AddHours(1);
        await e.ApplyPolicyJobsStuckAsync(CrashBackoff(1001), rearm.Delegate, Ct);
        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(rearm.Calls);
    }

    [Fact]
    public async Task CompressionJobs_PreFixRow_AndSchedulerRetriesRow_InOnePass_OnlyTheOldOneIsRearmedAndPaged()
    {
        /* The two kinds side by side, so the flag and not the position decides: the pre-2.26.4 row keeps every
           #1581 semantic (re-armed once, paged Critical); the crash-backoff row is deferred. */
        var h = new Harness();
        var e = h.Build();
        var rearm = new RearmRecorder();

        var both = new List<StuckPolicyJob>(CrashBackoffJobs(1001));
        both.AddRange(StuckJobs(1002));
        await e.ApplyPolicyJobsStuckAsync(Reading(both), rearm.Delegate, Ct);

        Assert.Equal(1002L, Assert.Single(rearm.Calls));
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("compressjob:1002", fired.ServerKey);
        Assert.Contains("auto-re-armed", fired.ShortMessage, StringComparison.Ordinal);
    }

    [Fact]
    public void CompressionJobs_TheOldRowShape_DefaultsToTheRearmPath()
    {
        /* The three-argument record every pre-#3591 caller and pin builds is the old semantics, by default. */
        Assert.False(new StuckPolicyJob(1L, "wait_stats", "next_start is -infinity. The scheduler will never run it again").SchedulerRetries);
    }

    /* ---------------- #3816: the self-heal covers every policy family ---------------- */

    /// <summary>One dead job of a given family, as the reader would hand it over.</summary>
    private static StorePolicyJobHealth DeadJob(
        long jobId, TimescaleSupport.StorePolicyJobFamily family, string relation, bool schedulerRetries = false) =>
        Reading(new[]
        {
            new StuckPolicyJob(
                jobId, relation,
                schedulerRetries
                    ? TimescaleSupport.NextStartNegativeInfinityCrashBackoffReason
                    : TimescaleSupport.NextStartNegativeInfinityPermanentReason,
                SchedulerRetries: schedulerRetries,
                Family: family,
                Arm: StuckPolicyJobArm.NextStartNegativeInfinity),
        });

    /// <summary>
    /// THE per-family banding pin (#3816): one dead job of each family, one pass each, and every
    /// operator-visible field that must differ — the persisted metric name, the alert key, the severity and
    /// the sentence that says what stalled.
    ///
    /// <para>The metric names are asserted as LITERALS on purpose. They are persisted identities — the string
    /// in every history row, the string a mute rule matches, the key a route resolves — so a pin that read
    /// them from the same constant the fire site reads would pass through a rename that orphaned every
    /// deployed store's rules and history.</para>
    /// </summary>
    [Fact]
    public async Task PolicyJobs_EachFamily_FiresItsOwnMetricSeverityAndSentence()
    {
        foreach (var (family, relation, metric, key, severity, sentence) in new[]
        {
            (TimescaleSupport.StorePolicyJobFamily.Compression, "wait_stats",
                "Compression Job Stuck", "compressjob:9001", AlertSeverityLevel.Critical,
                "halts the store's archival tier"),
            (TimescaleSupport.StorePolicyJobFamily.Refresh, "wait_stats_hourly",
                "Refresh Job Stuck", "refreshjob:9001", AlertSeverityLevel.Critical,
                "A rollup has stopped materializing"),
            (TimescaleSupport.StorePolicyJobFamily.Retention, "wait_stats",
                "Retention Job Stuck", "retentionjob:9001", AlertSeverityLevel.Warning,
                "The archival tier is stalled"),
        })
        {
            var h = new Harness();
            var e = h.Build();
            var rearm = new RearmRecorder();

            await e.ApplyPolicyJobsStuckAsync(DeadJob(9001, family, relation), rearm.Delegate, Ct);

            var fired = Assert.Single(h.Deliverer.Outcomes);
            Assert.Equal(metric, fired.MetricName);
            Assert.Equal(key, fired.ServerKey);
            Assert.Equal(severity, fired.Severity);
            Assert.Contains(sentence, fired.DetailText, StringComparison.Ordinal);
            Assert.Contains(relation, fired.ShortMessage, StringComparison.Ordinal);

            /* Every family is re-armed once on first sight, below 2.26.4 — the arm is proc-agnostic. */
            Assert.Equal(9001L, Assert.Single(rearm.Calls));
        }
    }

    /// <summary>
    /// A dead refresh job's page has to name the loop #3816 exists to close: the retention hold an operator
    /// meets first is this job's symptom, and the backfill they will be told to run clears the symptom and
    /// leaves the cause. Asserted as words because that sentence IS the deliverable.
    /// </summary>
    [Fact]
    public async Task PolicyJobs_DeadRefresh_NamesTheCoverageGateAndTheBackfillTrap()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyPolicyJobsStuckAsync(
            DeadJob(9002, TimescaleSupport.StorePolicyJobFamily.Refresh, "query_store_stats_hourly"),
            new RearmRecorder().Delegate, Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Contains("stale", fired.DetailText, StringComparison.Ordinal);
        Assert.Contains("coverage gate", fired.DetailText, StringComparison.Ordinal);
        Assert.Contains("--backfill-rollups", fired.DetailText, StringComparison.Ordinal);
        Assert.Contains("query_store_stats_hourly", fired.DetailText, StringComparison.Ordinal);
    }

    /// <summary>
    /// A dead retention job's page must say it is NOT the #2813 hold, because the two look alike to an
    /// operator and their remedies are opposites: a hold clears with a backfill and must never be armed by
    /// hand, an abandoned armed policy needs the scheduler looked at and no backfill affects it.
    /// </summary>
    [Fact]
    public async Task PolicyJobs_DeadRetention_SaysItIsNotARetentionHold()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyPolicyJobsStuckAsync(
            DeadJob(9003, TimescaleSupport.StorePolicyJobFamily.Retention, "wait_stats"),
            new RearmRecorder().Delegate, Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Retention Job Stuck", fired.MetricName);
        Assert.Contains("NOT the Retention Held condition", fired.DetailText, StringComparison.Ordinal);
        Assert.Contains("scheduled = false", fired.DetailText, StringComparison.Ordinal);
    }

    /// <summary>
    /// THE RISKIEST LINE IN #3816, at the evaluator (the reader has its own pin): a job reported stuck while
    /// NOT scheduled is a HELD policy, and the one thing that must never happen to it is a re-arm —
    /// <c>alter_job(next_start => now())</c> on a held retention policy drops the only copy of the history
    /// the #1680/#1877 coverage gate is holding it for.
    ///
    /// <para>The row here is hand-built, deliberately: <c>ClassifyStuckPolicyJobs</c> cannot produce it
    /// today, and that is exactly why this gate is pinned separately — it exists for the regression upstream
    /// that WOULD produce it, and a gate only reachable through a defect is a gate no integration test
    /// covers.</para>
    /// </summary>
    [Fact]
    public async Task PolicyJobs_AHeldPolicyReportedAsStuck_IsNeverRearmed_NeverPaged_AndSaysSo()
    {
        var h = new Harness();
        var e = h.Build();
        var rearm = new RearmRecorder();

        await e.ApplyPolicyJobsStuckAsync(
            Reading(new[]
            {
                new StuckPolicyJob(
                    9100, "wait_stats", TimescaleSupport.NextStartNegativeInfinityPermanentReason,
                    Family: TimescaleSupport.StorePolicyJobFamily.Retention,
                    Scheduled: false,
                    Arm: StuckPolicyJobArm.NextStartNegativeInfinity),
            }),
            rearm.Delegate, Ct);

        Assert.Empty(rearm.Calls);
        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);

        var warned = Assert.Single(
            h.Log.Entries,
            x => x.Level == Microsoft.Extensions.Logging.LogLevel.Warning);
        Assert.Contains("HELD", warned.Message, StringComparison.Ordinal);
        Assert.Contains("retention job 9100", warned.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// #4299: a raw job (<see cref="TimescaleSupport.RawRelations"/>) reported as "stuck" is NEVER re-armed
    /// — the same second gate proven for a non-raw held policy above, exercised for one of the three raw
    /// relations specifically, because the gate already structurally skips every <c>!Scheduled</c> row
    /// regardless of WHY it is unscheduled. GREEN on both the pre-fix and post-fix commit: the fix changes
    /// the WARNING text (see the next pin), not this gate.
    /// </summary>
    [Fact]
    public async Task PolicyJobs_ARawJobReportedAsStuck_IsNeverRearmed_M4()
    {
        var h = new Harness();
        var e = h.Build();
        var rearm = new RearmRecorder();

        await e.ApplyPolicyJobsStuckAsync(
            Reading(new[]
            {
                new StuckPolicyJob(
                    9200, "query_stats", TimescaleSupport.NextStartNegativeInfinityPermanentReason,
                    Family: TimescaleSupport.StorePolicyJobFamily.Retention,
                    Scheduled: false,
                    Arm: StuckPolicyJobArm.NextStartNegativeInfinity),
            }),
            rearm.Delegate, Ct);

        Assert.Empty(rearm.Calls);
        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);
    }

    /// <summary>
    /// #4299: the not-scheduled line for one of the three raw relations must say it is unscheduled by
    /// design (#4299), not the #1680/#1877 coverage-gate text a non-raw held policy gets — the OLD text logged
    /// a false "detector defect" WARNING for every raw job, every hourly pass, forever. #4391 demotes this
    /// expected-every-pass line to Debug (it is not a WARNING-worthy condition once it is known to be
    /// by design), so this pin now also asserts no WARNING is logged for it.
    /// </summary>
    [Fact]
    public async Task PolicyJobs_ARawJobReportedAsStuck_LogsUnscheduledByDesignAtDebug_NotACoverageHold()
    {
        var h = new Harness();
        var e = h.Build();
        var rearm = new RearmRecorder();

        await e.ApplyPolicyJobsStuckAsync(
            Reading(new[]
            {
                new StuckPolicyJob(
                    9201, "procedure_stats", TimescaleSupport.NextStartNegativeInfinityPermanentReason,
                    Family: TimescaleSupport.StorePolicyJobFamily.Retention,
                    Scheduled: false,
                    Arm: StuckPolicyJobArm.NextStartNegativeInfinity),
            }),
            rearm.Delegate, Ct);

        var warned = Assert.Single(
            h.Log.Entries,
            x => x.Level == Microsoft.Extensions.Logging.LogLevel.Debug);
        Assert.Contains("unscheduled by design", warned.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("detector defect", warned.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("drop history", warned.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(
            h.Log.Entries,
            x => x.Level == Microsoft.Extensions.Logging.LogLevel.Warning);
    }

    /// <summary>
    /// #3591's version arm is INHERITED UNCHANGED by the families #3816 added (the brief's requirement, and
    /// the REVIEW-TRAPS line behind #3629): on a store whose scheduler recovers a <c>-infinity</c> row by
    /// itself, first sight of a dead refresh or retention job is NOT re-armed and NOT paged — because
    /// <c>alter_job</c> RESETS the crash backoff rather than shortening it — and the second consecutive
    /// sighting escalates under that family's own metric name.
    /// </summary>
    [Fact]
    public async Task PolicyJobs_SchedulerRetries_AppliesPerFamily_NoRearmEver_EscalatesUnderItsOwnMetric()
    {
        foreach (var (family, metric, key) in new[]
        {
            (TimescaleSupport.StorePolicyJobFamily.Refresh, "Refresh Job Stuck", "refreshjob:9200"),
            (TimescaleSupport.StorePolicyJobFamily.Retention, "Retention Job Stuck", "retentionjob:9200"),
        })
        {
            var h = new Harness();
            var e = h.Build();
            var rearm = new RearmRecorder();

            /* First sight: deferred to the scheduler, logged, nothing fired. */
            await e.ApplyPolicyJobsStuckAsync(
                DeadJob(9200, family, "wait_stats_hourly", schedulerRetries: true), rearm.Delegate, Ct);
            Assert.Empty(rearm.Calls);
            Assert.Empty(h.Deliverer.Outcomes);

            /* Still there a check later: one page under its OWN name, still no re-arm. */
            h.Now = h.Now.AddHours(1);
            await e.ApplyPolicyJobsStuckAsync(
                DeadJob(9200, family, "wait_stats_hourly", schedulerRetries: true), rearm.Delegate, Ct);

            Assert.Empty(rearm.Calls);
            var fired = Assert.Single(h.Deliverer.Outcomes);
            Assert.Equal(metric, fired.MetricName);
            Assert.Equal(key, fired.ServerKey);
            Assert.Contains("still in crash backoff", fired.ShortMessage, StringComparison.Ordinal);
            Assert.Contains("retry_period", fired.DetailText, StringComparison.Ordinal);
        }
    }

    /// <summary>
    /// The recovery edge is addressed to the family that FIRED, not to whatever the current pass looks like:
    /// a resolution written under the wrong metric name resolves nothing and leaves the real alert row open.
    /// The job is by definition absent from the recovering pass, which is why the episode remembers its
    /// family rather than re-deriving it.
    /// </summary>
    [Fact]
    public async Task PolicyJobs_Recovery_IsWrittenUnderTheFamilyThatFired()
    {
        var h = new Harness();
        var e = h.Build();
        var rearm = new RearmRecorder();

        await e.ApplyPolicyJobsStuckAsync(
            DeadJob(9300, TimescaleSupport.StorePolicyJobFamily.Refresh, "wait_stats_hourly"), rearm.Delegate, Ct);
        Assert.Empty(h.History.Records);

        await e.ApplyPolicyJobsStuckAsync(Stuck(), rearm.Delegate, Ct);

        var resolved = Assert.Single(h.History.Records);
        Assert.Equal("Refresh Job Recovered", resolved.MetricName);
        Assert.Equal("refreshjob:9300", resolved.ServerId);
    }

    /// <summary>
    /// #3756's discipline, this tick's third tenant (#3816): EVERY pass writes one Information summary, so a
    /// tick that found nothing can still be shown to have run. Before it, "no alert" meant either "nothing is
    /// wrong" or "the connection open threw, was swallowed at Debug, and nothing has been checked for days".
    ///
    /// <para>HELD is in the line and is never acted on, which is what makes the coverage gate legible on a
    /// healthy store.</para>
    /// </summary>
    [Fact]
    public async Task PolicyJobs_EveryPass_WritesOneSummaryLine_CountingWhatItRead()
    {
        var h = new Harness();
        var e = h.Build();

        /* A clean store: two compression policies, one refresh, two retention — one of them HELD by the
           coverage gate, which is the normal state of a fresh tier and not a fault. */
        var clean = new StorePolicyJobHealth(
            Array.Empty<StuckPolicyJob>(),
            new[]
            {
                new PolicyJobRunReading(1, TimescaleSupport.StorePolicyJobFamily.Compression, "wait_stats", false, "Success", 0),
                new PolicyJobRunReading(2, TimescaleSupport.StorePolicyJobFamily.Compression, "wait_stats_hourly", false, "Success", 0),
                new PolicyJobRunReading(3, TimescaleSupport.StorePolicyJobFamily.Refresh, "wait_stats_hourly", false, "Success", 0),
                new PolicyJobRunReading(4, TimescaleSupport.StorePolicyJobFamily.Retention, "wait_stats", false, "Success", 0),
                new PolicyJobRunReading(5, TimescaleSupport.StorePolicyJobFamily.Retention, "query_store_stats", true, "Success", 0),
            });

        await e.ApplyPolicyJobsStuckAsync(clean, new RearmRecorder().Delegate, Ct);

        Assert.Empty(h.Deliverer.Outcomes);
        var summary = Assert.Single(
            h.Log.Entries,
            x => x.Level == Microsoft.Extensions.Logging.LogLevel.Information
                && x.Message.StartsWith("Store job health:", StringComparison.Ordinal));
        Assert.Equal(
            "Store job health: 5 jobs read (compression 2, refresh 1, retention 2), 0 dead, 0 stuck, 0 stale, 1 held, 0 re-armed, 0 alerted (#3816)",
            summary.Message);
    }

    /// <summary>The summary still runs with alerts switched off, and says so — a pass that deliberately
    /// judged nothing must not read like a pass that found nothing wrong.</summary>
    [Fact]
    public async Task PolicyJobs_AlertsDisabled_StillSummarises_AndNamesTheReason()
    {
        var h = new Harness();
        h.Settings.AlertsEnabled = false;
        var e = h.Build();
        var rearm = new RearmRecorder();

        await e.ApplyPolicyJobsStuckAsync(
            DeadJob(9400, TimescaleSupport.StorePolicyJobFamily.Refresh, "wait_stats_hourly"), rearm.Delegate, Ct);

        Assert.Empty(rearm.Calls);
        Assert.Empty(h.Deliverer.Outcomes);
        var summary = Assert.Single(
            h.Log.Entries,
            x => x.Message.StartsWith("Store job health:", StringComparison.Ordinal));
        Assert.Contains("1 dead", summary.Message, StringComparison.Ordinal);
        Assert.Contains("alerts are DISABLED", summary.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// The <c>total_failures</c> arm (#3816): a job that FAILS without ever going <c>-infinity</c> is
    /// invisible to both stuck arms, to #2136's cadence read (successful runs only) and to #2813's hold
    /// check. This is the whole arm's decision table in one pass sequence.
    /// </summary>
    [Fact]
    public async Task PolicyJobFailures_FireOnlyOnAGrownCounterWithAFailingLastRun_AndNeverOnTheFirstPass()
    {
        var h = new Harness();
        var e = h.Build();
        var rearm = new RearmRecorder();

        StorePolicyJobHealth Pass(long failures, string? status, bool held = false) => new(
            Array.Empty<StuckPolicyJob>(),
            new[]
            {
                new PolicyJobRunReading(
                    7001, TimescaleSupport.StorePolicyJobFamily.Refresh, "wait_stats_hourly", held, status, failures),
            });

        /* Pass 1 — the BASELINE. total_failures is cumulative since the policy was created, so a first pass
           that treated an absent baseline as 0 would page about the store's whole history. */
        await e.ApplyPolicyJobsStuckAsync(Pass(12, "Failed"), rearm.Delegate, Ct);
        Assert.Empty(h.Deliverer.Outcomes);

        /* Pass 2 — grew AND still failing: one Information alert naming both numbers. */
        h.Now = h.Now.AddHours(1);
        await e.ApplyPolicyJobsStuckAsync(Pass(14, "Failed"), rearm.Delegate, Ct);
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Store Job Failing", fired.MetricName);
        Assert.Equal("jobfailing:7001", fired.ServerKey);
        Assert.Null(fired.Severity);  /* no override: the DECLARED INFO arm in AlertSeverity.ForMetric decides */
        Assert.Contains("2 new failures, 14 total", fired.CurrentValue, StringComparison.Ordinal);
        Assert.Contains("refresh job 7001 on wait_stats_hourly", fired.ShortMessage, StringComparison.Ordinal);

        /* Pass 3 — the counter did NOT grow, and last_run_status is still 'Failed' (it says Failed until the
           next run: a state, not an event). One failure must not re-fire hourly forever. */
        h.Now = h.Now.AddHours(1);
        await e.ApplyPolicyJobsStuckAsync(Pass(14, "Failed"), rearm.Delegate, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        /* Pass 4 — grew, but the retry SUCCEEDED. A job that fails and recovers is the scheduler working. */
        h.Now = h.Now.AddHours(1);
        await e.ApplyPolicyJobsStuckAsync(Pass(15, "Success"), rearm.Delegate, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        /* Pass 5 — grew and failing, but the policy is HELD: its counters are frozen because it is not being
           run, and anything to say about a hold belongs to #2813, not to this arm. */
        h.Now = h.Now.AddHours(1);
        await e.ApplyPolicyJobsStuckAsync(Pass(17, "Failed", held: true), rearm.Delegate, Ct);
        Assert.Single(h.Deliverer.Outcomes);
    }

    /* ---------------- #991 Availability Groups: sync-behind decision (pure) ---------------- */

    private static AgSyncJudgement Judge(
        AgDatabaseReading reading, int lagSeconds, long redoKb) =>
        AgAlertPolicy.JudgeSync(reading, lagSeconds, redoKb, out _);

    [Fact]
    public void JudgeAgSync_LagAtOrOverThreshold_IsBehind()
    {
        Assert.Equal(
            AgSyncJudgement.Behind,
            AgAlertPolicy.JudgeSync(DatabaseRow(lagSeconds: 300), 300, 0, out var reason));
        Assert.Contains("300 seconds behind", reason, StringComparison.Ordinal);
        Assert.Equal(AgSyncJudgement.Behind, Judge(DatabaseRow(lagSeconds: 301), 300, 0));
        Assert.Equal(AgSyncJudgement.CaughtUp, Judge(DatabaseRow(lagSeconds: 299), 300, 0));
    }

    [Fact]
    public void JudgeAgSync_ZeroThreshold_DisablesThatTrigger()
    {
        /* Both off: a wildly lagging, hugely queued secondary is NOT MEASURABLE — not "caught up". The
           distinction matters because only a measured CaughtUp resolves a standing alert. */
        Assert.Equal(
            AgSyncJudgement.NotMeasurable,
            Judge(DatabaseRow(lagSeconds: 99999, redoKb: 99999999), 0, 0));

        /* Redo alone: the seconds trigger stays off, the KB trigger fires. */
        Assert.Equal(
            AgSyncJudgement.Behind,
            AgAlertPolicy.JudgeSync(DatabaseRow(lagSeconds: 99999, redoKb: 5000), 0, 4096, out var reason));
        Assert.Contains("redo queue", reason, StringComparison.Ordinal);
    }

    [Fact]
    public void JudgeAgSync_SuspendedDatabase_MayFire_ButMayNeverResolve()
    {
        /* Measured against a live AG: secondary_lag_seconds ACCRUES while suspended, it does not read 0 the
           way MS Learn documents. A suspended secondary drifting past the threshold is the single most common
           way a secondary falls behind, so it MUST fire — an earlier rule that abstained on suspended rows
           silenced exactly that case. */
        Assert.Equal(
            AgSyncJudgement.Behind,
            Judge(DatabaseRow(lagSeconds: 9999, suspended: true), 300, 0));

        /* The other half of the asymmetry, and the reason this is not simply "judge suspended rows normally":
           a suspended reading UNDER the threshold is not evidence of recovery. This row is NOT hypothetical:
           sampled every 15s across a 60-second suspend on an IDLE group, secondary_lag_seconds read 0 at every
           sample while synchronization_state_desc was already NOT SYNCHRONIZING — on a quiet group it may
           never latch at all. Calling that CaughtUp would clear a standing alarm on a replica receiving
           nothing. (It also covers the documented flat-zero behavior, if any build really does that.) */
        Assert.Equal(
            AgSyncJudgement.NotMeasurable,
            Judge(DatabaseRow(lagSeconds: 0, suspended: true), 300, 0));

        /* The redo queue fires while suspended too — a frozen queue over the threshold is a real backlog. */
        Assert.Equal(
            AgSyncJudgement.Behind,
            Judge(DatabaseRow(lagSeconds: 0, redoKb: 8192, suspended: true), 300, 4096));

        /* ...but a frozen queue UNDER the threshold is stale data, not a recovery: redo_queue_size freezes at
           its last value while suspended (measured), so it cannot clear anything either. */
        Assert.Equal(
            AgSyncJudgement.NotMeasurable,
            Judge(DatabaseRow(lagSeconds: 0, redoKb: 8, suspended: true), 300, 4096));

        /* Once movement resumes, the same small readings are a real measurement and DO resolve. */
        Assert.Equal(
            AgSyncJudgement.CaughtUp,
            Judge(DatabaseRow(lagSeconds: 0, redoKb: 8, suspended: false), 300, 4096));
    }

    [Fact]
    public void JudgeAgSync_NullReadings_AreNotMeasurable_NotCaughtUp()
    {
        /* The PRIMARY's own row, and every row under WSFC quorum loss, reads NULL. Reporting that as CaughtUp
           would resolve every standing lag alert on the fleet the moment the cluster lost quorum. */
        Assert.Equal(
            AgSyncJudgement.NotMeasurable,
            Judge(DatabaseRow(lagSeconds: null, redoKb: null, suspended: null), 300, 4096));

        /* One usable arm is enough to judge, even when the other reads NULL. */
        Assert.Equal(
            AgSyncJudgement.CaughtUp,
            Judge(DatabaseRow(lagSeconds: 5, redoKb: null), 300, 4096));
    }

    /* ---------------- #991: failover edge ---------------- */

    [Fact]
    public async Task AgFailover_FirstSighting_IsSilentBaseline_ThenARoleChangeFires()
    {
        var h = new Harness();
        var e = h.Build();

        /* First sighting of this replica: baseline only. A service starting up must not page "failover"
           merely because it has never seen the role before. */
        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(role: "SECONDARY") }, Ct);
        Assert.Empty(h.Deliverer.Outcomes);

        /* Same role again: steady state, still silent. */
        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(role: "SECONDARY") }, Ct);
        Assert.Empty(h.Deliverer.Outcomes);

        /* SECONDARY -> PRIMARY: a genuine change from a known state. */
        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(role: "PRIMARY") }, Ct);
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("AG Failover", fired.MetricName);
        Assert.Equal(AlertSeverityLevel.Warning, fired.Severity);
        Assert.Equal("PRIMARY", fired.CurrentValue);
        Assert.Equal("SECONDARY", fired.ThresholdValue);
        Assert.Contains("from SECONDARY to PRIMARY", fired.DetailText, StringComparison.Ordinal);

        /* And back: the reverse edge is just as much a failover. */
        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(role: "SECONDARY") }, Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task AgFailover_NullRole_IsSkipped_NotTreatedAsAChange()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(role: "PRIMARY") }, Ct);

        /* WSFC quorum loss nulls the AG catalog views wholesale. Treating NULL as a transition would spray a
           failover alert for every replica in the fleet at the exact moment the cluster is already in trouble. */
        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(role: null) }, Ct);
        Assert.Empty(h.Deliverer.Outcomes);

        /* The remembered role survives the null, so recovering to the SAME role is still not a failover. */
        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(role: "PRIMARY") }, Ct);
        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task AgFailover_TracksEachReplicaSeparately()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[]
        {
            ReplicaRow(role: "PRIMARY", replica: "NODE1"),
            ReplicaRow(role: "SECONDARY", replica: "NODE2"),
        }, Ct);
        Assert.Empty(h.Deliverer.Outcomes);

        /* A failover swaps both — two independent edges, two alerts. */
        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[]
        {
            ReplicaRow(role: "SECONDARY", replica: "NODE1"),
            ReplicaRow(role: "PRIMARY", replica: "NODE2"),
        }, Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.All(h.Deliverer.Outcomes, o => Assert.Equal("AG Failover", o.MetricName));
    }

    /* ---------------- #991: replica disconnected / reconnected ---------------- */

    [Fact]
    public async Task AgReplicaDisconnected_FiresOnTheEdge_ThenReconnectResolvesIt()
    {
        var h = new Harness();
        var e = h.Build();

        /* Baseline CONNECTED. */
        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(connected: "CONNECTED") }, Ct);
        Assert.Empty(h.Deliverer.Outcomes);

        /* CONNECTED -> DISCONNECTED. */
        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(connected: "DISCONNECTED") }, Ct);
        var lost = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("AG Replica Disconnected", lost.MetricName);
        Assert.Equal(AlertSeverityLevel.Critical, lost.Severity);
        Assert.Equal("AG1:NODE2", lost.Context?.AgReplicaIdentity);

        /* Still disconnected: edge-triggered, so no re-fire. */
        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(connected: "DISCONNECTED") }, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        /* Back to CONNECTED: the informational reconnect, severity null so the shared severity map renders
           it green/RESOLVED like "Server Restored". Same per-replica identity as the firing: the pair is
           one incident. */
        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(connected: "CONNECTED") }, Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Equal("AG Replica Reconnected", h.Deliverer.Outcomes[1].MetricName);
        Assert.Null(h.Deliverer.Outcomes[1].Severity);
        Assert.Equal("AG1:NODE2", h.Deliverer.Outcomes[1].Context?.AgReplicaIdentity);
    }

    [Fact]
    public async Task AgReplicaDisconnected_AlreadyDisconnectedAtFirstSighting_IsASilentBaseline()
    {
        var h = new Harness();
        var e = h.Build();

        /* The ConnectionAlertPolicy discipline: a replica that was already down when monitoring started is a
           baseline, not an edge — only a transition from a KNOWN state pages. */
        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(connected: "DISCONNECTED") }, Ct);
        Assert.Empty(h.Deliverer.Outcomes);

        /* ...and the recovery from that baseline still reports, so the operator learns the AG is whole. */
        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(connected: "CONNECTED") }, Ct);
        var reconnected = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("AG Replica Reconnected", reconnected.MetricName);
    }

    /// <summary>The message the disconnect alert really writes to the history, read off a fire.</summary>
    private static async Task<string> DisconnectDetailAsync(string replica = Replica)
    {
        var h = new Harness();
        var e = h.Build();
        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(connected: "CONNECTED", replica: replica) }, Ct);
        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(connected: "DISCONNECTED", replica: replica) }, Ct);
        return Assert.Single(h.Deliverer.Outcomes).DetailText!;
    }

    [Fact]
    public async Task AgReplicaConnectedAtFirstSighting_WithAnOpenDisconnectInHistory_Reconnects_AfterOneRead()
    {
        var h = new Harness();
        var open = new AlertHistoryFire(h.Now.AddHours(-2), 0, null, await DisconnectDetailAsync());
        h.History.StandingFor = (_, _) => new AlertHistoryStanding(new[] { open }, Array.Empty<AlertHistoryClear>());
        var e = h.Build();
        var rows = new[] { ReplicaRow(connected: "CONNECTED"), ReplicaRow(connected: "CONNECTED", replica: "NODE3") };

        await e.ApplyAgReplicaHealthAsync(ServerId, Name, rows, Ct);
        await e.ApplyAgReplicaHealthAsync(ServerId, Name, rows, Ct);

        var reconnected = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("AG Replica Reconnected", reconnected.MetricName);
        Assert.Equal("AG1:NODE2", reconnected.Context?.AgReplicaIdentity);
        Assert.Contains("when it reconnected is not known", reconnected.DetailText, StringComparison.Ordinal);
        Assert.Equal("*", Assert.Single(h.History.OpenFireQuestions, q => q.Metric == "AG Replica Disconnected").ServerKey);
    }

    [Fact]
    public async Task AgReplicaConnectedAtFirstSighting_DisconnectWrittenByAnotherServer_ReconnectsOnce()
    {
        const int otherServer = 200001;
        var h = new Harness();
        var open = new AlertHistoryFire(h.Now.AddHours(-2), 0, null, await DisconnectDetailAsync());
        h.History.StandingFor = (server, _) => server == ServerId.ToString(CultureInfo.InvariantCulture)
            ? new AlertHistoryStanding(new[] { open }, Array.Empty<AlertHistoryClear>())
            : AlertHistoryStanding.Empty;
        var e = h.Build();

        /* The disconnect is in ServerId's history. A secondary that wrote none of it reports first after the start. */
        await e.ApplyAgReplicaHealthAsync(
            otherServer, "SEC", new[] { ReplicaRow(connected: "CONNECTED", role: "SECONDARY", replica: "NODE2", isLocal: true) }, Ct);
        Assert.Equal("AG Replica Reconnected", Assert.Single(h.Deliverer.Outcomes).MetricName);

        /* Then ServerId reports from the primary and takes the group over: the replica is already answered. */
        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[]
        {
            ReplicaRow(connected: "CONNECTED", role: "PRIMARY", replica: "NODE1", isLocal: true),
            ReplicaRow(connected: "CONNECTED", role: "SECONDARY", replica: "NODE2"),
        }, Ct);

        Assert.Single(h.Deliverer.Outcomes);
        Assert.Single(h.History.OpenFireQuestions, q => q.Metric == "AG Replica Disconnected");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AgReplicaConnectedAtFirstSighting_WithNoOpenDisconnect_StaysSilent(bool answered)
    {
        var h = new Harness();
        var fire = new AlertHistoryFire(h.Now.AddHours(-2), 0, null, await DisconnectDetailAsync());
        var clear = new AlertHistoryClear(h.Now.AddHours(-1), null, "Availability Group 'AG1': replica NODE2 is connected to the primary again.");
        h.History.StandingFor = (_, _) => answered
            ? new AlertHistoryStanding(new[] { fire }, new[] { clear })
            : AlertHistoryStanding.Empty;

        await h.Build().ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(connected: "CONNECTED") }, Ct);

        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task AgReplicaConnectedAtFirstSighting_WithAFailedHistoryRead_StaysSilent_AndOtherAlertsStillFire()
    {
        var h = new Harness();
        h.History.StandingFor = (_, _) => AlertHistoryStanding.Empty;
        h.History.OpenFireThrows = true;
        var e = h.Build();

        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(connected: "CONNECTED") }, Ct);
        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Contains(h.Log.Entries, entry => entry.Message.Contains("AG Replica Disconnected", StringComparison.Ordinal));

        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(connected: "DISCONNECTED") }, Ct);
        Assert.Equal("AG Replica Disconnected", Assert.Single(h.Deliverer.Outcomes).MetricName);
    }

    [Fact]
    public async Task AgReplicaDisconnected_UnrecognizedState_IsTreatedAsConnected_NotAsAPage()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(connected: "CONNECTED") }, Ct);

        /* Only an exact DISCONNECTED pages. A value we do not recognize must not wake somebody up at 3am for
           a state the product never learned to interpret. */
        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(connected: "SOMETHING_NEW") }, Ct);
        Assert.Empty(h.Deliverer.Outcomes);
    }

    /* ---------------- #991: sync fell behind ---------------- */

    [Fact]
    public async Task AgSyncFellBehind_FiresOnce_ReFiresOnlyOnTheConnectionRefire_ThenRecovers()
    {
        var h = new Harness { ConnectionRefireMinutes = 5 };
        var e = h.Build();

        await e.ApplyAgDatabaseHealthAsync(ServerId, Name, new[] { DatabaseRow(lagSeconds: 600) }, Ct);
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("AG Sync Fell Behind", fired.MetricName);
        Assert.Equal(AlertSeverityLevel.Warning, fired.Severity);

        /* Inside the 5-minute cooldown: a standing condition, so it stays quiet. */
        h.Now = h.Now.AddMinutes(2);
        await e.ApplyAgDatabaseHealthAsync(ServerId, Name, new[] { DatabaseRow(lagSeconds: 600) }, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        /* Past the cooldown: still behind, so re-fire. */
        h.Now = h.Now.AddMinutes(4);
        await e.ApplyAgDatabaseHealthAsync(ServerId, Name, new[] { DatabaseRow(lagSeconds: 600) }, Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);

        /* Caught up: one resolution row, no new delivery. */
        await e.ApplyAgDatabaseHealthAsync(ServerId, Name, new[] { DatabaseRow(lagSeconds: 1) }, Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        var resolution = Assert.Single(h.History.Records);
        Assert.Equal("AG Sync Recovered", resolution.MetricName);
        Assert.Contains(Db, resolution.DetailText, StringComparison.Ordinal);

        /* Recovered state is dropped, so falling behind again fires cleanly rather than being swallowed by
           the previous episode's cooldown stamp. */
        await e.ApplyAgDatabaseHealthAsync(ServerId, Name, new[] { DatabaseRow(lagSeconds: 600) }, Ct);
        Assert.Equal(3, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task AgSyncFellBehind_TracksEachDatabaseIndependently()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyAgDatabaseHealthAsync(ServerId, Name, new[]
        {
            DatabaseRow(lagSeconds: 600, database: "Sales"),
            DatabaseRow(lagSeconds: 0, database: "Orders"),
        }, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        /* Orders now falls behind INSIDE Sales's cooldown window. Per-database keying is the whole point: a
           second database going bad must not hide behind the first one's cooldown. */
        h.Now = h.Now.AddMinutes(1);
        await e.ApplyAgDatabaseHealthAsync(ServerId, Name, new[]
        {
            DatabaseRow(lagSeconds: 600, database: "Sales"),
            DatabaseRow(lagSeconds: 600, database: "Orders"),
        }, Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Contains("Orders", h.Deliverer.Outcomes[1].DetailText, StringComparison.Ordinal);

        /* Sales recovers while Orders stays behind: exactly one resolution, and Orders keeps its state. */
        await e.ApplyAgDatabaseHealthAsync(ServerId, Name, new[]
        {
            DatabaseRow(lagSeconds: 0, database: "Sales"),
            DatabaseRow(lagSeconds: 600, database: "Orders"),
        }, Ct);
        var resolution = Assert.Single(h.History.Records);
        Assert.Equal("AG Sync Recovered", resolution.MetricName);
        Assert.Contains("Sales", resolution.DetailText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AgSyncFellBehind_LaggingDatabaseThatBecomesSuspended_IsNotAnnouncedAsCaughtUp()
    {
        var h = new Harness { ConnectionRefireMinutes = 5 };
        var e = h.Build();

        /* Baseline healthy, then it falls behind. */
        await e.ApplyAgDatabaseHealthAsync(ServerId, Name, new[] { DatabaseRow(lagSeconds: 0) }, Ct);
        await e.ApplyAgDatabaseHealthAsync(ServerId, Name, new[] { DatabaseRow(lagSeconds: 600) }, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        /* Now data movement is SUSPENDED. secondary_lag_seconds reads 0 in that state, so a recovery sweep
           driven off "stopped breaching" would emit "AG Sync Recovered — has caught up with the primary" in
           the SAME sweep that reports the suspension. It got worse, not better: the only rows written here
           must be the suspend alert, and no resolution. */
        await e.ApplyAgDatabaseHealthAsync(
            ServerId, Name, new[] { DatabaseRow(lagSeconds: 0, suspended: true, suspendReason: "SUSPEND_FROM_USER") }, Ct);

        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Equal("AG Database Suspended", h.Deliverer.Outcomes[1].MetricName);
        Assert.DoesNotContain(h.History.Records, r => r.MetricName == "AG Sync Recovered");

        /* Resuming with real lag still standing keeps the alert live; it re-fires past the cooldown rather
           than starting a fresh episode from a phantom recovery. The resume itself is a history row (the
           evaluator's recovery shape), not a third delivery. */
        h.Now = h.Now.AddMinutes(6);
        await e.ApplyAgDatabaseHealthAsync(ServerId, Name, new[] { DatabaseRow(lagSeconds: 600) }, Ct);
        Assert.Equal(3, h.Deliverer.Outcomes.Count);
        Assert.Equal("AG Sync Fell Behind", h.Deliverer.Outcomes[2].MetricName);
        Assert.Equal("AG Data Movement Resumed", Assert.Single(h.History.Records).MetricName);
    }

    [Fact]
    public async Task AgSyncFellBehind_SuspendedSecondaryDriftingPastTheThreshold_Fires()
    {
        var h = new Harness();
        var e = h.Build();

        /* Healthy baseline, then movement is suspended. The suspend edge fires on its own. */
        await e.ApplyAgDatabaseHealthAsync(ServerId, Name, new[] { DatabaseRow(lagSeconds: 0) }, Ct);
        await e.ApplyAgDatabaseHealthAsync(
            ServerId, Name, new[] { DatabaseRow(lagSeconds: 12, suspended: true, suspendReason: "SUSPEND_FROM_USER") }, Ct);
        Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("AG Database Suspended", h.Deliverer.Outcomes[0].MetricName);

        /* Time passes and the lag accrues past the threshold while still suspended. This is the case the
           product exists to catch, and the rule this test guards used to silence it: lag really does climb
           while suspended (measured on a live AG), so the sync alert has to fire on its own rather than
           trusting the suspend alert to have said everything. */
        await e.ApplyAgDatabaseHealthAsync(
            ServerId, Name, new[] { DatabaseRow(lagSeconds: 600, suspended: true, suspendReason: "SUSPEND_FROM_USER") }, Ct);

        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Equal("AG Sync Fell Behind", h.Deliverer.Outcomes[1].MetricName);
        Assert.Contains("600 seconds behind", h.Deliverer.Outcomes[1].DetailText, StringComparison.Ordinal);

        /* Still suspended, still behind, inside the cooldown: no spam. */
        await e.ApplyAgDatabaseHealthAsync(
            ServerId, Name, new[] { DatabaseRow(lagSeconds: 700, suspended: true) }, Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);

        /* Resumed and genuinely caught up: NOW it resolves, off a measurement taken while movement was
           running. Both the resume and the sync recovery are history rows. */
        await e.ApplyAgDatabaseHealthAsync(ServerId, Name, new[] { DatabaseRow(lagSeconds: 0) }, Ct);
        Assert.Contains(h.History.Records, r => r.MetricName == "AG Sync Recovered");
        Assert.Contains(h.History.Records, r => r.MetricName == "AG Data Movement Resumed");
    }

    [Fact]
    public async Task AgSyncFellBehind_NullReadingsUnderQuorumLoss_DoNotResolveTheStandingAlert()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyAgDatabaseHealthAsync(ServerId, Name, new[] { DatabaseRow(lagSeconds: 600) }, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        /* WSFC quorum loss nulls the columns. That is no signal — the alert must stand, not be declared
           recovered at the worst possible moment. */
        await e.ApplyAgDatabaseHealthAsync(
            ServerId, Name, new[] { DatabaseRow(lagSeconds: null, redoKb: null, suspended: null) }, Ct);
        Assert.Empty(h.History.Records);

        /* A genuine measured recovery still resolves it. */
        await e.ApplyAgDatabaseHealthAsync(ServerId, Name, new[] { DatabaseRow(lagSeconds: 0) }, Ct);
        var resolution = Assert.Single(h.History.Records);
        Assert.Equal("AG Sync Recovered", resolution.MetricName);
    }

    [Fact]
    public async Task AgSyncFellBehind_BothTriggersOff_NeitherFiresNorResolves()
    {
        var h = new Harness { AgLagAlertSeconds = 0, AgRedoQueueAlertKb = 0 };
        var e = h.Build();

        /* Nothing to measure against: a hugely lagging secondary is simply not judged. */
        await e.ApplyAgDatabaseHealthAsync(ServerId, Name, new[] { DatabaseRow(lagSeconds: 99999, redoKb: 99999999) }, Ct);
        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);
    }

    [Fact]
    public async Task AgSyncFellBehind_OneAgIsJudgedByOneServer_SoAFullyMonitoredAgReportsItOnce()
    {
        var h = new Harness();
        var e = h.Build();

        const int nodeA = 100001;
        const int nodeB = 100002;

        /* #1696: both nodes are monitored and BOTH see the same AG database, because every replica is
           visible from every node. Only one may judge it, or a 3-node AG reports one problem three times. */
        await e.ApplyAgDatabaseHealthAsync(nodeA, "NODE-A", new[] { DatabaseRow(lagSeconds: 600) }, Ct);
        await e.ApplyAgDatabaseHealthAsync(nodeB, "NODE-B", new[] { DatabaseRow(lagSeconds: 600) }, Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("AG Sync Fell Behind", fired.MetricName);

        /* The recovery is announced once too, by the same authoritative node. */
        await e.ApplyAgDatabaseHealthAsync(nodeA, "NODE-A", new[] { DatabaseRow(lagSeconds: 0) }, Ct);
        await e.ApplyAgDatabaseHealthAsync(nodeB, "NODE-B", new[] { DatabaseRow(lagSeconds: 0) }, Ct);

        var resolution = Assert.Single(h.History.Records);
        Assert.Equal("AG Sync Recovered", resolution.MetricName);
    }

    /* ---------------- #991: database suspended ---------------- */

    [Fact]
    public async Task AgDatabaseSuspended_FiresOnTheEdgeWithTheReason_ThenResumeResolves()
    {
        var h = new Harness();
        var e = h.Build();

        /* Baseline healthy. */
        await e.ApplyAgDatabaseHealthAsync(ServerId, Name, new[] { DatabaseRow(suspended: false) }, Ct);
        Assert.Empty(h.Deliverer.Outcomes);

        /* false -> true, carrying suspend_reason_desc. */
        await e.ApplyAgDatabaseHealthAsync(
            ServerId, Name, new[] { DatabaseRow(suspended: true, suspendReason: "SUSPEND_FROM_USER") }, Ct);
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("AG Database Suspended", fired.MetricName);
        Assert.Equal(AlertSeverityLevel.Warning, fired.Severity);
        Assert.Equal("SUSPEND_FROM_USER", fired.CurrentValue);
        Assert.Contains("SET HADR RESUME", fired.DetailText, StringComparison.Ordinal);

        /* Still suspended: edge-triggered, no re-fire. */
        await e.ApplyAgDatabaseHealthAsync(
            ServerId, Name, new[] { DatabaseRow(suspended: true, suspendReason: "SUSPEND_FROM_USER") }, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        /* Resumed: one resolution row, no second delivery. */
        await e.ApplyAgDatabaseHealthAsync(ServerId, Name, new[] { DatabaseRow(suspended: false) }, Ct);
        Assert.Single(h.Deliverer.Outcomes);
        var resolution = Assert.Single(h.History.Records);
        Assert.Equal("AG Data Movement Resumed", resolution.MetricName);
    }

    [Fact]
    public async Task AgDatabaseSuspended_AlreadySuspendedAtFirstSighting_IsASilentBaseline_AndNullIsNoSignal()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyAgDatabaseHealthAsync(ServerId, Name, new[] { DatabaseRow(suspended: true) }, Ct);
        Assert.Empty(h.Deliverer.Outcomes);

        /* A NULL is_suspended (quorum loss) is no signal at all: it must neither fire nor clobber the
           remembered state, so the later genuine false->true edge still reads as an edge. */
        await e.ApplyAgDatabaseHealthAsync(ServerId, Name, new[] { DatabaseRow(suspended: null) }, Ct);
        Assert.Empty(h.Deliverer.Outcomes);

        await e.ApplyAgDatabaseHealthAsync(ServerId, Name, new[] { DatabaseRow(suspended: false) }, Ct);
        await e.ApplyAgDatabaseHealthAsync(ServerId, Name, new[] { DatabaseRow(suspended: true) }, Ct);
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("AG Database Suspended", fired.MetricName);
        Assert.Equal("no reason reported", fired.CurrentValue);
    }

    /* ---------------- #1696: fleet de-dup + disconnect re-fire ---------------- */

    [Fact]
    public async Task AgFailover_FullyMonitoredThreeNodeAg_ReportsTheFailoverOnce()
    {
        var h = new Harness();
        var e = h.Build();

        /* Every replica is visible from EVERY node, so all three monitored servers report the same two
           replica rows. Before #1696 that meant one failover paged three times. */
        var beforeFailover = new[]
        {
            ReplicaRow(role: "PRIMARY", replica: "NODE1"),
            ReplicaRow(role: "SECONDARY", replica: "NODE2"),
        };
        var afterFailover = new[]
        {
            ReplicaRow(role: "SECONDARY", replica: "NODE1"),
            ReplicaRow(role: "PRIMARY", replica: "NODE2"),
        };

        foreach (var serverId in new[] { 100001, 100002, 100003 })
        {
            await e.ApplyAgReplicaHealthAsync(serverId, "NODE" + serverId, beforeFailover, Ct);
        }

        Assert.Empty(h.Deliverer.Outcomes);

        foreach (var serverId in new[] { 100001, 100002, 100003 })
        {
            await e.ApplyAgReplicaHealthAsync(serverId, "NODE" + serverId, afterFailover, Ct);
        }

        /* Two replicas changed role, so two alerts — NOT six. */
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.All(h.Deliverer.Outcomes, o => Assert.Equal("AG Failover", o.MetricName));
    }

    /* ---------------- #13872: two groups that share a name ---------------- */

    private const string GroupA = "11111111-1111-1111-1111-111111111111";
    private const string GroupB = "22222222-2222-2222-2222-222222222222";
    private const int ServerA = 300001;
    private const int ServerB = 300002;

    /* Server B is one address that answers from the other node after its failover, as RDS Multi-AZ does. */
    [Fact]
    public async Task AgFailover_TwoGroupsOfOneName_EachHasItsOwnJudge()
    {
        var h = new Harness();
        var e = h.Build();
        var a = new[]
        {
            ReplicaRow(role: "PRIMARY", replica: "A1", isLocal: true, groupId: GroupA),
            ReplicaRow(role: "SECONDARY", replica: "A2", isLocal: false, groupId: GroupA),
        };

        await e.ApplyAgReplicaHealthAsync(ServerA, "A1", a, Ct);
        await e.ApplyAgReplicaHealthAsync(ServerB, "B1", new[]
        {
            ReplicaRow(role: "PRIMARY", replica: "NODE1", isLocal: true, groupId: GroupB),
            ReplicaRow(role: "SECONDARY", replica: "NODE2", isLocal: false, groupId: GroupB),
        }, Ct);
        await e.ApplyAgReplicaHealthAsync(ServerA, "A1", a, Ct);
        Assert.Empty(h.Deliverer.Outcomes);

        await e.ApplyAgReplicaHealthAsync(ServerB, "B1", new[]
        {
            ReplicaRow(role: "SECONDARY", replica: "NODE1", isLocal: false, groupId: GroupB),
            ReplicaRow(role: "PRIMARY", replica: "NODE2", isLocal: true, groupId: GroupB),
        }, Ct);
        await e.ApplyAgReplicaHealthAsync(ServerA, "A1", a, Ct);

        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.All(h.Deliverer.Outcomes, o => Assert.Equal("AG Failover", o.MetricName));
        Assert.All(h.Deliverer.Outcomes, o => Assert.Equal(ServerB.ToString(CultureInfo.InvariantCulture), o.ServerKey));
    }

    [Fact]
    public async Task AgDatabaseHealth_TwoGroupsOfOneName_EachHasItsOwnJudge()
    {
        var h = new Harness();
        var e = h.Build();
        var a = new[] { DatabaseRow(groupId: GroupA), DatabaseRow(database: "Orders", groupId: GroupA) };

        await e.ApplyAgDatabaseHealthAsync(ServerA, "A1", a, Ct);
        await e.ApplyAgDatabaseHealthAsync(
            ServerB, "B1", new[] { DatabaseRow(groupId: GroupB), DatabaseRow(database: "Orders", groupId: GroupB) }, Ct);
        await e.ApplyAgDatabaseHealthAsync(ServerA, "A1", a, Ct);
        Assert.Empty(h.Deliverer.Outcomes);

        await e.ApplyAgDatabaseHealthAsync(ServerB, "B1", new[]
        {
            DatabaseRow(suspended: true, suspendReason: "SUSPEND_FROM_USER", groupId: GroupB),
            DatabaseRow(lagSeconds: 900, database: "Orders", groupId: GroupB),
        }, Ct);
        await e.ApplyAgDatabaseHealthAsync(ServerA, "A1", a, Ct);

        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == DarlingSelfAlertEvaluator.AgDatabaseSuspendedMetric);
        Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == DarlingSelfAlertEvaluator.AgSyncFellBehindMetric);
        Assert.Empty(h.History.Records);

        await e.ApplyAgDatabaseHealthAsync(ServerB, "B1", new[]
        {
            DatabaseRow(suspended: true, suspendReason: "SUSPEND_FROM_USER", groupId: GroupB),
            DatabaseRow(database: "Orders", groupId: GroupB),
        }, Ct);

        var recovered = Assert.Single(h.History.Records);
        Assert.Equal("AG Sync Recovered", recovered.MetricName);
        Assert.True(AgAlertContexts.OwnsSyncClear(recovered.DetailText, Ag, "Orders", Replica));
        Assert.DoesNotContain(GroupB, recovered.DetailText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AgFailover_OneGroupIdSeenFromThreeNodes_ReportsOnce_AndTheBetterViewTakesOver()
    {
        var h = new Harness();
        var e = h.Build();
        AgReplicaReading Row(string replica, string role, string local) =>
            ReplicaRow(role: role, replica: replica, isLocal: replica == local, groupId: GroupA);

        await e.ApplyAgReplicaHealthAsync(200001, "NODE2", new[] { Row("NODE2", "SECONDARY", "NODE2") }, Ct);
        await e.ApplyAgReplicaHealthAsync(200002, "NODE1", new[] { Row("NODE1", "PRIMARY", "NODE1"), Row("NODE2", "SECONDARY", "NODE1") }, Ct);
        await e.ApplyAgReplicaHealthAsync(200003, "NODE3", new[] { Row("NODE3", "SECONDARY", "NODE3") }, Ct);
        Assert.Empty(h.Deliverer.Outcomes);

        /* NODE2 is the primary now. The old primary judges first, and the two nodes after it add nothing. */
        await e.ApplyAgReplicaHealthAsync(200002, "NODE1", new[] { Row("NODE1", "SECONDARY", "NODE1"), Row("NODE2", "PRIMARY", "NODE1") }, Ct);
        await e.ApplyAgReplicaHealthAsync(200001, "NODE2", new[] { Row("NODE1", "SECONDARY", "NODE2"), Row("NODE2", "PRIMARY", "NODE2") }, Ct);
        await e.ApplyAgReplicaHealthAsync(200003, "NODE3", new[] { Row("NODE3", "SECONDARY", "NODE3") }, Ct);

        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.All(h.Deliverer.Outcomes, o => Assert.Equal("AG Failover", o.MetricName));
    }

    /// <summary>#14114: the reconnect notice closes the row of the server that sent the disconnect, not of the one that saw the reconnect.</summary>
    [Fact]
    public async Task AReplicaReconnectSeenByAnotherServer_IsSentUnderTheServerThatSentTheDisconnect()
    {
        var h = new Harness();
        var e = h.Build();
        AgReplicaReading[] Group(string connected) =>
            [ReplicaRow(role: "SECONDARY", connected: connected, replica: "NODE2", isLocal: false, groupId: GroupA)];

        await e.ApplyAgReplicaHealthAsync(200001, "NODE1", Group("CONNECTED"), Ct);
        await e.ApplyAgReplicaHealthAsync(200001, "NODE1", Group("DISCONNECTED"), Ct);
        h.Now = h.Now.AddHours(2);
        await e.ApplyAgReplicaHealthAsync(200003, "NODE3", Group("CONNECTED"), Ct);

        Assert.Equal(
            new[] { ("AG Replica Disconnected", "NODE1"), ("AG Replica Reconnected", "NODE1") },
            h.Deliverer.Outcomes.Select(o => (o.MetricName, o.ServerName)));
        Assert.Equal(h.Deliverer.Outcomes[0].ServerKey, h.Deliverer.Outcomes[1].ServerKey);
    }

    /* ---------------- #13889: without a cluster, the id is a hash of the group's name ---------------- */

    private const string NoClusterAg = "DAG1";
    private const string NoClusterGroup = "D246DD5F-086B-2E18-F0EE-184A612FFB53";

    [Fact]
    public async Task TwoGroupsOfOneNameWithoutACluster_EachHasItsOwnJudge()
    {
        var h = new Harness();
        var e = h.Build();
        AgReplicaReading[] Group(string primary, string secondary, string connected = "CONNECTED") =>
        [
            ReplicaRow(role: "PRIMARY", replica: primary, ag: NoClusterAg, isLocal: true, groupId: NoClusterGroup),
            ReplicaRow(connected: connected, replica: secondary, ag: NoClusterAg, isLocal: false, groupId: NoClusterGroup),
        ];
        AgDatabaseReading[] Databases(string replica, bool suspended = false) =>
            [DatabaseRow(suspended: suspended, replica: replica, ag: NoClusterAg, groupId: NoClusterGroup)];

        await e.ApplyAgReplicaHealthAsync(ServerA, "A1", Group("A1", "A2"), Ct);
        await e.ApplyAgDatabaseHealthAsync(ServerA, "A1", Databases("A2"), Ct);
        await e.ApplyAgReplicaHealthAsync(ServerB, "B1", Group("B1", "B2"), Ct);
        await e.ApplyAgDatabaseHealthAsync(ServerB, "B1", Databases("B2"), Ct);
        Assert.Empty(h.Deliverer.Outcomes);

        await e.ApplyAgReplicaHealthAsync(ServerA, "A1", Group("A1", "A2"), Ct);
        await e.ApplyAgDatabaseHealthAsync(ServerA, "A1", Databases("A2"), Ct);
        await e.ApplyAgReplicaHealthAsync(ServerB, "B1", Group("B1", "B2", connected: "DISCONNECTED"), Ct);
        await e.ApplyAgDatabaseHealthAsync(ServerB, "B1", Databases("B2", suspended: true), Ct);

        Assert.Equal(
            new[] { "AG Replica Disconnected", DarlingSelfAlertEvaluator.AgDatabaseSuspendedMetric },
            h.Deliverer.Outcomes.Select(o => o.MetricName));
        Assert.All(h.Deliverer.Outcomes, o => Assert.Equal("B1", o.ServerName));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task OneGroupWithoutACluster_SeenFromBothNodes_ReportsItsFailoverOnce(bool newPrimaryFirst)
    {
        var h = new Harness();
        var e = h.Build();
        AgReplicaReading Row(string replica, string role, string local) =>
            ReplicaRow(role: role, replica: replica, ag: NoClusterAg, isLocal: replica == local, groupId: NoClusterGroup);

        await e.ApplyAgReplicaHealthAsync(ServerA, "NODE1", new[] { Row("NODE1", "PRIMARY", "NODE1"), Row("NODE2", "SECONDARY", "NODE1") }, Ct);
        await e.ApplyAgReplicaHealthAsync(ServerB, "NODE2", new[] { Row("NODE2", "SECONDARY", "NODE2") }, Ct);
        Assert.Empty(h.Deliverer.Outcomes);

        /* NODE2 is the primary now, and NODE1 sees only itself. */
        for (var i = 0; i < 4; i++)
        {
            if ((i % 2 == 0) == newPrimaryFirst)
            {
                await e.ApplyAgReplicaHealthAsync(ServerB, "NODE2", new[] { Row("NODE1", "SECONDARY", "NODE2"), Row("NODE2", "PRIMARY", "NODE2") }, Ct);
            }
            else
            {
                await e.ApplyAgReplicaHealthAsync(ServerA, "NODE1", new[] { Row("NODE1", "SECONDARY", "NODE1") }, Ct);
            }
        }

        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.All(h.Deliverer.Outcomes, o => Assert.Equal("AG Failover", o.MetricName));
    }

    /* A group dropped and created again under its name gets a new id. Its open alerts still end. */
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AGroupCreatedAgainUnderItsName_StillEndsTheAlertsOpenForIt(bool judgeRemovedBetween)
    {
        var h = new Harness();
        var e = h.Build();
        await e.ApplyAgReplicaHealthAsync(ServerA, "A1", new[] { ReplicaRow(groupId: GroupA) }, Ct);
        await e.ApplyAgReplicaHealthAsync(ServerA, "A1", new[] { ReplicaRow(connected: "DISCONNECTED", groupId: GroupA) }, Ct);
        await e.ApplyAgDatabaseHealthAsync(ServerA, "A1", new[] { DatabaseRow(lagSeconds: 900, groupId: GroupA) }, Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        if (judgeRemovedBetween)
        {
            e.Forget(ServerA);
        }

        await e.ApplyAgReplicaHealthAsync(ServerA, "A1", new[] { ReplicaRow(groupId: GroupB) }, Ct);
        await e.ApplyAgDatabaseHealthAsync(ServerA, "A1", new[] { DatabaseRow(groupId: GroupB) }, Ct);

        Assert.Equal(3, h.Deliverer.Outcomes.Count);
        Assert.Equal("AG Replica Reconnected", h.Deliverer.Outcomes[2].MetricName);
        Assert.Equal(h.Deliverer.Outcomes[0].Context?.AgReplicaIdentity, h.Deliverer.Outcomes[2].Context?.AgReplicaIdentity);
        Assert.Equal("AG Sync Recovered", Assert.Single(h.History.Records).MetricName);
    }

    /* The node that does not judge can report the new id first. The group still has one judge after that. */
    [Fact]
    public async Task AGroupCreatedAgainUnderItsName_SeenFirstByTheOtherNode_KeepsOneJudge()
    {
        var h = new Harness();
        var e = h.Build();
        await e.ApplyAgReplicaHealthAsync(ServerA, "A1", new[] { ReplicaRow(groupId: GroupA) }, Ct);
        await e.ApplyAgReplicaHealthAsync(ServerB, "B1", new[] { ReplicaRow(groupId: GroupA) }, Ct);

        await e.ApplyAgReplicaHealthAsync(ServerB, "B1", new[] { ReplicaRow(groupId: GroupB) }, Ct);
        foreach (var state in new[] { "DISCONNECTED", "DISCONNECTED", "CONNECTED", "CONNECTED" })
        {
            await e.ApplyAgReplicaHealthAsync(ServerB, "B1", new[] { ReplicaRow(connected: state, groupId: GroupB) }, Ct);
            await e.ApplyAgReplicaHealthAsync(ServerA, "A1", new[] { ReplicaRow(connected: state, groupId: GroupB) }, Ct);
        }

        Assert.Equal(new[] { "AG Replica Disconnected", "AG Replica Reconnected" }, h.Deliverer.Outcomes.Select(o => o.MetricName));
        Assert.Equal(h.Deliverer.Outcomes[0].Context?.AgReplicaIdentity, h.Deliverer.Outcomes[1].Context?.AgReplicaIdentity);
    }

    /// <summary>One group's connected-then-disconnected replica, read off a real fire.</summary>
    private static async Task<AlertOutcome> DisconnectOfAsync(string groupId)
    {
        var h = new Harness();
        var e = h.Build();
        await e.ApplyAgReplicaHealthAsync(ServerA, "A1", new[] { ReplicaRow(groupId: groupId) }, Ct);
        await e.ApplyAgReplicaHealthAsync(ServerA, "A1", new[] { ReplicaRow(connected: "DISCONNECTED", groupId: groupId) }, Ct);
        return Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task AgReplicaDisconnected_TwoGroupsOfOneNameAndReplica_AreTwoIncidents()
    {
        var a = await DisconnectOfAsync(GroupA);
        var h = new Harness();
        var e = h.Build();

        await e.ApplyAgReplicaHealthAsync(ServerB, "B1", new[] { ReplicaRow(groupId: GroupB) }, Ct);
        await e.ApplyAgReplicaHealthAsync(ServerB, "B1", new[] { ReplicaRow(connected: "DISCONNECTED", groupId: GroupB) }, Ct);
        await e.ApplyAgReplicaHealthAsync(ServerB, "B1", new[] { ReplicaRow(groupId: GroupB) }, Ct);

        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Equal(h.Deliverer.Outcomes[0].Context?.AgReplicaIdentity, h.Deliverer.Outcomes[1].Context?.AgReplicaIdentity);
        Assert.NotEqual(a.Context?.AgReplicaIdentity, h.Deliverer.Outcomes[1].Context?.AgReplicaIdentity);
    }

    [Theory]
    [InlineData(GroupA, 1)]
    [InlineData(GroupB, 0)]
    public async Task AgReplicaConnectedAtFirstSighting_AnswersOnlyItsOwnGroupsOpenDisconnect(string groupId, int reconnects)
    {
        var a = await DisconnectOfAsync(GroupA);
        var h = new Harness();
        var open = new AlertHistoryFire(h.Now.AddHours(-2), 0, AlertContextSerializer.Serialize(a.Context!), a.DetailText);
        h.History.StandingFor = (_, _) => new AlertHistoryStanding(new[] { open }, Array.Empty<AlertHistoryClear>());

        await h.Build().ApplyAgReplicaHealthAsync(ServerB, "B1", new[] { ReplicaRow(groupId: groupId) }, Ct);

        Assert.Equal(reconnects, h.Deliverer.Outcomes.Count);
        Assert.All(h.Deliverer.Outcomes, o => Assert.Equal(a.Context?.AgReplicaIdentity, o.Context?.AgReplicaIdentity));
    }

    /* An incident opened before the identity was stored was sent under "AG:replica", so it is closed under that. */
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AgReplicaDisconnected_OpenFromBeforeTheUpgrade_IsClosedUnderItsOwnIdentity(bool firstSeenDisconnected)
    {
        var h = new Harness();
        var open = new AlertHistoryFire(h.Now.AddHours(-2), 0, null, await DisconnectDetailAsync());
        h.History.StandingFor = (_, _) => new AlertHistoryStanding(new[] { open }, Array.Empty<AlertHistoryClear>());
        var e = h.Build();
        if (firstSeenDisconnected)
        {
            await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(connected: "DISCONNECTED", groupId: GroupA) }, Ct);
            Assert.Empty(h.Deliverer.Outcomes);
        }

        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(groupId: GroupA) }, Ct);

        var reconnected = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("AG Replica Reconnected", reconnected.MetricName);
        Assert.Equal("AG1:NODE2", reconnected.Context?.AgReplicaIdentity);
    }

    [Fact]
    public async Task AgAuthority_PrimaryTakesOverFromASecondary_BecauseOnlyThePrimarySeesTheWholeGroup()
    {
        var h = new Harness();
        var e = h.Build();

        /* A monitored SECONDARY claims the AG first — its sys.dm_hadr_* is a one-row self-view. */
        await e.ApplyAgReplicaHealthAsync(
            200001, "SEC", new[] { ReplicaRow(role: "SECONDARY", replica: "NODE2", isLocal: true) }, Ct);

        /* The PRIMARY is then monitored. Its vantage is strictly better, so it takes over and its view of
           NODE1 is judged — which the secondary could never have supplied. */
        await e.ApplyAgReplicaHealthAsync(200002, "PRI", new[]
        {
            ReplicaRow(role: "PRIMARY", replica: "NODE1", isLocal: true),
            ReplicaRow(role: "SECONDARY", replica: "NODE2"),
        }, Ct);

        Assert.Empty(h.Deliverer.Outcomes);

        await e.ApplyAgReplicaHealthAsync(200002, "PRI", new[]
        {
            ReplicaRow(role: "SECONDARY", replica: "NODE1", isLocal: true),
            ReplicaRow(role: "SECONDARY", replica: "NODE2"),
        }, Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("AG Failover", fired.MetricName);
    }

    [Fact]
    public async Task AgReplicaDisconnected_RefireOff_IsAPureEdge()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(connected: "CONNECTED") }, Ct);
        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(connected: "DISCONNECTED") }, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        /* Default is off, so a replica down for a week still announces exactly once. */
        h.Now = h.Now.AddHours(8);
        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(connected: "DISCONNECTED") }, Ct);
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task AgReplicaDisconnected_Refire_ReAnnouncesUnderTheSameMetricName_ThenReconnectClearsTheClock()
    {
        var h = new Harness { AgDisconnectRefireMinutes = 10 };
        var e = h.Build();

        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(connected: "CONNECTED") }, Ct);
        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(connected: "DISCONNECTED") }, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        /* Inside the window: quiet. */
        h.Now = h.Now.AddMinutes(5);
        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(connected: "DISCONNECTED") }, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        /* Past it: re-announce under the SAME metric name, so webhook automation keyed on it re-triggers. */
        h.Now = h.Now.AddMinutes(6);
        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(connected: "DISCONNECTED") }, Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Equal("AG Replica Disconnected", h.Deliverer.Outcomes[1].MetricName);
        Assert.Contains("STILL disconnected", h.Deliverer.Outcomes[1].ShortMessage, StringComparison.Ordinal);

        /* #2426, caught in review: the DETAIL has to say it too, and this is the assertion that pays for the
           branch. ShortMessage is the interactive toast body and reaches neither the history row nor the
           email — DarlingAlertDeliverer forwards DetailText — so pinning only the short message would leave
           an operator opening Alert Detail on the sixth re-announcement reading text byte-identical to the
           first notice, which is the problem the knob exists to end. Both halves asserted, in both
           directions: the re-fire says so and names the interval, and the opening EDGE does not, or every
           first notice would claim to be a repeat. */
        Assert.Contains("STILL DISCONNECTED", h.Deliverer.Outcomes[1].DetailText, StringComparison.Ordinal);
        Assert.Contains("re-alerting every 10 min", h.Deliverer.Outcomes[1].DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain("STILL", h.Deliverer.Outcomes[0].DetailText, StringComparison.Ordinal);

        /* Reconnect clears the clock, so a later outage starts a fresh episode rather than re-firing late. */
        h.Now = h.Now.AddMinutes(1);
        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(connected: "CONNECTED") }, Ct);
        Assert.Equal(3, h.Deliverer.Outcomes.Count);
        Assert.Equal("AG Replica Reconnected", h.Deliverer.Outcomes[2].MetricName);
    }

    /* ---------------- #991: gating and forget ---------------- */

    [Fact]
    public async Task AgAlerts_MasterSwitchOff_FiresNothing_AndTheAlertsSwitchGatesThemToo()
    {
        var h = new Harness { NotifyAgHealth = false };
        var e = h.Build();

        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(role: "SECONDARY") }, Ct);
        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(role: "PRIMARY", connected: "DISCONNECTED") }, Ct);
        await e.ApplyAgDatabaseHealthAsync(ServerId, Name, new[] { DatabaseRow(lagSeconds: 9999, suspended: true) }, Ct);
        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);

        /* The master alerts switch gates the family as well, independently of the AG toggle. */
        var h2 = new Harness();
        h2.Settings.AlertsEnabled = false;
        var e2 = h2.Build();
        await e2.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(role: "SECONDARY") }, Ct);
        await e2.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(role: "PRIMARY") }, Ct);
        Assert.Empty(h2.Deliverer.Outcomes);
    }

    [Fact]
    public async Task AgAlerts_ThresholdsAreReadLive_SoAStoreEditTakesEffectOnTheNextSweep()
    {
        var h = new Harness { AgLagAlertSeconds = 300 };
        var e = h.Build();

        await e.ApplyAgDatabaseHealthAsync(ServerId, Name, new[] { DatabaseRow(lagSeconds: 120) }, Ct);
        Assert.Empty(h.Deliverer.Outcomes);

        /* Operator tightens the threshold in the viewer; the service re-reads it by reference, no restart. */
        h.AgLagAlertSeconds = 60;
        await e.ApplyAgDatabaseHealthAsync(ServerId, Name, new[] { DatabaseRow(lagSeconds: 120) }, Ct);
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task AgAlerts_Forget_ReleasesTheAgClaim_ButKeepsTheGroupsEdgeState()
    {
        var h = new Harness();
        var e = h.Build();

        const int nodeA = 100001;
        const int nodeB = 100002;

        /* NODE-A claims the AG and establishes a role baseline; NODE-B sees the same AG but defers. */
        await e.ApplyAgReplicaHealthAsync(nodeA, "NODE-A", new[] { ReplicaRow(role: "PRIMARY") }, Ct);
        await e.ApplyAgReplicaHealthAsync(nodeB, "NODE-B", new[] { ReplicaRow(role: "PRIMARY") }, Ct);
        Assert.Empty(h.Deliverer.Outcomes);

        /* NODE-A is removed from monitoring. Its CLAIM is released so a survivor can take over, but the
           AG's edge state is deliberately kept: the group still exists and NODE-B is still watching it.
           Dropping the state here would re-baseline a live group and swallow the next failover. */
        e.Forget(nodeA);

        /* NODE-B takes over and sees the role change against the state NODE-A left behind — so the failover
           is reported exactly once, by the new owner, with the correct previous role. */
        await e.ApplyAgReplicaHealthAsync(nodeB, "NODE-B", new[] { ReplicaRow(role: "SECONDARY") }, Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("AG Failover", fired.MetricName);
        Assert.Equal("PRIMARY", fired.ThresholdValue);
        Assert.Equal("SECONDARY", fired.CurrentValue);
        Assert.Equal(nodeB.ToString(System.Globalization.CultureInfo.InvariantCulture), fired.ServerKey);
    }

    /* ---------------- #4795: a sweep that was reading when its server was removed ---------------- */

    [Fact]
    public void AgSweepGeneration_StartsAtZero_AndMovesOnlyForTheServerThatWasForgotten()
    {
        var e = new Harness().Build();
        Assert.Equal(0, e.GenerationOf(ServerId));

        e.Forget(ServerId);
        e.Forget(ServerId);

        Assert.Equal(2, e.GenerationOf(ServerId));
        Assert.Equal(0, e.GenerationOf(ServerId + 1));
    }

    [Fact]
    public async Task AgAlerts_AReplicaSweepThatWasReadingWhenItsServerWasRemoved_ClaimsNoGroup_SoASurvivorStillJudgesIt()
    {
        var h = new Harness();
        var e = h.Build();

        const int nodeA = 100001;
        const int nodeB = 100002;

        /* NODE-A's sweep took its generation and went to read the store. NODE-A is removed meanwhile, and the rows
           come back for a server that is gone. */
        var generation = e.GenerationOf(nodeA);
        e.Forget(nodeA);
        await e.ApplyAgReplicaHealthAsync(
            nodeA, "NODE-A", new[] { ReplicaRow(role: "PRIMARY") }, Ct, sweepGeneration: generation);

        /* NODE-B sees the same group with the same view. Had the stale sweep claimed the group, an equal view could
           not take it over (ties keep the incumbent), the removed server would never sweep again, and nobody would
           judge the group: this failover would go unreported. */
        await e.ApplyAgReplicaHealthAsync(nodeB, "NODE-B", new[] { ReplicaRow(role: "PRIMARY") }, Ct);
        await e.ApplyAgReplicaHealthAsync(nodeB, "NODE-B", new[] { ReplicaRow(role: "SECONDARY") }, Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("AG Failover", fired.MetricName);
        Assert.Equal(nodeB.ToString(CultureInfo.InvariantCulture), fired.ServerKey);
    }

    [Fact]
    public async Task AgAlerts_ADatabaseSweepThatWasReadingWhenItsServerWasRemoved_ClaimsNoGroup_SoASurvivorStillJudgesIt()
    {
        var h = new Harness();
        var e = h.Build();

        const int nodeA = 100001;
        const int nodeB = 100002;

        var generation = e.GenerationOf(nodeA);
        e.Forget(nodeA);
        await e.ApplyAgDatabaseHealthAsync(
            nodeA, "NODE-A", new[] { DatabaseRow(suspended: false) }, Ct, sweepGeneration: generation);

        await e.ApplyAgDatabaseHealthAsync(nodeB, "NODE-B", new[] { DatabaseRow(suspended: false) }, Ct);
        await e.ApplyAgDatabaseHealthAsync(nodeB, "NODE-B", new[] { DatabaseRow(suspended: true) }, Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("AG Database Suspended", fired.MetricName);
        Assert.Equal(nodeB.ToString(CultureInfo.InvariantCulture), fired.ServerKey);
    }

    [Fact]
    public async Task AgAlerts_ASweepThatPassesTheServersCurrentGeneration_JudgesLikeOneThatPassesNone()
    {
        var h = new Harness();
        var e = h.Build();

        /* Removed and added again once, so the current generation is not merely the unset one, and another server's
           removal does not move this one. */
        e.Forget(ServerId);
        e.Forget(ServerId + 1);
        var generation = e.GenerationOf(ServerId);
        Assert.Equal(1, generation);

        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(role: "SECONDARY") }, Ct, sweepGeneration: generation);
        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(role: "PRIMARY") }, Ct, sweepGeneration: generation);
        await e.ApplyAgDatabaseHealthAsync(ServerId, Name, new[] { DatabaseRow(suspended: false) }, Ct, sweepGeneration: generation);
        await e.ApplyAgDatabaseHealthAsync(ServerId, Name, new[] { DatabaseRow(suspended: true) }, Ct, sweepGeneration: generation);

        Assert.Equal(new[] { "AG Failover", "AG Database Suspended" }, h.Deliverer.Outcomes.Select(o => o.MetricName).ToArray());
    }

    [Fact]
    public async Task CollectionStopped_ASweepThatWasReadingWhenItsServerWasRemoved_SendsNothingAndLeavesNoState_SoAReAddedServerStartsFresh()
    {
        var h = new Harness();
        var e = h.Build();

        /* The sweep took its generation and went to read the store. The server is removed meanwhile, and the rows
           come back for a server that is gone. */
        var generation = e.GenerationOf(ServerId);
        e.Forget(ServerId);
        await e.ApplyCollectionStoppedAsync(ServerId, Name, stopped: true, "no recent collection", Ct, sweepGeneration: generation);
        Assert.Empty(h.Deliverer.Outcomes);

        /* The same server comes back under the same id. It finds no standing alert, so a healthy first judgment
           writes no "Collection Resumed" row for an alert it never fired... */
        await e.ApplyCollectionStoppedAsync(ServerId, Name, stopped: false, "", Ct);
        Assert.Empty(h.History.Records);

        /* ...and no cooldown stamp, so the first time it is stopped it is announced at once, as a new server's is. */
        await e.ApplyCollectionStoppedAsync(ServerId, Name, stopped: true, "no recent collection", Ct);
        Assert.Equal("Collection Stopped", Assert.Single(h.Deliverer.Outcomes).MetricName);
    }

    [Fact]
    public async Task CaptureDown_ASweepThatWasReadingWhenItsServerWasRemoved_SendsNothingAndLeavesNoState_SoAReAddedServerStartsFresh()
    {
        var h = new Harness();
        var e = h.Build();

        var generation = e.GenerationOf(ServerId);
        e.Forget(ServerId);
        await e.ApplyCaptureDownAsync(ServerId, Name, new[] { "Blocking", "Deadlock" }, Array.Empty<string>(), Ct, sweepGeneration: generation);
        Assert.Empty(h.Deliverer.Outcomes);

        await e.ApplyCaptureDownAsync(ServerId, Name, Array.Empty<string>(), Array.Empty<string>(), Ct);
        Assert.Empty(h.History.Records);

        await e.ApplyCaptureDownAsync(ServerId, Name, new[] { "Blocking", "Deadlock" }, Array.Empty<string>(), Ct);
        Assert.Equal("Capture Down", Assert.Single(h.Deliverer.Outcomes).MetricName);
    }

    [Fact]
    public async Task AgentNotRunning_ASweepThatWasReadingWhenItsServerWasRemoved_SendsNothingAndLeavesNoState_SoAReAddedServerStartsFresh()
    {
        var h = new Harness();
        var e = h.Build();

        var generation = e.GenerationOf(ServerId);
        e.Forget(ServerId);
        await e.ApplyAgentNotRunningAsync(ServerId, Name, agentRunningFresh: false, agentEverSeenRunning: true, Ct, sweepGeneration: generation);
        Assert.Empty(h.Deliverer.Outcomes);

        await e.ApplyAgentNotRunningAsync(ServerId, Name, agentRunningFresh: true, agentEverSeenRunning: true, Ct);
        Assert.Empty(h.History.Records);

        await e.ApplyAgentNotRunningAsync(ServerId, Name, agentRunningFresh: false, agentEverSeenRunning: true, Ct);
        Assert.Equal("Agent Not Running", Assert.Single(h.Deliverer.Outcomes).MetricName);
    }

    [Fact]
    public async Task StoreAlerts_ASweepThatPassesTheServersCurrentGeneration_JudgesLikeOneThatPassesNone()
    {
        var h = new Harness();
        var e = h.Build();

        /* One server forgotten once, so its current generation is 1 and not merely the unset 0; another server never
           forgotten, judged with no generation at all. */
        e.Forget(ServerId);
        var generation = e.GenerationOf(ServerId);
        Assert.Equal(1, generation);

        foreach (var (serverId, sweepGeneration) in new (int, int?)[] { (ServerId, generation), (ServerId + 2, null) })
        {
            await e.ApplyCollectionStoppedAsync(serverId, Name, stopped: true, "no recent collection", Ct, sweepGeneration: sweepGeneration);
            await e.ApplyCaptureDownAsync(serverId, Name, new[] { "Blocking" }, Array.Empty<string>(), Ct, sweepGeneration: sweepGeneration);
            await e.ApplyAgentNotRunningAsync(serverId, Name, agentRunningFresh: false, agentEverSeenRunning: true, Ct, sweepGeneration: sweepGeneration);

            await e.ApplyCollectionStoppedAsync(serverId, Name, stopped: false, "", Ct, sweepGeneration: sweepGeneration);
            await e.ApplyCaptureDownAsync(serverId, Name, Array.Empty<string>(), Array.Empty<string>(), Ct, sweepGeneration: sweepGeneration);
            await e.ApplyAgentNotRunningAsync(serverId, Name, agentRunningFresh: true, agentEverSeenRunning: true, Ct, sweepGeneration: sweepGeneration);
        }

        var fired = new[] { "Collection Stopped", "Capture Down", "Agent Not Running" };
        var resolved = new[] { "Collection Resumed", "Capture Restored", "Agent Restarted" };
        Assert.Equal(fired.Concat(fired).ToArray(), h.Deliverer.Outcomes.Select(o => o.MetricName).ToArray());
        Assert.Equal(resolved.Concat(resolved).ToArray(), h.History.Records.Select(r => r.MetricName).ToArray());
    }

    [Fact]
    public async Task AgAlerts_FireUnderTheRealServerKey_SoPerServerDeliveryAndHistoryStillCorrelate()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(role: "SECONDARY") }, Ct);
        await e.ApplyAgReplicaHealthAsync(ServerId, Name, new[] { ReplicaRow(role: "PRIMARY") }, Ct);

        /* The AG grain lives in the alert TEXT; the serverKey stays the real server_id so the deliverer's
           per-server delivery-mode override (#1236) and the history correlation keep working. */
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(Key, fired.ServerKey);
        Assert.Equal(Name, fired.ServerName);
        Assert.Contains(Ag, fired.DetailText, StringComparison.Ordinal);
        Assert.Contains(Replica, fired.DetailText, StringComparison.Ordinal);
    }

    /* ---------------- master switch ---------------- */

    [Fact]
    public async Task AlertsDisabled_ConnectionEdge_TracksStateButDoesNotFire_AndReEnableResumes()
    {
        var h = new Harness();
        h.Settings.AlertsEnabled = false;
        var e = h.Build();

        /* Disabled: transitions are tracked (so re-enabling has a correct baseline) but nothing fires. */
        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: true, error: null, Ct);
        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: false, error: "x", Ct);
        Assert.Empty(h.Deliverer.Outcomes);

        /* Re-enable, then recover: the tracked Offline baseline makes this a real Offline->Online, so
           "Server Restored" fires (state was not lost while disabled). */
        h.Settings.AlertsEnabled = true;
        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: true, error: null, Ct);
        var restored = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Server Restored", restored.MetricName);
    }

    [Fact]
    public async Task AlertsDisabled_EvaluateStoreAlerts_ShortCircuitsBeforeAnyStoreRead()
    {
        var h = new Harness();
        h.Settings.AlertsEnabled = false;
        var e = h.Build();

        /* The master gate returns before touching the store, so a null data source is never dereferenced;
           if the gate were ever moved after the read this NREs (i.e. still fails, flagging the regression). */
        await e.EvaluateStoreAlertsAsync(null!, ServerId, Name, connected: true, Ct);
        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);
    }

    /* #6042: capture-down is a SQL Server Extended Events judgment; a PostgreSQL target never writes those
       collectors, so the read only probed every chunk to answer "none". */
    [Theory]
    [InlineData(PerformanceMonitor.Collectors.CollectorTargetEngine.PostgreSql, 0)]
    [InlineData(PerformanceMonitor.Collectors.CollectorTargetEngine.SqlServer, 1)]
    public async Task EvaluateStoreAlerts_CaptureDownRead_RunsOnlyForSqlServerTargets(
        PerformanceMonitor.Collectors.CollectorTargetEngine engine, int expectedReads)
    {
        var h = new Harness();
        var e = h.Build();
        var reads = 0;
        e.CaptureDownReadOverride = (_, _, _) =>
        {
            reads++;
            return Task.FromResult<IReadOnlyList<string>>(Array.Empty<string>());
        };

        await e.EvaluateStoreAlertsAsync(null!, ServerId, Name, connected: true, Ct, engine);

        Assert.Equal(expectedReads, reads);
    }

    /* ---------------- resolution-record shape + engine wiring (finding #4) ---------------- */

    [Fact]
    public void BuildResolutionRecord_MirrorsDashboardClearedRowShape()
    {
        var record = DarlingSelfAlertEvaluator.BuildResolutionRecord(
            new AlertResolution(Key, Name, "High CPU", "CPU Resolved", $"{Name}: Total CPU back to 12%"));

        Assert.Equal(Key, record.ServerId);
        Assert.Equal(Name, record.ServerName);
        Assert.Equal("CPU Resolved", record.MetricName);           /* the "…Resolved/Cleared" title, Dashboard shape */
        Assert.Equal($"{Name}: Total CPU back to 12%", record.DetailText);
        Assert.False(record.AlertSent);
        Assert.Equal(AlertDelivery.ChannelNotApplicable, record.NotificationType);
        Assert.Null(record.SendError);
        Assert.False(record.Muted);
    }

    [Fact]
    public async Task EngineResolution_WritesResolvedHistoryRow_ThroughBuildResolutionRecord()
    {
        /* Replicates DarlingWorker.BuildAlertEngine's resolution wiring: the shared engine's resolution
           callback writes a resolved-flavored history row (finding #4 — previously it only logged). */
        var settings = new FakeSettings { CpuEnabled = true };
        var history = new FakeHistoryStore();
        var deliverer = new RecordingDeliverer();
        var now = new DateTime(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc);

        var engine = new AlertEngine(
            settings, new StubReadAdapter(), new StubStateStore(), deliverer,
            isAlertMuted: _ => false,
            failedJobsFetcher: null,
            resolutionCallback: async (resolution, _) =>
                await history.RecordAlertAsync(DarlingSelfAlertEvaluator.BuildResolutionRecord(resolution)),
            logger: null,
            utcNow: () => now);

        /* Fire: total CPU 90 >= 80, held for AlertEngine.SqlCpuBreachSamples distinct samples (#3282 — one
           sample over the bar is no longer an incident). */
        var sampleAt = new DateTime(2026, 7, 1, 0, 0, 0, DateTimeKind.Utc);
        for (var i = 0; i < AlertEngine.SqlCpuBreachSamples; i++)
        {
            sampleAt = sampleAt.AddMinutes(1);
            await engine.EvaluateServerAsync(new AlertServerSnapshot(Key, Name, IsOnline: true, 90, 90, false, false, sampleAt) { CpuSampleUtcOnly = sampleAt }, Ct);
        }

        Assert.Single(deliverer.Outcomes);
        Assert.Empty(history.Records); /* no resolution yet */

        /* Clear: CPU back below threshold for fifteen minutes of distinct samples => the engine
           emits a resolution => a history row is written. */
        now = now.AddMinutes(1);
        for (var i = 0; i < ((int)AlertEngine.SqlCpuClearHold.TotalMinutes + 1); i++)
        {
            sampleAt = sampleAt.AddMinutes(1);
            await engine.EvaluateServerAsync(new AlertServerSnapshot(Key, Name, IsOnline: true, 10, 10, false, false, sampleAt) { CpuSampleUtcOnly = sampleAt }, Ct);
        }
        var resolved = Assert.Single(history.Records);
        Assert.Equal("CPU Resolved", resolved.MetricName);
        Assert.Equal(AlertDelivery.ChannelNotApplicable, resolved.NotificationType);
    }

    private sealed class StubReadAdapter : IAlertReadAdapter
    {
        public Task<List<BlockedProcessAlertRow>> GetRecentBlockedProcessReportsAsync(string serverKey, int hoursBack, CancellationToken cancellationToken = default) =>
            Task.FromResult(new List<BlockedProcessAlertRow>());
        public IReadOnlyList<CollectorReads> GetCollectorReads(string serverKey, IReadOnlyList<string> collectors) =>
            [new CollectorReads(collectors[0], DateTime.MaxValue, 1)];
        public Task<CurrentBlockingWaitResult?> GetCurrentBlockingWaitAsync(string serverKey, CancellationToken cancellationToken = default) =>
            Task.FromResult<CurrentBlockingWaitResult?>(null);
        public Task<List<DeadlockAlertRow>> GetRecentDeadlocksAsync(string serverKey, int hoursBack, CancellationToken cancellationToken = default) =>
            Task.FromResult(new List<DeadlockAlertRow>());
        public Task<List<PoisonWaitAccumulation>> GetPoisonWaitAccumulationAsync(string serverKey, int windowMinutes, CancellationToken cancellationToken = default) =>
            Task.FromResult(new List<PoisonWaitAccumulation>());
        public Task<AttentionWindow> GetAttentionWindowAsync(string serverKey, int lookbackMinutes, CancellationToken cancellationToken = default) =>
            Task.FromResult(AttentionWindow.Empty);
        public Task<AttentionBaseline?> GetAttentionBaselineAsync(string serverKey, DateTime nowUtc, CancellationToken cancellationToken = default) =>
            Task.FromResult<AttentionBaseline?>(null);
        
        public Task<IReadOnlyList<RunnableQueueSample>> GetRunnableQueueSamplesAsync(string serverKey, int lookbackMinutes, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<RunnableQueueSample>>(new List<RunnableQueueSample>());
        public Task<LongRunningQueryReadResult> GetLongRunningQueriesAsync(
            string serverKey, int thresholdMinutes, int maxResults,
            bool excludeSpServerDiagnostics, bool excludeWaitFor, bool excludeBackups, bool excludeMiscWaits, bool excludeCdc,
            IReadOnlyList<string> excludedDatabases, LongRunningQueryExclusions exclusions, bool orderByCpu = false, CancellationToken cancellationToken = default) =>
            Task.FromResult(LongRunningQueryReadResult.Empty);
        public Task<LongRunningQueryLastCaptures> GetLongRunningQueryLastCapturesAsync(
            string serverKey, DateTime openSince, DateTime now, int thresholdMinutes,
            bool excludeSpServerDiagnostics, bool excludeWaitFor, bool excludeBackups, bool excludeMiscWaits, bool excludeCdc,
            IReadOnlyList<string> excludedDatabases, LongRunningQueryExclusions exclusions, CancellationToken cancellationToken = default) =>
            Task.FromResult(new LongRunningQueryLastCaptures([now], false, []));
        public Task<List<VolumeFreeSpaceInfo>> GetVolumeFreeSpaceAsync(string serverKey, CancellationToken cancellationToken = default) =>
            Task.FromResult(new List<VolumeFreeSpaceInfo>());

        /* #2349: empty on purpose. These tests exercise other alerts, and a fabricated file would
           make the file-growth gate fire inside an unrelated scenario. */
        public Task<List<DatabaseFileGrowthInfo>> GetDatabaseFileGrowthAsync(
            string serverKey, int lookbackMinutes, CancellationToken cancellationToken = default) =>
            Task.FromResult(new List<DatabaseFileGrowthInfo>());
        public Task<TempDbSpaceInfo?> GetTempDbSpaceAsync(string serverKey, CancellationToken cancellationToken = default) =>
            Task.FromResult<TempDbSpaceInfo?>(null);
        public Task<List<TempDbFileInfo>> GetTempDbFilesAsync(string serverKey, CancellationToken cancellationToken = default) =>
            Task.FromResult(new List<TempDbFileInfo>());
        public Task<InstanceEventInfo> GetInstanceEventsAsync(string serverKey, CancellationToken cancellationToken = default) =>
            Task.FromResult(new InstanceEventInfo(null, null));
        public Task<List<SevereErrorEventInfo>> GetSevereErrorsAsync(string serverKey, DateTime collectedSinceUtc, CancellationToken cancellationToken = default) =>
            Task.FromResult(new List<SevereErrorEventInfo>());
        public Task<List<SevereErrorEventInfo>> GetSevereTraceErrorsAsync(string serverKey, DateTime collectedSinceUtc, CancellationToken cancellationToken = default) =>
            Task.FromResult(new List<SevereErrorEventInfo>());
        public Task<WaitPileupWindow> GetWaitPileupWindowAsync(string serverKey, int lookbackMinutes, DateTime now, int windowMinutes, CancellationToken cancellationToken = default) =>
            Task.FromResult(WaitPileupWindow.Empty);
        public Task<IReadOnlyList<WaitPileupRequest>> GetWaitPileupRequestsAsync(
            string serverKey, DateTime collectionTimeUtc, IReadOnlyList<string> waitTypes, IReadOnlyList<string> excludedDatabases, int maxRows, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<WaitPileupRequest>>(Array.Empty<WaitPileupRequest>());
        public Task<IReadOnlyList<WaitPileupRequest>> GetWaitPileupCaptureRequestsAsync(
            string serverKey, DateTime collectionTimeUtc, IReadOnlyList<WaitPileupPair> pairs, int maxRows, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<WaitPileupRequest>>(Array.Empty<WaitPileupRequest>());
        public Task<List<PvsPressureInfo>> GetPvsPressureAsync(string serverKey, CancellationToken cancellationToken = default) =>
            Task.FromResult(new List<PvsPressureInfo>());
        public Task<AnomalousJobsResult> GetAnomalousJobsAsync(string serverKey, int multiplier, int maxMinutes = 0, CancellationToken cancellationToken = default) =>
            Task.FromResult(new AnomalousJobsResult(SnapshotIsFresh: true, new List<AnomalousJobInfo>()));
        public Task<List<DatabaseStateInfo>?> GetDatabaseStatesAsync(string serverKey, CancellationToken cancellationToken = default) =>
            Task.FromResult<List<DatabaseStateInfo>?>(new List<DatabaseStateInfo>());

        public Task<List<ForcePlanFailureInfo>> GetForcePlanFailuresAsync(string serverKey, CancellationToken cancellationToken = default) =>
            Task.FromResult(new List<ForcePlanFailureInfo>());
    }

    private sealed class StubStateStore : IAlertStateStore
    {
        public Task<int?> LoadEdgeTriggerWatermarkAsync(string serverKey, string metricName) => Task.FromResult<int?>(null);
        public Task SaveEdgeTriggerWatermarkAsync(string serverKey, string metricName, int watermark) => Task.CompletedTask;
        public Task<FailedJobWatermark?> LoadFailedJobWatermarkAsync(string serverKey) => Task.FromResult<FailedJobWatermark?>(null);
        public Task SaveFailedJobWatermarkAsync(string serverKey, FailedJobWatermark watermark) => Task.CompletedTask;
        public Task SaveDatabaseStateAlertedAsync(string serverKey, string databaseName, string effectiveState) => Task.CompletedTask;
        public Task ClearDatabaseStateAlertedAsync(string serverKey, string databaseName) => Task.CompletedTask;

        /* #2216: the self-alert paths carry no fingerprintable incidents, so the engine never accumulates
           against this stub — it exists to satisfy the seam. */
        public Task<IReadOnlyDictionary<string, IncidentOccurrenceState>> LoadIncidentOccurrencesAsync(string serverKey, string metricName) =>
            Task.FromResult<IReadOnlyDictionary<string, IncidentOccurrenceState>>(
                new Dictionary<string, IncidentOccurrenceState>(StringComparer.Ordinal));

        public Task SaveIncidentOccurrencesAsync(string serverKey, string metricName, IReadOnlyDictionary<string, IncidentOccurrenceState> states) => Task.CompletedTask;

        /* #3282: real, for the same reason the other two fakes are. These tests drive the SELF-alert paths
           and never the CPU check, so nothing here reads it back — but a stub that answered "no memory" to
           a load and swallowed every save is indistinguishable from the seam being wired wrong, and this
           class already has one stub-shaped no-op above that had to be justified in a comment. */
        public Dictionary<(string Key, string Metric), AlertPersistenceRecord> Persistence { get; } = new();

        public Task<AlertPersistenceRecord?> LoadAlertPersistenceAsync(string serverKey, string metricName) =>
            Task.FromResult(Persistence.TryGetValue((serverKey, metricName), out var r) ? (AlertPersistenceRecord?)r : null);

        public Task SaveAlertPersistenceAsync(string serverKey, string metricName, AlertPersistenceRecord record)
        {
            Persistence[(serverKey, metricName)] = record;
            return Task.CompletedTask;
        }
    }

    /* ---------------- live collection_log reads (gated on DARLING_TEST_PG) ---------------- */

    private const int LiveServerId = -770077;

    /// <summary>
    /// A bare evaluator for the live store reads, which became INSTANCE methods when #3854 routed them
    /// through the shared retry seam — the counter and the pause live on the instance, so the reads cannot
    /// be static any more. Nothing else on it is exercised by these fixtures: they assert the raw signals a
    /// read returns from seeded rows, so the deliverer, the history store and the mute seam are inert.
    /// </summary>
    internal static DarlingSelfAlertEvaluator LiveReadEvaluatorForTests() => LiveReadEvaluator();

    private static DarlingSelfAlertEvaluator LiveReadEvaluator()
    {
        var h = new Harness();
        return new DarlingSelfAlertEvaluator(h.Settings, h.Deliverer, h.History, _ => false);
    }

    [Fact]
    public async Task LiveStoreReads_ComputeCollectionStoppedAndCaptureDown()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live self-alert store reads.");

        var ct = Ct;
        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteLiveRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(connectionString!);
        var bodySucceeded = false;
        try
        {
            var utcNow = LiveClock.Now();

            /* One old SUCCESS (45 min ago), then 12 recent ERRORs — the last 10 runs are all failures and
               the last success is well past the staleness window. */
            long logId = 9_000_000;
            await InsertLogAsync(connection, ct, logId++, "wait_stats", utcNow.AddMinutes(-45), "SUCCESS");
            for (int i = 0; i < 12; i++)
            {
                await InsertLogAsync(connection, ct, logId++, "wait_stats", utcNow.AddMinutes(-2), "ERROR");
            }

            var (lastSuccess, recentRuns, recentSuccess) = await LiveReadEvaluator().ReadCollectionSignalsAsync(
                postgres, LiveServerId, DarlingSelfAlertEvaluator.ConsecutiveFailureThreshold, ct);

            Assert.NotNull(lastSuccess);
            Assert.Equal(DarlingSelfAlertEvaluator.ConsecutiveFailureThreshold, recentRuns);
            Assert.Equal(0, recentSuccess);
            Assert.True(DarlingSelfAlertEvaluator.IsCollectionStopped(
                lastSuccess, recentRuns, recentSuccess, DateTime.SpecifyKind(LiveClock.Now(), DateTimeKind.Utc), out _));

            /* Full path (#4757): the seeded 45-minute-old success and the stored failure streak are both
               pre-restart rows to an evaluator that has just started, so at startup it must stay silent: the
               staleness is judged from the service start (the later of the two), and the stored streak is
               not armed until the server has been seen online. Once it has, the streak fires. Real-time
               clock so the seeded rows read as stale in the store. */
            var h = new Harness { Now = DateTime.SpecifyKind(LiveClock.Now(), DateTimeKind.Utc) };
            var evaluator = h.Build();

            await evaluator.EvaluateStoreAlertsAsync(postgres, LiveServerId, Name, connected: true, ct);
            Assert.DoesNotContain(h.Deliverer.Outcomes, o => o.MetricName == "Collection Stopped");

            await evaluator.ApplyConnectionOutcomeAsync(LiveServerId, Name, online: true, error: null, ct); /* arm */
            h.Now += DarlingSelfAlertEvaluator.CollectionStoppedCheckInterval;
            await evaluator.EvaluateStoreAlertsAsync(postgres, LiveServerId, Name, connected: true, ct);
            Assert.Contains(h.Deliverer.Outcomes, o => o.MetricName == "Collection Stopped");

            /* A second evaluator that never sees the server online is the server that stays down across a
               restart: silent at the start, fired by the staleness arm once the window has passed since the
               start. Taken before the capture-down rows below, which add a fresh success. */
            var hDown = new Harness { Now = DateTime.SpecifyKind(LiveClock.Now(), DateTimeKind.Utc) };
            var downEvaluator = hDown.Build();

            await downEvaluator.EvaluateStoreAlertsAsync(postgres, LiveServerId, Name, connected: false, ct);
            Assert.DoesNotContain(hDown.Deliverer.Outcomes, o => o.MetricName == "Collection Stopped");

            hDown.Now = hDown.Now.AddMinutes(31);
            await downEvaluator.EvaluateStoreAlertsAsync(postgres, LiveServerId, Name, connected: false, ct);
            var stoppedByStaleness = Assert.Single(hDown.Deliverer.Outcomes, o => o.MetricName == "Collection Stopped");
            /* #5489: the text counts from the store's own last success (seeded 45 minutes ago) plus the 31
               minutes waited here, not from the service start. */
            Assert.StartsWith("No successful collection in 76 minutes", stoppedByStaleness.CurrentValue, StringComparison.Ordinal);

            /* Capture-down: latest deadlocks run is SESSION_MISSING, latest blocked_process_report is fine. */
            await InsertLogAsync(connection, ct, logId++, "blocked_process_report", utcNow.AddMinutes(-1), "SUCCESS");
            await InsertLogAsync(connection, ct, logId++, "deadlocks", utcNow.AddMinutes(-1), "SESSION_MISSING");

            var missing = await LiveReadEvaluator().ReadMissingCaptureSessionsAsync(postgres, LiveServerId, ct);
            Assert.Equal(new[] { "Deadlock" }, missing);

            await evaluator.EvaluateStoreAlertsAsync(postgres, LiveServerId, Name, connected: true, ct);
            Assert.Contains(h.Deliverer.Outcomes, o => o.MetricName == "Capture Down");

            bodySucceeded = true;
        }
        finally
        {
            /* Fresh connection + body-aware masking (#1794): this class showed the "Connection is not
               open" signature on a reused local store, and cleanup on the body's connection is exactly
               how that masks the real failure and strands the seeded rows. */
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await DeleteLiveRowsAsync(cleanup, cleanupCt);
            });
        }
    }

    /// <summary>
    /// #5735: a server whose only RECENT rows are <c>collection_cycle</c> skipped-slots rows still raises Collection
    /// Stopped. The signals read counts <c>SKIPPED</c> as a healthy no-op, so a skip row counted as a run would be the
    /// newest "success", reset the staleness clock and stand in for a collection that never happened: the late-collection
    /// record would mask the outage it records. The old success is 45 minutes old and a skip row lands every minute.
    /// </summary>
    [Fact]
    public async Task LiveStoreReads_SkipRowsAreNotRunsAndNeverMaskCollectionStopped()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live self-alert store reads.");

        var ct = Ct;
        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteLiveRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(connectionString!);
        var bodySucceeded = false;
        try
        {
            var utcNow = LiveClock.Now();
            long logId = 9_500_000;
            await InsertLogAsync(connection, ct, logId++, "wait_stats", utcNow.AddMinutes(-45), "SUCCESS");
            for (var i = 0; i < 12; i++)
            {
                await InsertLogAsync(connection, ct, logId++, CollectionCycleRow.CollectorName, utcNow.AddMinutes(-1 - i / 4.0), CollectionCycleRow.Status);
            }

            var (lastSuccess, recentRuns, recentSuccess) = await LiveReadEvaluator().ReadCollectionSignalsAsync(
                postgres, LiveServerId, DarlingSelfAlertEvaluator.ConsecutiveFailureThreshold, ct);

            /* The last success is the 45-minute-old collector run, not a skip row; the skip rows are not runs. */
            Assert.NotNull(lastSuccess);
            Assert.True(lastSuccess <= utcNow.AddMinutes(-44), $"last success was {lastSuccess:o}");
            Assert.Equal(1, recentRuns);
            Assert.Equal(1, recentSuccess);

            var hDown = new Harness { Now = DateTime.SpecifyKind(LiveClock.Now(), DateTimeKind.Utc) };
            var evaluator = hDown.Build();
            await evaluator.EvaluateStoreAlertsAsync(postgres, LiveServerId, Name, connected: false, ct);
            Assert.DoesNotContain(hDown.Deliverer.Outcomes, o => o.MetricName == "Collection Stopped");

            hDown.Now = hDown.Now.AddMinutes(31);
            await evaluator.EvaluateStoreAlertsAsync(postgres, LiveServerId, Name, connected: false, ct);
            var stopped = Assert.Single(hDown.Deliverer.Outcomes, o => o.MetricName == "Collection Stopped");
            Assert.StartsWith("No successful collection in 76 minutes", stopped.CurrentValue, StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await DeleteLiveRowsAsync(cleanup, cleanupCt);
            });
        }
    }

    /// <summary>
    /// #3496: the recent-N window reads newest-by-<c>collection_time</c> with <c>log_id</c> as the
    /// deterministic tiebreak within one collection instant — the ordering that lets TimescaleDB's
    /// ChunkAppend stop at the newest chunks instead of top-N-sorting a server's whole retention history
    /// (~389K rows to return ten, measured live). The order swap is semantics-identical because a server's
    /// id order and time order agree, and this arm pins BOTH halves of that claim against a real Postgres:
    /// the window is filled newest-instant-first (an older instant's rows never displace a newer one's),
    /// and within a tied instant the HIGHEST ids win. A revert to id-first ordering passes this test on any
    /// store small enough to test against — that quietness is exactly how the defect shipped — so the
    /// ordering itself is additionally pinned at the source by <see cref="CollectionSignalsChunkOrderTests"/>;
    /// this arm is the behavioral floor that makes a WRONG reordering (time-first without the tiebreak,
    /// or a descending/ascending mix-up) fail loudly.
    /// </summary>
    [Fact]
    public async Task LiveStoreReads_RecentWindow_IsNewestByTimeFirst_WithLogIdBreakingTies()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live self-alert store reads.");

        var ct = Ct;
        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteLiveRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(connectionString!);
        var bodySucceeded = false;
        try
        {
            var utcNow = LiveClock.Now();
            var older = utcNow.AddMinutes(-10);
            var newest = utcNow.AddMinutes(-1);

            /* An older instant of four SUCCESSes under a newer instant of six rows sharing ONE
               collection_time: three ERRORs on the LOW ids, three SUCCESSes on the HIGH ids. The id/time
               agreement invariant holds (ids rise with time), and the tie group is wider than the small
               window so the tiebreak decides which statuses are counted. */
            long logId = 9_100_000;
            for (int i = 0; i < 4; i++)
            {
                await InsertLogAsync(connection, ct, logId++, "wait_stats", older, "SUCCESS");
            }

            for (int i = 0; i < 3; i++)
            {
                await InsertLogAsync(connection, ct, logId++, "wait_stats", newest, "ERROR");
            }

            for (int i = 0; i < 3; i++)
            {
                await InsertLogAsync(connection, ct, logId++, "wait_stats", newest, "SUCCESS");
            }

            /* Window 3, inside the tied instant: log_id DESC must pick the three HIGHEST ids — all
               SUCCESS. A missing or ascending tiebreak lets the tied instant's ERRORs leak in. */
            var (_, tieRuns, tieSuccess) = await LiveReadEvaluator().ReadCollectionSignalsAsync(
                postgres, LiveServerId, 3, ct);
            Assert.Equal(3, tieRuns);
            Assert.Equal(3, tieSuccess);

            /* Window 8, across both instants: all six newest-instant rows (3 ERROR + 3 SUCCESS) fill the
               window before ANY older row — time-first — leaving room for exactly two of the older
               SUCCESSes. 5 = 3 + 2 is only reachable by that fill order. */
            var (lastSuccess, spanRuns, spanSuccess) = await LiveReadEvaluator().ReadCollectionSignalsAsync(
                postgres, LiveServerId, 8, ct);
            Assert.Equal(8, spanRuns);
            Assert.Equal(5, spanSuccess);

            /* The MAX arm — the statement's measured 0.097 ms control, deliberately untouched by #3496 —
               still answers the newest qualifying instant. */
            Assert.NotNull(lastSuccess);
            Assert.Equal(newest, DateTime.SpecifyKind(lastSuccess!.Value, DateTimeKind.Unspecified), TimeSpan.FromSeconds(1));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await DeleteLiveRowsAsync(cleanup, cleanupCt);
            });
        }
    }

    /// <summary>
    /// EXECUTES both Availability Group reads against a real Postgres (#991). This exists because the two
    /// grains were briefly read as two statements over a SINGLE command to save a round trip, and that is
    /// rejected by PostgreSQL: Npgsql only splits multi-statement text into a batch when it parses the SQL for
    /// NAMED placeholders, so with the positional ($1) parameters these reads use it sends one
    /// extended-protocol Parse and the server answers "cannot insert multiple commands into a prepared
    /// statement". Every AG path is failure-isolated, so that defect did not crash anything — it would have
    /// logged one error per server per sweep with the whole alert family silently dead. No unit test can catch
    /// that shape; only running the SQL can. Also pins the freshness signal, the newest-snapshot filter, and
    /// the NULL-identity drop.
    /// </summary>
    [Fact]
    public async Task LiveStoreReads_ExecuteBothAgQueries_AndReturnTheNewestSnapshot()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live AG store reads.");

        var ct = Ct;
        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteLiveAgRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(connectionString!);
        var bodySucceeded = false;
        try
        {
            var utcNow = LiveClock.Now();
            var older = utcNow.AddMinutes(-5);

            /* An older snapshot that must be filtered out by the MAX(collection_time) predicate, a current one
               that must come back, and a current row with a NULL identity column that must be dropped. */
            await InsertAgReplicaAsync(connection, ct, older, "AG1", "NODE1", "PRIMARY", "CONNECTED");
            await InsertAgReplicaAsync(connection, ct, utcNow, "AG1", "NODE1", "SECONDARY", "CONNECTED");
            await InsertAgReplicaAsync(connection, ct, utcNow, "AG1", "NODE2", "PRIMARY", "DISCONNECTED", GroupA);
            await InsertAgReplicaAsync(connection, ct, utcNow, null, "NODE3", "SECONDARY", "CONNECTED");

            var (replicaTime, replicas) =
                await LiveReadEvaluator().ReadLatestAgReplicaStatesAsync(postgres, LiveServerId, ct);

            Assert.NotNull(replicaTime);
            Assert.Equal(2, replicas.Count);                       /* the un-keyable NULL row is dropped */
            Assert.DoesNotContain(replicas, r => r.RoleDesc == "PRIMARY" && r.ReplicaServerName == "NODE1");
            Assert.Contains(replicas, r => r.ReplicaServerName == "NODE2" && r.ConnectedStateDesc == "DISCONNECTED");
            Assert.Equal(GroupA, Assert.Single(replicas, r => r.ReplicaServerName == "NODE2").GroupId);

            await InsertAgDatabaseAsync(connection, ct, older, "AG1", "Sales", "NODE2", 10, 10, false, null);
            await InsertAgDatabaseAsync(connection, ct, utcNow, "AG1", "Sales", "NODE2", 900, 4096, false, null, GroupA);
            await InsertAgDatabaseAsync(connection, ct, utcNow, "AG1", "Orders", "NODE2", null, null, true, "SUSPEND_FROM_USER");

            var (databaseTime, databases) =
                await LiveReadEvaluator().ReadLatestAgDatabaseReplicaStatesAsync(postgres, LiveServerId, ct);

            Assert.NotNull(databaseTime);
            Assert.Equal(2, databases.Count);
            var sales = Assert.Single(databases, d => d.DatabaseName == "Sales");
            Assert.Equal(900, sales.SecondaryLagSeconds);
            Assert.Equal(4096, sales.RedoQueueSizeKb);
            Assert.Equal(GroupA, sales.GroupId);
            var orders = Assert.Single(databases, d => d.DatabaseName == "Orders");
            Assert.True(orders.IsSuspended);
            Assert.Null(orders.SecondaryLagSeconds);
            Assert.Equal("SUSPEND_FROM_USER", orders.SuspendReasonDesc);

            /* End to end through the sweep entry point, against rows that are genuinely fresh: the disconnect
               and the suspend are first sightings (silent baselines), and the 900-second lag is past the
               300-second default, so exactly one alert lands. */
            var h = new Harness { Now = DateTime.SpecifyKind(LiveClock.Now(), DateTimeKind.Utc) };
            var evaluator = h.Build();
            await evaluator.EvaluateStoreAlertsAsync(postgres, LiveServerId, Name, connected: true, ct);

            Assert.Contains(h.Deliverer.Outcomes, o => o.MetricName == "AG Sync Fell Behind");
            Assert.DoesNotContain(h.Deliverer.Outcomes, o => o.MetricName == "AG Replica Disconnected");

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await DeleteLiveAgRowsAsync(cleanup, cleanupCt);
                await DeleteLiveRowsAsync(cleanup, cleanupCt);
            });
        }
    }

    private static async Task InsertAgReplicaAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime time,
        string? agName, string replicaServerName, string roleDesc, string connectedStateDesc, string? groupId = null)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO ag_replica_states (collection_id, collection_time, server_id, server_name, ag_name,
    replica_server_name, role_desc, operational_state_desc, connected_state_desc, recovery_health_desc,
    synchronization_health_desc, availability_mode_desc, failover_mode_desc, endpoint_url, group_id)
VALUES (0, $1, $2, $3, $4, $5, $6, 'ONLINE', $7, 'ONLINE', 'HEALTHY', 'SYNCHRONOUS_COMMIT', 'AUTOMATIC', NULL, $8)", connection);
        command.Parameters.AddWithValue(time);
        command.Parameters.AddWithValue(LiveServerId);
        command.Parameters.AddWithValue(Name);
        command.Parameters.AddWithValue((object?)agName ?? DBNull.Value);
        command.Parameters.AddWithValue(replicaServerName);
        command.Parameters.AddWithValue(roleDesc);
        command.Parameters.AddWithValue(connectedStateDesc);
        command.Parameters.AddWithValue((object?)groupId ?? DBNull.Value);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task InsertAgDatabaseAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime time,
        string agName, string databaseName, string replicaServerName,
        long? secondaryLagSeconds, long? redoQueueSize, bool isSuspended, string? suspendReason, string? groupId = null)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO ag_database_replica_states (collection_id, collection_time, server_id, server_name, ag_name,
    database_name, replica_server_name, is_local, synchronization_state_desc, last_hardened_lsn,
    last_commit_lsn, log_send_queue_size, redo_queue_size, log_send_rate, redo_rate, is_suspended,
    suspend_reason_desc, availability_mode_desc, secondary_lag_seconds, group_id)
VALUES (0, $1, $2, $3, $4, $5, $6, FALSE, 'SYNCHRONIZING', NULL, NULL, 0, $7, 0, 0, $8, $9,
    'SYNCHRONOUS_COMMIT', $10, $11)", connection);
        command.Parameters.AddWithValue(time);
        command.Parameters.AddWithValue(LiveServerId);
        command.Parameters.AddWithValue(Name);
        command.Parameters.AddWithValue(agName);
        command.Parameters.AddWithValue(databaseName);
        command.Parameters.AddWithValue(replicaServerName);
        command.Parameters.AddWithValue((object?)redoQueueSize ?? DBNull.Value);
        command.Parameters.AddWithValue(isSuspended);
        command.Parameters.AddWithValue((object?)suspendReason ?? DBNull.Value);
        command.Parameters.AddWithValue((object?)secondaryLagSeconds ?? DBNull.Value);
        command.Parameters.AddWithValue((object?)groupId ?? DBNull.Value);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>One command per statement, for the same reason the reads under test are: multi-statement text
    /// is a trap worth not re-laying even in cleanup.</summary>
    private static async Task DeleteLiveAgRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var id = LiveServerId.ToString(CultureInfo.InvariantCulture);
        foreach (var table in new[] { "ag_replica_states", "ag_database_replica_states" })
        {
            using var cleanup = new NpgsqlCommand($"DELETE FROM {table} WHERE server_id = {id}", connection);
            await cleanup.ExecuteNonQueryAsync(ct);
        }
    }

    /* #14705: the alert's limit is in minutes, so a server with a known success is asked about once a minute. */
    [Fact]
    public async Task CollectionStopped_AsksTheStoreOnceAMinutePerServer_AndEveryPassUntilAServerHasASuccess()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live self-alert store reads.");

        var ct = Ct;
        const string source = "collection-stopped-14705";
        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteLiveRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(
            new NpgsqlConnectionStringBuilder(connectionString) { ApplicationName = source }.ConnectionString);
        using var reads = new StatementCount(source, "AS last_success");
        var bodySucceeded = false;
        try
        {
            var h = new Harness { Now = DateTime.SpecifyKind(LiveClock.Now(), DateTimeKind.Utc) };
            var evaluator = h.Build();
            async Task<int> PassAfterAsync(int seconds)
            {
                h.Now = h.Now.AddSeconds(seconds);
                var before = reads.Value;
                await evaluator.EvaluateStoreAlertsAsync(postgres, LiveServerId, Name, connected: false, ct);
                return reads.Value - before;
            }

            /* No success on record yet: every pass asks. */
            Assert.Equal(1, await PassAfterAsync(0));
            Assert.Equal(1, await PassAfterAsync(25));

            await InsertLogAsync(connection, ct, 9_700_000, "wait_stats", LiveClock.Now().AddMinutes(-1), "SUCCESS");
            Assert.Equal(1, await PassAfterAsync(25));
            Assert.Equal(0, await PassAfterAsync(25));
            Assert.Equal(0, await PassAfterAsync(25));
            Assert.Equal(1, await PassAfterAsync(25));

            /* A server removed and added again is a server with no check yet. */
            evaluator.Forget(LiveServerId);
            Assert.Equal(1, await PassAfterAsync(1));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await DeleteLiveRowsAsync(cleanup, cleanupCt);
            });
        }
    }

    private static async Task InsertLogAsync(
        NpgsqlConnection connection, CancellationToken ct, long logId, string collector, DateTime time, string status)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms)
VALUES ($1, $2, $3, $4, $5, 0, $6, NULL, 0, 0, 0)", connection);
        command.Parameters.AddWithValue(logId);
        command.Parameters.AddWithValue(LiveServerId);
        command.Parameters.AddWithValue(Name);
        command.Parameters.AddWithValue(collector);
        command.Parameters.AddWithValue(time);
        command.Parameters.AddWithValue(status);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task DeleteLiveRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM collection_log WHERE server_id = {LiveServerId.ToString(CultureInfo.InvariantCulture)};", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }

    /* ---------------- #1681: firings are logged, not just recoveries ---------------- */

    /// <summary>
    /// RecordResolutionAsync has always logged at Information, so the service log showed "... Recovered" with
    /// nothing preceding it - a spontaneous recovery from a condition that never appeared, which is worse than
    /// logging neither half. Every self-alert fired silently through the same path: compression stuck, disk
    /// pressure, capture-down, agent-not-running, collection-health.
    /// </summary>
    [Fact]
    public async Task CompressionStuck_Firing_IsLoggedAtWarning()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyPolicyJobsStuckAsync(Stuck(1001), new RearmRecorder().Delegate, Ct);

        var warnings = h.Log.Entries
            .Where(x => x.Level == Microsoft.Extensions.Logging.LogLevel.Warning)
            .ToList();

        Assert.NotEmpty(warnings);
        Assert.Contains(warnings, x => x.Message.Contains("Compression Job Stuck", StringComparison.Ordinal));
    }

    /// <summary>
    /// A muted alert still logs, flagged. Muting suppresses the notification CHANNELS, not the operator's ability
    /// to find the event afterwards - suppressing both would make a muted condition invisible everywhere at once.
    /// </summary>
    [Fact]
    public async Task CompressionStuck_Firing_IsLoggedEvenWhenMuted()
    {
        var h = new Harness { Muted = true };
        var e = h.Build();

        await e.ApplyPolicyJobsStuckAsync(Stuck(1001), new RearmRecorder().Delegate, Ct);

        var warnings = h.Log.Entries
            .Where(x => x.Level == Microsoft.Extensions.Logging.LogLevel.Warning)
            .ToList();

        Assert.Contains(warnings, x => x.Message.Contains("[muted]", StringComparison.Ordinal));
    }

    /// <summary>
    /// #10047: "Server Restored" is a recovery, fired with no severity. It was logged as
    /// "ALERT TRIGGERED [Warning]" at Warning level, so a first start whose login began to work wrote a Warning
    /// (and a Windows event log entry, and a count in the start's warning total) for a clear.
    /// </summary>
    [Fact]
    public async Task ServerRestored_Firing_IsLoggedAsResolvedAtInformation_NotAsAWarning()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: true, error: null, Ct);   /* baseline */
        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: false, error: "boom", Ct); /* lost */
        h.Log.Entries.Clear();

        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: true, error: null, Ct);   /* restored */

        var line = Assert.Single(h.Log.Entries);
        Assert.Equal(Microsoft.Extensions.Logging.LogLevel.Information, line.Level);
        Assert.StartsWith("ALERT RESOLVED Server Restored on " + Name, line.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(h.Log.Entries, x => x.Level == Microsoft.Extensions.Logging.LogLevel.Warning);

        /* Delivery is untouched: the recovery still reaches the channels once. */
        Assert.Equal("Server Restored", h.Deliverer.Outcomes[^1].MetricName);
    }

    /// <summary>
    /// #10047: the recovery rule must not soften a real fault. "Server Unreachable" is still a TRIGGERED line at Warning.
    /// </summary>
    [Fact]
    public async Task ServerUnreachable_Firing_IsStillLoggedAsTriggeredAtWarning()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: true, error: null, Ct);   /* baseline */
        await e.ApplyConnectionOutcomeAsync(ServerId, Name, online: false, error: "boom", Ct); /* lost */

        var line = Assert.Single(h.Log.Entries);
        Assert.Equal(Microsoft.Extensions.Logging.LogLevel.Warning, line.Level);
        Assert.StartsWith("ALERT TRIGGERED [Critical] Server Unreachable on " + Name, line.Message, StringComparison.Ordinal);
    }

    /* ---------------- #2813 Retention Held ---------------- */

    /* The production shape this comes from: query_store_stats held 18 days under a 4-day policy across 19
       chunks — 4.52x its horizon, held for 16 days, and invisible in every stored metric because a paused
       job is not a failing one. Defaults reproduce that reading; each test varies the one axis it names. */
    private static RetentionHoldReading HeldPolicy(
        long id = 1072, bool armed = false, long spanSeconds = 1_561_449, long? horizonSeconds = 345_600,
        long chunks = 19, string hypertable = "query_store_stats", string dropAfter = "4 days") =>
        new(id, hypertable, armed, dropAfter, chunks, spanSeconds, horizonSeconds);

    [Fact]
    public async Task RetentionHeld_HeldPastTheWarnRatio_Fires()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyRetentionHoldsAsync(new[] { HeldPolicy() }, Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(DarlingSelfAlertEvaluator.RetentionHoldMetric, fired.MetricName);
        Assert.Equal("retentionhold:1072", fired.ServerKey);  /* prefixed so it never parses as a server_id */
        Assert.Contains("held at 4.5x", fired.ShortMessage, StringComparison.Ordinal);
    }

    /// <summary>
    /// #3297 made the detail name WHEN the policy arms; #3812 changed the answer, and this pin moved with it.
    ///
    /// <para>The #3297 wording was true and load-bearing: <c>TimescaleSupport.EnsureRetentionPoliciesAsync</c>
    /// had exactly one call site, the service start path, so a held policy armed on the next service START
    /// and not when coverage caught up — an operator who ran the backfill and skipped the restart watched the
    /// hourly Critical keep firing and concluded the backfill had failed (#3296). The pin therefore demanded
    /// "RESTART" and "STARTUP" in the detail. #3812 put the same sweep on the running service's hourly
    /// maintenance tick, which makes that sentence a LIE in the other direction: an operator told the restart
    /// is "not optional" restarts a service that would have released the hold within the hour on its own.
    /// So the detail now names the hourly re-evaluation as the mechanism, the restart as optional ("only if
    /// you want it armed immediately"), and the hourly <c>Retention re-evaluation:</c> log line as the
    /// confirmation — and this pin holds each of those, plus the ABSENCE of the two phrases that made the
    /// restart mandatory, so the old sentence cannot come back by a merge. Pinned here rather than only in
    /// <c>docs/retention-hold-runbook.md</c> for the #3297 reason: the alert is what an operator sees first.</para>
    /// </summary>
    [Fact]
    public async Task RetentionHeld_TheDetail_NamesTheHourlyReEvaluation_AndMakesTheRestartOptional()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyRetentionHoldsAsync(new[] { HeldPolicy() }, Ct);

        var detail = Assert.Single(h.Deliverer.Outcomes).DetailText!;
        Assert.Contains("--backfill-rollups", detail, StringComparison.Ordinal);

        /* The mechanism, by cadence and by issue, and the confirmation line an operator can grep for. */
        Assert.Contains("hourly maintenance tick", detail, StringComparison.Ordinal);
        Assert.Contains("'Retention re-evaluation:'", detail, StringComparison.Ordinal);

        /* The restart is OPTIONAL now, and said to be. The two #3297 phrases that made it mandatory must be
           gone: "then RESTART" was the instruction, "not optional" was its justification. */
        Assert.Contains("only if you want it armed immediately", detail, StringComparison.Ordinal);
        Assert.DoesNotContain("then RESTART", detail, StringComparison.Ordinal);
        Assert.DoesNotContain("not optional", detail, StringComparison.Ordinal);
        Assert.DoesNotContain("start path and nowhere else", detail, StringComparison.Ordinal);

        /* The one-tick lag on the resolution edge is stated rather than left for the operator to discover: the
           Retention Held read rides the compression check that runs BEFORE the re-evaluation on the same tick. */
        Assert.Contains("resolves on the tick after the one that arms it", detail, StringComparison.Ordinal);

        /* And the do-not-arm warning it must never displace — now with the hourly consequence attached. */
        Assert.Contains("Do NOT", detail, StringComparison.Ordinal);
        Assert.Contains("re-holds a hand-armed policy", detail, StringComparison.Ordinal);
    }

    [Fact]
    public async Task RetentionHeld_TheProductionIncident_ReadsCritical()
    {
        var h = new Harness();
        var e = h.Build();

        /* 4.52x — the real reading. It must land CRITICAL, not Warning: at four times its intended depth the
           tier is the dominant and still-compounding contributor to store size. */
        await e.ApplyRetentionHoldsAsync(new[] { HeldPolicy() }, Ct);

        Assert.Equal(AlertSeverityLevel.Critical, Assert.Single(h.Deliverer.Outcomes).Severity);
    }

    [Fact]
    public async Task RetentionHeld_ArmedPolicy_StaysSilentEvenWhenTheTierIsDeep()
    {
        var h = new Harness();
        var e = h.Build();

        /* The SAME 4.52x depth, but armed. Over-horizon alone is not the signal — retention drops whole
           chunks and a tier can legitimately sit past its horizon while purging normally. */
        await e.ApplyRetentionHoldsAsync(new[] { HeldPolicy(armed: true) }, Ct);

        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);
    }

    [Fact]
    public async Task RetentionHeld_FreshlyCreatedPausedPolicy_StaysSilent()
    {
        var h = new Harness();
        var e = h.Build();

        /* EnsureRetentionPoliciesAsync creates EVERY policy paused — there is no window in which TimescaleDB
           would not run a new policy's first check immediately. So held-alone must never fire, or every fresh
           store alerts on every start. One hour of history under a 4-day horizon is 0.01x. */
        await e.ApplyRetentionHoldsAsync(new[] { HeldPolicy(spanSeconds: 3_600) }, Ct);

        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task RetentionHeld_WholeChunkGranularity_StaysSilent()
    {
        var h = new Harness();
        var e = h.Build();

        /* Retention drops whole CHUNKS, so a 4-day policy with 1-day chunks legitimately holds ~5 days
           (1.25x) while working perfectly. The warn ratio sits clear of that floor with margin. */
        await e.ApplyRetentionHoldsAsync(new[] { HeldPolicy(spanSeconds: 5 * 86_400) }, Ct);

        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task RetentionHeld_WithNoMeasurableRatio_StaysSilent()
    {
        var h = new Harness();
        var e = h.Build();

        /* No chunks yet, and no readable horizon. Unmeasured is not innocent, but it is not evidence either
           — the agent-status discipline: no signal, no alert, and no touching the standing state. */
        await e.ApplyRetentionHoldsAsync(
            new[] { HeldPolicy(id: 1, spanSeconds: 0, chunks: 0), HeldPolicy(id: 2, horizonSeconds: null) }, Ct);

        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task RetentionHeld_WhenThePolicyArms_RecordsOneResolution()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyRetentionHoldsAsync(new[] { HeldPolicy() }, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        /* The backfill landed and the gate released it. */
        await e.ApplyRetentionHoldsAsync(new[] { HeldPolicy(armed: true) }, Ct);

        var resolution = Assert.Single(h.History.Records);
        Assert.Equal("Retention Hold Cleared", resolution.MetricName);
        Assert.Contains("armed again", resolution.DetailText!, StringComparison.Ordinal);
    }

    [Fact]
    public async Task RetentionHeld_QuietStore_WritesNoResolutionRows()
    {
        var h = new Harness();
        var e = h.Build();

        /* Nothing was ever standing, so clearing must be a no-op. Otherwise every hourly sweep on a healthy
           store writes a resolution row for every armed policy. */
        await e.ApplyRetentionHoldsAsync(new[] { HeldPolicy(armed: true), HeldPolicy(id: 1073, armed: true) }, Ct);

        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);
    }

    [Fact]
    public void RetentionHeld_TheWarnRatioClearsChunkGranularityAndCatchesTheIncident()
    {
        /* Both bounds asserted, not just described. Below: whole-chunk granularity plus the retention job's
           own schedule lag reaches 1.4x MEASURED on a healthy production store under 4-day horizons — two
           relations holding 5.7 days against 4. The bound is that MEASUREMENT and not the ~1.25x the
           horizon-plus-one-chunk arithmetic predicts, which understates the margin the shipped ratio has
           to clear (#3297). Above: the motivating incident sat at 4.52x and must reach CRITICAL. */
        Assert.True(DarlingSelfAlertEvaluator.RetentionHoldWarnRatio > 1.4);
        Assert.True(DarlingSelfAlertEvaluator.RetentionHoldCriticalRatio > DarlingSelfAlertEvaluator.RetentionHoldWarnRatio);
        Assert.True(4.52 >= DarlingSelfAlertEvaluator.RetentionHoldCriticalRatio);
    }

    /// <summary>
    /// #3297: the tiers come from the STORE, so a tuned pair changes what fires — which is the whole rung,
    /// and the one property that a store-backed knob can lack while looking complete. A bare constant left
    /// in the decision would keep firing at the shipped 2.0x while <c>get_alert_settings</c> reported the
    /// store's value, and no test over an UNTUNED store could tell the two apart, because there the shipped
    /// default and the stored value agree.
    ///
    /// <para>So this drives the seam to a value the shipped constant would judge differently, in both
    /// directions: a raised warn ratio must SILENCE a reading the default fires on, and a lowered one must
    /// not be reachable at all (the clamp's floor is the default) — so the second case is the critical tier
    /// instead, raised past a reading the default grades Critical.</para>
    /// </summary>
    [Fact]
    public async Task RetentionHeld_TheTiersComeFromTheStore_NotTheShippedConstants()
    {
        /* The motivating reading, 4.52x: Critical on the shipped pair. */
        var shipped = new Harness();
        await shipped.Build().ApplyRetentionHoldsAsync(new[] { HeldPolicy() }, Ct);
        Assert.Equal(AlertSeverityLevel.Critical, Assert.Single(shipped.Deliverer.Outcomes).Severity);

        /* Same reading, warn raised past it: nothing fires, and nothing is standing to resolve either. */
        var quiet = new Harness { RetentionHoldWarnRatio = 5.0, RetentionHoldCriticalRatio = 10.0 };
        await quiet.Build().ApplyRetentionHoldsAsync(new[] { HeldPolicy() }, Ct);
        Assert.Empty(quiet.Deliverer.Outcomes);
        Assert.Empty(quiet.History.Records);

        /* Same reading, critical raised past it but warn left under: it fires as a WARNING. The severity is
           the assertion — a fire proves the warn seam is read, and the grade proves the critical one is. */
        var graded = new Harness { RetentionHoldCriticalRatio = 9.0 };
        await graded.Build().ApplyRetentionHoldsAsync(new[] { HeldPolicy() }, Ct);
        var warned = Assert.Single(graded.Deliverer.Outcomes);
        Assert.Equal(AlertSeverityLevel.Warning, warned.Severity);
    }

    /// <summary>
    /// #3297: the threshold the alert STATES is the configured one, in both the fire and the resolution.
    ///
    /// <para>Separate from the decision test above because it fails differently and would be the last thing
    /// caught: a decision reading the seam while the message read the constant produces an alert that fires
    /// correctly and tells the operator a threshold nobody set. On the resolution side it is worse —
    /// "back under 2.0x" on a store configured at 3.0x asserts a recovery against a line the tier has not
    /// crossed.</para>
    /// </summary>
    [Fact]
    public async Task RetentionHeld_StatesTheConfiguredThreshold_InTheFireAndTheResolution()
    {
        var h = new Harness { RetentionHoldWarnRatio = 3.0, RetentionHoldCriticalRatio = 9.0 };
        var e = h.Build();

        await e.ApplyRetentionHoldsAsync(new[] { HeldPolicy() }, Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        /* Equality rather than an absence check: "the text is 3.0x" already forbids the shipped 2.0x, where
           a DoesNotContain beside it could not fail without this line failing first. */
        Assert.Equal("3.0x", fired.ThresholdValue);
        Assert.Equal(3.0, fired.NumericThresholdValue);

        /* Now the tier comes back under the CONFIGURED ratio — 2.5x, which is over the shipped 2.0x, so a
           constant in the decision would refuse to resolve at all and a constant in the MESSAGE would name
           the wrong line. 2.5x of a 4-day horizon is 864,000 seconds. */
        h.Deliverer.Outcomes.Clear();
        await e.ApplyRetentionHoldsAsync(new[] { HeldPolicy(spanSeconds: 864_000) }, Ct);

        var resolved = Assert.Single(h.History.Records, r => r.MetricName == "Retention Hold Cleared");
        Assert.Contains("back under 3.0x", resolved.DetailText!, StringComparison.Ordinal);
        Assert.DoesNotContain("back under 2.0x", resolved.DetailText!, StringComparison.Ordinal);
    }

    /// <summary>
    /// #3297: a critical tier set BELOW the warning tier makes every fire Critical, with no Warning tier —
    /// and that is the behaviour rather than a state to correct.
    ///
    /// <para>Pinned because the obvious "fix" is a <c>GREATEST</c> or a <c>Math.Max</c> on read, and that
    /// would accept the operator's value and then use a different one, which is the failure the MCP
    /// bound-equals-clamp parity exists to prevent — the setting reads back as what they set and behaves as
    /// something else. Firing is gated on warn and severity on critical, so the degenerate pair already has
    /// one coherent reading, which is also what setting it that way asks for.</para>
    /// </summary>
    [Fact]
    public async Task RetentionHeld_ACriticalTierBelowTheWarningTier_MakesEveryFireCritical()
    {
        var h = new Harness { RetentionHoldWarnRatio = 4.0, RetentionHoldCriticalRatio = 2.0 };
        var e = h.Build();

        /* Under the WARNING tier despite being over the critical one: nothing fires, because warn is what
           gates firing. */
        await e.ApplyRetentionHoldsAsync(new[] { HeldPolicy(spanSeconds: 1_036_800) }, Ct);   /* 3.0x */
        Assert.Empty(h.Deliverer.Outcomes);

        /* Over the warning tier: fires, and Critical rather than Warning. */
        await e.ApplyRetentionHoldsAsync(new[] { HeldPolicy() }, Ct);                          /* 4.52x */
        Assert.Equal(AlertSeverityLevel.Critical, Assert.Single(h.Deliverer.Outcomes).Severity);
    }

    /// <summary>
    /// #3297: an evaluator built with the seams UNSUPPLIED behaves like a store at the shipped defaults.
    /// Otherwise the constructor fallbacks are a code path no test reaches, which is the shape a stale
    /// literal survives in (#3060's finding, applied to the seams this issue added).
    /// </summary>
    [Fact]
    public async Task RetentionHeld_UnwiredSeams_JudgeOnTheShippedDefaults()
    {
        var h = new Harness { WireRetentionHoldKnobs = false, RetentionHoldWarnRatio = 99.0 };
        var e = h.Build();

        /* The harness value would silence this reading; the fallback must fire it, and grade it Critical on
           the shipped 4.0x. */
        await e.ApplyRetentionHoldsAsync(new[] { HeldPolicy() }, Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(AlertSeverityLevel.Critical, fired.Severity);

        /* Both thresholds the fire reports, derived from the shipped constants rather than written as
           "2.0x"/"4.0x" — a literal here would agree with the old value after a moved default, which is the
           one thing this pin exists to catch. The numeric slot carries the tier that GRADED it (critical,
           at 4.52x) and the text slot always carries the warn line, so the two together cover both seams. */
        Assert.Equal(TimescaleSupport.RetentionHoldCriticalRatioDefault, fired.NumericThresholdValue);
        Assert.Equal(
            TimescaleSupport.RetentionHoldWarnRatioDefault.ToString("0.0", CultureInfo.InvariantCulture) + "x",
            fired.ThresholdValue);
    }

    [Fact]
    public void RetentionHoldReadSql_IsScopedToThisProductsOwnRetentionPolicies()
    {
        /* Review catch, and it is a CORRECTNESS pin rather than a tidiness one. This reading feeds an alert
           that asserts the rollup-coverage gate is the cause and tells the reader NOT to arm the policy by
           hand. For a retention policy this product never created - one an operator paused deliberately on
           their own hypertable in the same instance - that attribution is false and the advice is wrong.
           The mutating siblings scope the same way; verified red by removing the predicate, which let a
           third-party paused policy through. */
        Assert.Contains("j.proc_name = 'policy_retention'", TimescaleSupport.RetentionHoldReadSql, StringComparison.Ordinal);
        Assert.Contains("j.hypertable_schema = 'collect'", TimescaleSupport.RetentionHoldReadSql, StringComparison.Ordinal);

        /* The span must be normalized, not read raw: chunks.range_start is declared timestamptz even for the
           naive-timestamp partitioning column every collector table uses. Proven session-independent under
           UTC, UTC+14 and UTC-7. */
        Assert.Contains("AT TIME ZONE 'UTC'", TimescaleSupport.RetentionHoldReadSql, StringComparison.Ordinal);

        /* Catalog metadata only - never a scan of a multi-hundred-GB hypertable. */
        Assert.Contains("timescaledb_information.chunks", TimescaleSupport.RetentionHoldReadSql, StringComparison.Ordinal);
    }

    [Fact]
    public void RetentionHoldRead_UsesASteadyStateDeadlineNotTheBulkSetupBudget()
    {
        /* Review catch. SetupTimeoutSeconds (300s) is documented for one-time BULK SETUP; this read runs
           hourly, sequentially in a sweep tick shared with three sibling checks, so reusing that budget
           would let one stalled catalog read stall the tick for five minutes - the exact shape #2810 and
           #2871 removed from the analysis pass in this same release. */
        Assert.Equal(30, TimescaleSupport.JobCatalogReadTimeoutSeconds);
        Assert.True(TimescaleSupport.JobCatalogReadTimeoutSeconds < 300);  /* the SetupTimeoutSeconds bulk-setup budget */
    }

    [Fact]
    public void RetentionHoldReading_RatioIsNullRatherThanZeroWhenUnmeasurable()
    {
        /* A ratio over an unmeasurable denominator is not a number. Returning 0 would read as "perfectly
           retained", which is the false-reassurance shape this whole issue is about. */
        Assert.Null(new RetentionHoldReading(1, "t", false, "4 days", 0, null, 345_600).OverHorizonRatio);
        Assert.Null(new RetentionHoldReading(1, "t", false, "", 19, 1_561_449, null).OverHorizonRatio);
        Assert.Null(new RetentionHoldReading(1, "t", false, "0", 19, 1_561_449, 0).OverHorizonRatio);
        Assert.Equal(4.52, new RetentionHoldReading(1, "t", false, "4 days", 19, 1_561_449, 345_600).OverHorizonRatio!.Value, 2);
    }

    /* ---------------- #4299 Raw Purge Over Horizon ---------------- */

    private static RawPurgeOverHorizonReading RawReading(
        long jobId = 2001, string hypertable = "query_stats", string dropAfter = "4 days",
        double? ratio = 4.5, RawLastPurgeRecord? lastPurge = null, bool lastPurgeReadFailed = false) =>
        new(jobId, hypertable, dropAfter, ratio,
            lastPurgeReadFailed ? null : lastPurge ?? new RawLastPurgeRecord(DateTime.UtcNow, "hole", null, null),
            lastPurgeReadFailed);

    [Fact]
    public async Task RawPurgeOverHorizon_OverHorizonWithAHole_Fires_AndSaysAHole()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyRawPurgeOverHorizonAsync(new[] { RawReading() }, Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(DarlingSelfAlertEvaluator.RawPurgeOverHorizonMetric, fired.MetricName);
        Assert.Contains("a hole was found in the range", fired.DetailText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task RawPurgeOverHorizon_UnderHorizon_DoesNotFire()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyRawPurgeOverHorizonAsync(new[] { RawReading(ratio: 0.5) }, Ct);

        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task RawPurgeOverHorizon_LastOutcomeRan_DoesNotFire()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyRawPurgeOverHorizonAsync(
            new[] { RawReading(lastPurge: new RawLastPurgeRecord(DateTime.UtcNow, "ran", null, 1_234)) }, Ct);

        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task RawPurgeOverHorizon_FiredThenRanAndUnder_Resolves()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyRawPurgeOverHorizonAsync(new[] { RawReading() }, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        await e.ApplyRawPurgeOverHorizonAsync(
            new[] { RawReading(ratio: 0.5, lastPurge: new RawLastPurgeRecord(DateTime.UtcNow, "ran", null, 1_234)) },
            Ct);

        var resolved = Assert.Single(h.History.Records);
        Assert.Equal(DarlingSelfAlertEvaluator.RawPurgeOverHorizonClearedMetric, resolved.MetricName);
    }

    [Fact]
    public async Task ComposeHoursStuck_TwoHours_ReadInThePlural()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyComposeHoursStuckAsync(new[]
        {
            ComposeFailure(2, inBackoff: true),
            ComposeFailure(3, inBackoff: true) with { Hour = new DateTime(2026, 10, 15, 9, 0, 0) },
        }, Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("2 hours", fired.CurrentValue);
        Assert.Contains("2 hours of the Query Store compose rollup", fired.DetailText, StringComparison.Ordinal);
        Assert.Contains("and are now retried once a day", fired.DetailText, StringComparison.Ordinal);
        Assert.StartsWith("2 Query Store compose hours retried once a day", fired.ShortMessage, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ComposeHoursStuck_OneHourWithOneFailure_ReadsInTheSingular()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyComposeHoursStuckAsync(new[] { ComposeFailure(1, inBackoff: true) }, Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("1 hour", fired.CurrentValue);
        Assert.Contains("and is now retried once a day", fired.DetailText, StringComparison.Ordinal);
        Assert.Contains("2026-10-07 15:00 UTC: 1 failure, last reason", fired.DetailText, StringComparison.Ordinal);
        Assert.StartsWith("1 Query Store compose hour retried once a day", fired.ShortMessage, StringComparison.Ordinal);
    }

    [Fact]
    public async Task PolicyJobFailing_OneNewFailure_ReadsInTheSingular()
    {
        var h = new Harness();
        var e = h.Build();
        var rearm = new RearmRecorder();

        StorePolicyJobHealth Pass(long failures) => new(
            Array.Empty<StuckPolicyJob>(),
            new[]
            {
                new PolicyJobRunReading(
                    7001, TimescaleSupport.StorePolicyJobFamily.Refresh, "wait_stats_hourly", false, "Failed", failures),
            });

        await e.ApplyPolicyJobsStuckAsync(Pass(12), rearm.Delegate, Ct);
        h.Now = h.Now.AddHours(1);
        await e.ApplyPolicyJobsStuckAsync(Pass(13), rearm.Delegate, Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Contains("1 new failure, 13 total", fired.CurrentValue, StringComparison.Ordinal);
        Assert.Contains("failed 1 more time since the last sample", fired.ShortMessage, StringComparison.Ordinal);
    }

    private static QueryStoreComposeStamp.HourFailure ComposeFailure(int failures, bool inBackoff) =>
        new(new DateTime(2026, 10, 7, 15, 0, 0), failures, "57014", "canceling statement due to statement timeout", 240,
            new DateTime(2026, 10, 15, 14, 5, 0), new DateTime(2026, 10, 15, 16, 5, 0), new DateTime(2026, 10, 16, 16, 5, 0), inBackoff);

    /// <summary>#5867: an hour in daily backoff fires one WARNING naming the hour, its count and reason; an hour still retried every
    /// tick does not; and once no hour is in backoff the alert resolves.</summary>
    [Fact]
    public async Task ComposeHoursStuck_FiresForAnHourInBackoff_NotForOneStillRetried_AndResolvesWhenNoneIsLeft()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyComposeHoursStuckAsync(new[] { ComposeFailure(1, inBackoff: false) }, Ct);
        Assert.Empty(h.Deliverer.Outcomes);

        await e.ApplyComposeHoursStuckAsync(new[] { ComposeFailure(2, inBackoff: true), ComposeFailure(1, inBackoff: false) with { Hour = new DateTime(2026, 10, 15, 9, 0, 0) } }, Ct);
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(DarlingSelfAlertEvaluator.ComposeHoursStuckMetric, fired.MetricName);
        Assert.Contains("1 hour of the Query Store compose rollup", fired.DetailText, StringComparison.Ordinal);
        Assert.Contains("2026-10-07 15:00 UTC: 2 failures, last reason 57014: canceling statement due to statement timeout", fired.DetailText, StringComparison.Ordinal);

        await e.ApplyComposeHoursStuckAsync(Array.Empty<QueryStoreComposeStamp.HourFailure>(), Ct);
        var resolved = Assert.Single(h.History.Records);
        Assert.Equal(DarlingSelfAlertEvaluator.ComposeHoursStuckClearedMetric, resolved.MetricName);
    }

    [Fact]
    public async Task RawPurgeOverHorizon_RunFailed_NamesTheSqlState()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyRawPurgeOverHorizonAsync(
            new[] { RawReading(lastPurge: new RawLastPurgeRecord(DateTime.UtcNow, "run_failed", "55P03", null)) },
            Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Contains("55P03", fired.DetailText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task RawPurgeOverHorizon_RecordStale_Fires_AndSaysNotRecordedSince()
    {
        /* #4391: an old "ran" record must not keep the alert quiet forever once the trigger itself has
           stopped running. RED at 34064e99e: the evaluator only checks the outcome string, never the
           record's age, so this stays silent on the pre-fix code. */
        var h = new Harness();
        var e = h.Build();
        var staleAt = h.Now - TimeSpan.FromHours(3);

        await e.ApplyRawPurgeOverHorizonAsync(
            new[] { RawReading(lastPurge: new RawLastPurgeRecord(staleAt, "ran", null, 1_234)) }, Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Contains("has not recorded a pass since", fired.DetailText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task RawPurgeOverHorizon_RecordRecent_DoesNotFire()
    {
        /* The companion to the stale pin: a record inside the staleness window still clears the alert on
           "ran", same as before #4391. RED at 34064e99e would ALSO pass here (no alert either way) — this
           pin exists to prove the new staleness check does not over-fire, not to distinguish the commits. */
        var h = new Harness();
        var e = h.Build();
        var recentAt = h.Now - TimeSpan.FromMinutes(30);

        await e.ApplyRawPurgeOverHorizonAsync(
            new[] { RawReading(lastPurge: new RawLastPurgeRecord(recentAt, "ran", null, 1_234)) }, Ct);

        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task RawPurgeOverHorizon_ReadFailedWhileActive_NeitherFiresNorResolves_AndCountsTheFailure()
    {
        /* #4391: an unreadable record must not falsely clear a standing alert. Fire on a hole first, then
           feed a read failure that WOULD resolve if read as "never written" (ratio under horizon) — the
           active state must survive untouched, and the failure must be counted rather than silently
           swallowed. This is compile-RED at 34064e99e: RawPurgeOverHorizonReading has no
           LastPurgeReadFailed parameter on that commit. */
        var readFailures = new AlertReadFailureCounter(() => DateTime.UtcNow);
        var h = new Harness { ReadFailures = readFailures };
        var e = h.Build();

        await e.ApplyRawPurgeOverHorizonAsync(new[] { RawReading() }, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        await e.ApplyRawPurgeOverHorizonAsync(
            new[] { RawReading(ratio: 0.5, lastPurgeReadFailed: true) }, Ct);

        Assert.Empty(h.History.Records);
        Assert.Equal(1, readFailures.ReadFor(null).InstanceReadFailures);
    }

    [Fact]
    public async Task RawPurgeOverHorizon_ReadFailedWhileInactive_DoesNotFire_AndCountsTheFailure()
    {
        var readFailures = new AlertReadFailureCounter(() => DateTime.UtcNow);
        var h = new Harness { ReadFailures = readFailures };
        var e = h.Build();

        await e.ApplyRawPurgeOverHorizonAsync(
            new[] { RawReading(lastPurgeReadFailed: true) }, Ct);

        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Equal(1, readFailures.ReadFor(null).InstanceReadFailures);
    }

    [Fact]
    public async Task RawPurgeOverHorizon_GateUnknown_And_GateError_NameTheReason()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyRawPurgeOverHorizonAsync(
            new[] { RawReading(jobId: 1, lastPurge: new RawLastPurgeRecord(DateTime.UtcNow, "gate_unknown", null, null)) },
            Ct);
        var gateUnknown = Assert.Single(h.Deliverer.Outcomes);
        Assert.Contains("could not be resolved", gateUnknown.DetailText, StringComparison.Ordinal);

        h.Deliverer.Outcomes.Clear();

        await e.ApplyRawPurgeOverHorizonAsync(
            new[] { RawReading(jobId: 2, lastPurge: new RawLastPurgeRecord(DateTime.UtcNow, "gate_error", null, null)) },
            Ct);
        var gateError = Assert.Single(h.Deliverer.Outcomes);
        Assert.Contains("trigger's own gate check failed", gateError.DetailText, StringComparison.Ordinal);
    }

    /* Armed can't suppress this alert by construction: RawPurgeOverHorizonReading carries no armed flag at
       all (unlike RetentionHoldReading) — ApplyRawPurgeOverHorizonAsync fires unconditionally on the
       recorded outcome. There is nothing to pin here; a test that tried to pass an armed flag would not
       compile, which IS the guarantee. */

    [Fact]
    public void RawCadenceReadings_OnlyRanWithElapsed_YieldsOneReadingAtTheTriggerInterval()
    {
        var readings = new[]
        {
            RawReading(jobId: 1, lastPurge: new RawLastPurgeRecord(DateTime.UtcNow, "ran", null, 1_800_000)),
            RawReading(jobId: 2, lastPurge: new RawLastPurgeRecord(DateTime.UtcNow, "hole", null, null)),
            RawReading(jobId: 3, lastPurge: null),
        };

        var result = DarlingWorker.RawCadenceReadings(readings, TimeSpan.FromHours(1));

        var only = Assert.Single(result);
        Assert.Equal(1_800_000, only.LastRunDurationMs);
        Assert.Equal(3_600_000, only.ScheduleIntervalMs);
    }

    [Fact]
    public async Task JobOverCadence_RawReadingOverItsInterval_Fires()
    {
        var h = new Harness();
        var e = h.Build();

        var readings = new[]
        {
            RawReading(lastPurge: new RawLastPurgeRecord(DateTime.UtcNow, "ran", null, 5_400_000)),
        };
        var cadenceReadings = DarlingWorker.RawCadenceReadings(readings, TimeSpan.FromHours(1));

        await e.ApplyStoreJobCadenceAsync(cadenceReadings, Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(DarlingSelfAlertEvaluator.JobCadenceMetric, fired.MetricName);
    }

    /* ---------------- #2136 Store Job Over Cadence ---------------- */

    /* The cadence every hourly store policy has, and the denominator the warning knob is a share of. */
    private const long HourlyCadenceMs = 3_600_000;

    /* The shipped knob's own threshold in ms, derived from the knob rather than written down. #3060 derived
       it from the grid — one refresh slot, 3,600,000 divided by the slot count — and #3174 broke that
       derivation, because a non-uniform grid has no single slot and V57's applied column default means the
       percent cannot move (TimescaleSupport.RefreshSlotPercentOfHourlyCadence). So the boundary cases below
       move with the KNOB, which is the thing the alert actually compares against. The grid-side ordering that
       used to be implied here is asserted where it lives, in TimescaleSupportTests and
       TimescaleContinuousAggregateTests. */
    private const long KnobThresholdMs =
        HourlyCadenceMs * TimescaleSupport.RefreshSlotPercentOfHourlyCadence / 100;

    /* One second under whatever the shipped knob resolves to. */
    private const long JustUnderTheKnobMs = KnobThresholdMs - 1_000;

    private static StoreJobCadenceReading CadenceJob(
        long id = 1028, long? durMs = KnobThresholdMs, long schedMs = HourlyCadenceMs,
        string name = "policy_compression query_store_stats") =>
        new(id, name, durMs, schedMs);

    /* A refresh policy's label, in the shape JobCadenceReadSql builds it: proc_name first, then the
       hypertable. Whether the remedy text may say "extend schedule_interval" turns on this. */
    private static StoreJobCadenceReading RefreshCadenceJob(long? durMs = KnobThresholdMs) =>
        CadenceJob(id: 1054, durMs: durMs,
            name: TimescaleSupport.RefreshPolicyProcName + " query_store_stats_interval_hourly");

    [Fact]
    public async Task JobOverCadence_WarningTier_FiresAtOneRefreshSlot_TheShippedDefault()
    {
        var h = new Harness();
        var e = h.Build();

        /* A run of exactly the shipped default's threshold. The boundary is inclusive, and BOTH sides derive
           from the same knob — so a moved knob moves the reading and the threshold together and this stays
           the boundary case rather than falling silently to one side of a frozen literal. */
        await e.ApplyStoreJobCadenceAsync(new[] { CadenceJob() }, Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(DarlingSelfAlertEvaluator.JobCadenceMetric, fired.MetricName);
        Assert.Equal(AlertSeverityLevel.Warning, fired.Severity);
        Assert.Equal("storejob:1028", fired.ServerKey);  /* prefixed so it never parses as a server_id */

        /* The threshold the alert reports is the derived default, not a coincident 25. */
        Assert.Equal(
            $"{TimescaleSupport.RefreshSlotPercentOfHourlyCadence}%", fired.ThresholdValue);

        var renderedPercent = (100.0 * KnobThresholdMs / HourlyCadenceMs).ToString("F0", CultureInfo.InvariantCulture);
        Assert.Contains($"{renderedPercent}% of its schedule interval", fired.ShortMessage, StringComparison.Ordinal);
    }

    /// <summary>
    /// #3060: the shipped default fires no later than the window the compression grid assumes a refresh fits
    /// inside, and that ORDERING is what survived #3174 breaking the derivation behind it.
    ///
    /// <para><b>The tightness half is gone and is not replaced.</b> It was
    /// <c>(percent + 1) * RefreshPhaseSlots &gt; 100</c> — "the latest value that still clears one slot" —
    /// and it needed a uniform slot count to be expressible. A non-uniform grid has nothing for it to be
    /// tight against, and the knob cannot move to regain tightness because V57's column default is already
    /// applied on every live store. So the knob fires EARLIER than it strictly has to, which is the safe
    /// direction, and the V57 pin below is what stops the seed drifting from the rung.</para>
    /// </summary>
    [Fact]
    public void JobCadenceDefault_IsOneRefreshSlot_AndFiresNoLaterThanOne()
    {
        /* The product's own seed, so the harness above cannot agree with a stale product default. */
        Assert.Equal(
            TimescaleSupport.RefreshSlotPercentOfHourlyCadence,
            new AlertsConfig().StoreJobCadenceWarnPercent);

        /* Fires at or BEFORE the heaviest refresh's window. This is the guarantee the issue was filed on — a
           knob unrelated to the grid fires AFTER the point it exists to precede. Asserted in SECONDS,
           because that is the only unit the two sides still share. */
        Assert.True(
            HourlyCadenceMs * TimescaleSupport.RefreshSlotPercentOfHourlyCadence / 100
            <= TimescaleSupport.RefreshPhaseSlotSeconds * 1_000L,
            $"a default of {TimescaleSupport.RefreshSlotPercentOfHourlyCadence}% of an hourly cadence fires at "
            + $"{HourlyCadenceMs * TimescaleSupport.RefreshSlotPercentOfHourlyCadence / 100 / 1_000}s against a "
            + $"{TimescaleSupport.RefreshPhaseSlotSeconds}s window. After the compression grid's stated "
            + "precondition is already false, which is the failure #3060 is about. The knob cannot move "
            + "without a rung (V57), so the repair is the grid");

        /* The seed must survive its own clamp, asserted through the REAL clamp rather than a copy of its
           bounds — a step fine enough to drive the derived default below the floor would have the clamp
           silently raise it back above one slot, which is the same defect in a new place. */
        var config = new DarlingConfig();
        config.Alerts.StoreJobCadenceWarnPercent = TimescaleSupport.RefreshSlotPercentOfHourlyCadence;
        Assert.Equal(
            TimescaleSupport.RefreshSlotPercentOfHourlyCadence,
            new DarlingAlertSettings(config).StoreJobCadenceWarnPercent);

        /* V57's column default is the already-applied twin of the C# seed and cannot move without a rung;
           the store column wins on a fresh store, so a derived seed that drifts from it would ship a default
           nobody chose. */
        var v57 = PgMigrations.Scripts.Single(m => m.Version == 57);
        Assert.Contains(
            $"store_job_cadence_warn_percent integer NOT NULL DEFAULT {TimescaleSupport.RefreshSlotPercentOfHourlyCadence}",
            v57.Sql, StringComparison.Ordinal);
    }

    /// <summary>
    /// #3060: the constructor's fallback for an unsupplied knob seam is the same derived slot, exercised
    /// through the fallback rather than asserted about it. It is the copy of this number that no wired test
    /// reaches, so it is the one a stale literal would have survived in.
    /// </summary>
    [Fact]
    public async Task JobOverCadence_WithTheKnobSeamUnsupplied_StillJudgesAtOneRefreshSlot()
    {
        var h = new Harness { WireCadenceKnob = false };
        var e = h.Build();

        await e.ApplyStoreJobCadenceAsync(new[] { CadenceJob() }, Ct);
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal($"{TimescaleSupport.RefreshSlotPercentOfHourlyCadence}%", fired.ThresholdValue);

        /* And a second under that same fallback's threshold stays silent, so the assertion above is a
           threshold and not merely "it fires on anything". Derived from the threshold rather than from the
           slot: the two coincide only while the step divides 100. */
        var quiet = new Harness { WireCadenceKnob = false };
        var e2 = quiet.Build();
        await e2.ApplyStoreJobCadenceAsync(new[] { CadenceJob(durMs: JustUnderTheKnobMs) }, Ct);
        Assert.Empty(quiet.Deliverer.Outcomes);
    }

    [Fact]
    public async Task JobOverCadence_UnderTheKnob_StaysSilent()
    {
        var h = new Harness();
        var e = h.Build();

        /* 249s of 3600s ≈ 6.9% — inside the body of the measured distribution on both production stores
           (p99 is 6.1% on the busier one, #3060), so it must not fire at the shipped default. */
        await e.ApplyStoreJobCadenceAsync(new[] { CadenceJob(durMs: 249_000) }, Ct);

        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);
    }

    /// <summary>
    /// #3060, the user-facing half: the remedy an operator reads must not tell them to widen an interval
    /// that doubles as an <c>end_offset</c>. Asserted on BOTH arms in one test, because the claim is a
    /// difference — a test that only checked the refresh arm would pass just as well if the advice had been
    /// softened for every job, which is the outcome that was rejected.
    /// </summary>
    [Fact]
    public async Task JobOverCadence_RemedyOmitsTheIntervalOnlyForRefreshPolicies()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyStoreJobCadenceAsync(new[] { RefreshCadenceJob() }, Ct);
        var refresh = Assert.Single(h.Deliverer.Outcomes);

        Assert.DoesNotContain("extend the job's schedule_interval", refresh.DetailText, StringComparison.Ordinal);
        Assert.Contains("Do NOT widen this job's schedule_interval", refresh.DetailText, StringComparison.Ordinal);
        Assert.Contains("end_offset", refresh.DetailText, StringComparison.Ordinal);
        /* Naming the lever that does work is the point; "don't do that" alone leaves the operator nowhere. */
        Assert.Contains("Narrow the refresh window", refresh.DetailText, StringComparison.Ordinal);

        /* A compression policy has no end_offset, so it keeps the concrete advice unhedged. */
        var h2 = new Harness();
        var e2 = h2.Build();
        await e2.ApplyStoreJobCadenceAsync(new[] { CadenceJob() }, Ct);
        var compression = Assert.Single(h2.Deliverer.Outcomes);

        Assert.Contains("extend the job's schedule_interval deliberately", compression.DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain("end_offset", compression.DetailText, StringComparison.Ordinal);
    }

    /// <summary>
    /// The predicate behind that branch, and the fact it reports. Both refresh tiers pass the SAME constant
    /// as <c>end_offset</c> and <c>schedule_interval</c>, read out of the emitted statement rather than
    /// restated — so the predicate cannot outlive the equality, and a policy builder changed to pass
    /// different values goes red here instead of shipping advice that has quietly become correct.
    /// </summary>
    [Fact]
    public void RefreshPolicies_PassTheScheduleIntervalAsTheEndOffsetToo_WhichThePredicateReports()
    {
        foreach (var view in TimescaleSupport.HourlyRefreshPhaseOrder.Where(v => !TimescaleSupport.HasOwnRefreshEndOffset(v)))
        {
            AssertEndOffsetEqualsScheduleInterval(TimescaleSupport.AddHourlyRefreshPolicySql(view));
        }

        AssertEndOffsetEqualsScheduleInterval(
            TimescaleSupport.AddDailyRefreshPolicySql("query_store_stats_daily"));

        /* The label the read builds is proc_name FIRST, which is the whole basis of the match. */
        Assert.Contains("j.proc_name || coalesce(' ' || j.hypertable_name, '')",
            TimescaleSupport.JobCadenceReadSql, StringComparison.Ordinal);

        Assert.True(TimescaleSupport.ScheduleIntervalDoublesAsEndOffset(
            TimescaleSupport.RefreshPolicyProcName + " query_store_stats_interval_hourly"));
        /* The telemetry label carries a [job_id] suffix; same leading token, same answer. */
        Assert.True(TimescaleSupport.ScheduleIntervalDoublesAsEndOffset(
            TimescaleSupport.RefreshPolicyProcName + " query_store_stats_interval_hourly [1054]"));
        /* A hypertable-less job is the bare proc name. */
        Assert.True(TimescaleSupport.ScheduleIntervalDoublesAsEndOffset(TimescaleSupport.RefreshPolicyProcName));

        Assert.False(TimescaleSupport.ScheduleIntervalDoublesAsEndOffset("policy_compression query_store_stats"));
        Assert.False(TimescaleSupport.ScheduleIntervalDoublesAsEndOffset("policy_retention query_store_stats"));
        Assert.False(TimescaleSupport.ScheduleIntervalDoublesAsEndOffset("policy_telemetry"));
        Assert.False(TimescaleSupport.ScheduleIntervalDoublesAsEndOffset(null));
        Assert.False(TimescaleSupport.ScheduleIntervalDoublesAsEndOffset(""));
        /* Prefix, not substring: a hypertable named after the policy must not borrow its answer. */
        Assert.False(TimescaleSupport.ScheduleIntervalDoublesAsEndOffset(
            "policy_compression " + TimescaleSupport.RefreshPolicyProcName));
    }

    /// <summary>
    /// #11477: the query_stats io hourly's end offset (and its sample-count child's) is its own, so its job's advice names that end offset and does not tell
    /// the operator that the schedule interval is the end offset. Asserted as a difference against another hourly refresh in the same run, which keeps the
    /// original advice, so the test fails both if the io hourly's text is still the interval-doubles text and if every refresh's text changed.
    /// </summary>
    [Fact]
    public async Task JobOverCadence_TheIoHourlysRemedyNamesItsOwnEndOffset_AndAnotherRefreshKeepsTheIntervalAdvice()
    {
        var ioLabel = TimescaleSupport.RefreshPolicyProcName + " " + TimescaleSupport.QueryStatsIoHourlyView;
        var childLabel = TimescaleSupport.RefreshPolicyProcName + " " + IoHourlySampleCounts.QueryStatsView;
        var otherLabel = TimescaleSupport.RefreshPolicyProcName + " " + TimescaleSupport.ProcedureStatsIoHourlyView;

        var ownEndOffset = TimescaleSupport.HourlyRefreshEndOffsetFor(TimescaleSupport.QueryStatsIoHourlyView);
        Assert.NotEqual(TimescaleSupport.HourlyRefreshScheduleInterval, ownEndOffset);
        Assert.Equal(ownEndOffset, TimescaleSupport.OwnRefreshEndOffsetOfLabel(ioLabel));
        Assert.Equal(ownEndOffset, TimescaleSupport.OwnRefreshEndOffsetOfLabel(childLabel + " [1060]"));
        Assert.Null(TimescaleSupport.OwnRefreshEndOffsetOfLabel(otherLabel));
        Assert.Null(TimescaleSupport.OwnRefreshEndOffsetOfLabel(TimescaleSupport.RefreshPolicyProcName));
        Assert.Null(TimescaleSupport.OwnRefreshEndOffsetOfLabel("policy_compression " + TimescaleSupport.QueryStatsIoHourlyView));

        /* The interval doubles as the end offset for every refresh policy but the two with their own. */
        Assert.False(TimescaleSupport.ScheduleIntervalDoublesAsEndOffset(ioLabel));
        Assert.False(TimescaleSupport.ScheduleIntervalDoublesAsEndOffset(childLabel + " [1060]"));
        Assert.True(TimescaleSupport.ScheduleIntervalDoublesAsEndOffset(otherLabel));

        var h = new Harness();
        var e = h.Build();
        await e.ApplyStoreJobCadenceAsync(new[] { CadenceJob(id: 1061, name: ioLabel) }, Ct);
        var io = Assert.Single(h.Deliverer.Outcomes);

        var h2 = new Harness();
        var e2 = h2.Build();
        await e2.ApplyStoreJobCadenceAsync(new[] { CadenceJob(id: 1062, name: otherLabel) }, Ct);
        var other = Assert.Single(h2.Deliverer.Outcomes);

        Assert.Contains(ownEndOffset, io.DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain(ownEndOffset, other.DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain("extend the job's schedule_interval", io.DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain("extend the job's schedule_interval", other.DetailText, StringComparison.Ordinal);
        Assert.Contains("Do NOT widen this job's schedule_interval", io.DetailText, StringComparison.Ordinal);
        Assert.Contains("Do NOT widen this job's schedule_interval", other.DetailText, StringComparison.Ordinal);
        Assert.NotEqual(io.DetailText, other.DetailText);
    }

    /// <summary>
    /// #11477: the end offset a window reads is the view's own: the io hourly's is shorter than the cadence and every other hourly's is the cadence. The
    /// text a policy statement carries and the span a window is computed from are twins, so the two answers agree for every view on the grid.
    /// </summary>
    [Fact]
    public void TheEndOffsetOfAHourlyRefreshIsTheViewsOwn_InTextAndInSpan()
    {
        foreach (var view in TimescaleSupport.HourlyRefreshPhaseOrder.Append(IoHourlySampleCounts.QueryStatsView).Append(IoHourlySampleCounts.ProcedureStatsView))
        {
            var span = TimescaleSupport.HourlyRefreshEndSpanFor(view);
            var text = TimescaleSupport.HourlyRefreshEndOffsetFor(view);

            if (TimescaleSupport.HasOwnRefreshEndOffset(view))
            {
                Assert.True(span < TimescaleSupport.HourlyRefreshScheduleSpan, view);
                Assert.NotEqual(TimescaleSupport.HourlyRefreshScheduleInterval, text);
                var parts = text.Split(' ');
                Assert.Equal(2, parts.Length);
                Assert.Equal(span, TimeSpan.FromMinutes(int.Parse(parts[0], CultureInfo.InvariantCulture)));
                Assert.StartsWith("minute", parts[1], StringComparison.Ordinal);
            }
            else
            {
                Assert.Equal(TimescaleSupport.HourlyRefreshScheduleSpan, span);
                Assert.Equal(TimescaleSupport.HourlyRefreshScheduleInterval, text);
            }
        }

        Assert.True(TimescaleSupport.HasOwnRefreshEndOffset(TimescaleSupport.QueryStatsIoHourlyView));
        Assert.True(TimescaleSupport.HasOwnRefreshEndOffset(IoHourlySampleCounts.QueryStatsView));
        Assert.False(TimescaleSupport.HasOwnRefreshEndOffset(TimescaleSupport.ProcedureStatsIoHourlyView));
        Assert.False(TimescaleSupport.HasOwnRefreshEndOffset(IoHourlySampleCounts.ProcedureStatsView));
        Assert.False(TimescaleSupport.HasOwnRefreshEndOffset(null));
    }

    /// <summary>#13613: the two io dailies have an end offset of their own, every other daily's is still its schedule interval,
    /// and the hourly converge does not pick the io dailies up.</summary>
    [Fact]
    public void TheIoDailies_NameTheirOwnEndOffset_AndEveryOtherDailyKeepsTheInterval()
    {
        foreach (var (_, view) in TimescaleSupport.DailyAggregates)
        {
            var label = TimescaleSupport.RefreshPolicyProcName + " " + view + " [1060]";
            var ownSlot = view is TimescaleSupport.QueryStatsIoDailyView or TimescaleSupport.ProcedureStatsIoDailyView;

            Assert.Equal(!ownSlot, TimescaleSupport.ScheduleIntervalDoublesAsEndOffset(label));
            Assert.Equal(ownSlot ? "1 hour" : null, TimescaleSupport.OwnRefreshEndOffsetOfLabel(label));
            Assert.False(TimescaleSupport.HasOwnRefreshEndOffset(view));
        }
    }

    private static void AssertEndOffsetEqualsScheduleInterval(string policySql)
    {
        var endOffset = Regex.Match(policySql, @"end_offset => INTERVAL '([^']+)'");
        var schedule = Regex.Match(policySql, @"schedule_interval => INTERVAL '([^']+)'");

        Assert.True(endOffset.Success && schedule.Success, $"could not read both intervals out of: {policySql}");
        Assert.Equal(endOffset.Groups[1].Value, schedule.Groups[1].Value);
    }

    [Fact]
    public async Task JobOverCadence_At100Percent_EscalatesToCritical()
    {
        var h = new Harness();
        var e = h.Build();

        /* 3700s of 3600s — the job outruns its own cadence; runs back up behind each other. */
        await e.ApplyStoreJobCadenceAsync(new[] { CadenceJob(durMs: 3_700_000) }, Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(AlertSeverityLevel.Critical, fired.Severity);
    }

    [Fact]
    public async Task JobOverCadence_HonorsTheLiveKnob()
    {
        var h = new Harness { StoreJobCadenceWarnPercent = 50 };
        var e = h.Build();

        /* 30% breaches the default 25 but not the configured 50 — the seam is read live. */
        await e.ApplyStoreJobCadenceAsync(new[] { CadenceJob(durMs: 1_080_000) }, Ct);

        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task JobOverCadence_NoScheduleOrNoRun_IsSkippedWithoutJudging()
    {
        var h = new Harness();
        var e = h.Build();

        /* A one-shot job (no interval) and a job with no completed run have no cadence to breach. */
        await e.ApplyStoreJobCadenceAsync(new[]
        {
            CadenceJob(id: 1, schedMs: 0),
            CadenceJob(id: 2, durMs: null),
        }, Ct);

        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);
    }

    [Fact]
    public async Task JobOverCadence_IsAStandingCondition_ReFiresOnlyOnTheConnectionRefire_AndWritesOneRecoveryRow()
    {
        var h = new Harness { ConnectionRefireMinutes = 5 };
        var e = h.Build();

        /* Breach: fires once. */
        await e.ApplyStoreJobCadenceAsync(new[] { CadenceJob() }, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        /* Still breaching one minute later — inside connection_refire_minutes (5), no re-fire. */
        h.Now = h.Now.AddMinutes(1);
        await e.ApplyStoreJobCadenceAsync(new[] { CadenceJob() }, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        /* Still breaching past connection_refire_minutes — re-fires under the SAME metric name. */
        h.Now = h.Now.AddMinutes(10);
        await e.ApplyStoreJobCadenceAsync(new[] { CadenceJob() }, Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);

        /* A later run comes back under: exactly one recovery audit row, and a fresh breach fires again. */
        await e.ApplyStoreJobCadenceAsync(new[] { CadenceJob(durMs: 200_000) }, Ct);
        var recovered = Assert.Single(h.History.Records);
        Assert.Equal("Store Job Cadence Recovered", recovered.MetricName);
    }
    /* ---------------- #2674 collector-cost regression self-alert ---------------- */

    private static readonly DateTime DefaultRegressionMetricTime = new(2026, 7, 1, 11, 0, 0, DateTimeKind.Utc);

    /* #2846: the predicate compares cost PER RUN, so the factory carries per-run values too. Defaults keep the
       4x shape the pre-existing cases assert on (80 ms/run against a 20 ms/run baseline), matching the 8000 vs
       2000 totals above at 100 runs. */
    private static PerformanceMonitor.Darling.Service.Mcp.DarlingCollectorCostReader.CostRegression Regression(
        long latestMs = 8000, double baselineMs = 2000.0, int serverId = 7, string collector = "query_store",
        DateTime? latestMetricTime = null, long latestRuns = 100,
        double latestMsPerRun = 80.0, double baselineMsPerRun = 20.0,
        double baselineP95MsPerRun = 20.0) =>
        new(serverId, "prod-multi-19", collector, latestMs, baselineMs,
            latestMetricTime ?? DefaultRegressionMetricTime, latestRuns, latestMsPerRun, baselineMsPerRun,
            baselineP95MsPerRun);

    [Fact]
    public async Task CollectorCostRegression_FiresOnEntry_SuppressedWithinCooldown_ResolvesWhenGone()
    {
        var h = new Harness();
        var e = h.Build();

        /* 1) fires once on entry. */
        await e.ApplyCostRegressionsAsync(new[] { Regression() }, Ct);
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Collector Cost Regression", fired.MetricName);

        /* #4223 self-monitor notebook: the delivered context carries the collector name, through the
           product's own fire path (ApplyCostRegressionsAsync -> FireAsync -> the deliverer), not a
           direct call to the helper. RED on dev: before this PR FireAsync is never given a context here,
           so fired.Context is null and this reads a NullReferenceException, not an assertion failure. */
        Assert.NotNull(fired.Context);
        Assert.Equal("query_store", fired.Context!.CollectorName);

        /* 2) still regressing on the next tick, inside the cooldown -> no new notification. */
        await e.ApplyCostRegressionsAsync(new[] { Regression() }, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        /* 3) not in the list, but nothing says that enough runs were read (#14256) -> still open. 60 ms added per run needs 250 runs. */
        var none = System.Array.Empty<PerformanceMonitor.Darling.Service.Mcp.DarlingCollectorCostReader.CostRegression>();
        DarlingSelfAlertEvaluator.CostClearEvidence Runs(long runs) =>
            new(new Dictionary<string, PerformanceMonitor.Darling.Service.Mcp.DarlingCollectorCostReader.CostPair>
            {
                ["cost:7:query_store"] = new(7, "prod-multi-19", "query_store", runs, Scorable: true, Risen: false),
            });
        await e.ApplyCostRegressionsAsync(none, Ct);
        await e.ApplyCostRegressionsAsync(none, Ct, Runs(249));
        Assert.Empty(h.History.Records);

        /* 4) enough runs, no longer regressing -> exactly one resolution history row, nothing new to the deliverer. */
        await e.ApplyCostRegressionsAsync(none, Ct, Runs(250));
        await e.ApplyCostRegressionsAsync(none, Ct, Runs(250));
        var cleared = Assert.Single(h.History.Records);
        Assert.Equal("Cost Regression Cleared", cleared.MetricName);
        Assert.Single(h.Deliverer.Outcomes);
    }

    /// <summary>#3464 (measured): with alerts_enabled read back false on both SQL Server stores, a
    /// Collector Cost Regression reached the live paging channel 60 minutes into the fleet-wide mute,
    /// while the engine sweep's server_alert_passes counters sat frozen — the master switch honored by
    /// the sweep and bypassed by this sibling, whose only AlertsEnabled consult guarded the digest branch
    /// that runs AFTER the paging apply. The gate is the sibling shape: master-off means no evaluation,
    /// no history rows, state frozen where it stands.</summary>
    [Fact]
    public async Task CollectorCostRegression_AlertsDisabled_DoesNotFire_DoesNotRecord_AndResumesCleanly()
    {
        var h = new Harness();
        h.Settings.AlertsEnabled = false;
        var e = h.Build();

        /* Master off: the regression that fires on entry when the switch is on delivers nothing and writes
           nothing — including no resolution row for a pair that clears mid-mute (frozen means frozen; the
           sweep's own counters proved the engine records nothing under master-off, and the sibling applies
           all early-return the same way). */
        await e.ApplyCostRegressionsAsync(new[] { Regression() }, Ct);
        await e.ApplyCostRegressionsAsync(
            System.Array.Empty<PerformanceMonitor.Darling.Service.Mcp.DarlingCollectorCostReader.CostRegression>(), Ct);
        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);

        /* Master back on: nothing half-advanced under the mute, so the identical regression fires as a
           clean first entry — no cooldown consumed, no phantom "Cleared" row owed. */
        h.Settings.AlertsEnabled = true;
        await e.ApplyCostRegressionsAsync(new[] { Regression() }, Ct);
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Collector Cost Regression", fired.MetricName);
        Assert.Empty(h.History.Records);
    }

    [Fact]
    public async Task CollectorCostRegression_DistinctCollectors_FireIndependently()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyCostRegressionsAsync(new[]
        {
            Regression(collector: "query_store"),
            Regression(collector: "procedure_stats")
        }, Ct);

        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    /// <summary>#2707: a cooldown-elapsed re-ask against the SAME collect.collector_cost row (unchanged
    /// LatestMetricTime) must not re-fire — the exact shape of #2704's Poison Wait bug, here caused by the
    /// hourly flush lagging the evaluator's own cooldown instead of a collector lagging an alert loop. A
    /// genuinely new hourly row (LatestMetricTime advanced), still regressed, must still fire.</summary>
    [Fact]
    public async Task CollectorCostRegression_DoesNotRefire_OnTheSameMetricTime_EvenAfterCooldownElapses()
    {
        var h = new Harness();
        var e = h.Build();

        /* 1) fires once on entry. */
        await e.ApplyCostRegressionsAsync(new[] { Regression() }, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        /* 2) cooldown elapses, but the reader hands back the SAME underlying hourly row (LatestMetricTime
           unchanged) — the flush hasn't landed a new one yet. Must not re-fire. */
        h.Now = h.Now.AddMinutes(10);
        await e.ApplyCostRegressionsAsync(new[] { Regression() }, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        /* 3) a genuinely new hourly row lands (LatestMetricTime advanced), still regressed -> fires again. */
        h.Now = h.Now.AddMinutes(10);
        await e.ApplyCostRegressionsAsync(
            new[] { Regression(latestMetricTime: DefaultRegressionMetricTime.AddHours(1)) }, Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    /// <summary>#3440: the fired alert must report the bound that actually SELECTED it. The query gates on the
    /// factor applied to the mean AND to the p95 of the collector's own daily per-run cost, so the binding
    /// bound is the factor on the higher of the two. Reporting the mean-derived figure would hand a reader a
    /// threshold the row did not have to clear — with a p95 baseline of 50 ms/run the real bound is 100, and
    /// the mean-derived one is 40, so a reader checking the arithmetic would compute a 4x that is not the test
    /// the alert applied.
    ///
    /// <para>#3462 extends the same rule across units: since the predicate is now a conjunction of a per-run
    /// bound and an added-cost-per-day floor, the threshold text must state BOTH, or the reader falsifying
    /// the arithmetic reconstructs a looser predicate than the one that fired. The floor is pinned as the
    /// literal "15 s/day" deliberately (the metric-name pin's reasoning): a retune of the constant must land
    /// here and re-justify the calibration, not ride through on string interpolation. The fixture's 200 runs
    /// put its added cost at 20,000 ms/day — a row the shipped query could actually return, since the floor
    /// would have excluded the old 100-run shape at 10,000.</para></summary>
    [Fact]
    public async Task CollectorCostRegression_ReportsTheBoundThatSelectedIt_NotTheMeanRatio()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyCostRegressionsAsync(
            new[] { Regression(latestMsPerRun: 120.0, baselineMsPerRun: 20.0, baselineP95MsPerRun: 50.0,
                latestRuns: 200) }, Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(100.0, fired.NumericThresholdValue);
        Assert.Contains("100.0 ms/run", fired.ThresholdValue, StringComparison.Ordinal);

        /* Both baselines stay legible on the alert, because the reader's next question is which one bound. */
        Assert.Contains("20.0 ms/run mean", fired.ThresholdValue, StringComparison.Ordinal);
        Assert.Contains("50.0 ms/run daily p95", fired.ThresholdValue, StringComparison.Ordinal);
        Assert.Contains("p95 of its OWN daily per-run cost", fired.DetailText, StringComparison.Ordinal);

        /* #3462: the floor is the other conjunct that selected the row, stated in its own unit beside the
           ratio bound, on the threshold and in the detail's explanation of the added-cost figure. */
        Assert.Contains("worth at least 15 s/day of added collection time", fired.ThresholdValue, StringComparison.Ordinal);
        Assert.Contains("reported only when that added cost reaches 15 s/day", fired.DetailText, StringComparison.Ordinal);
    }

    /// <summary>#3440: the reported bound is derived through <see cref="System.Math.Max"/>, so no construction
    /// of the record can produce a bound BELOW the pre-#3440 mean-ratio one. That is what makes the added
    /// conjunct narrowing-only rather than a retune: a p95 baseline that is absent, zero, or incoherently
    /// under the mean degrades to exactly the old bound instead of to a looser one, and there is no settable
    /// member holding a bound for a <c>with</c> expression to overwrite.</summary>
    [Fact]
    public void CollectorCostRegressionThreshold_NeverFallsBelowTheMeanBound()
    {
        const double factor = 2.0;
        const double mean = 20.0;
        var p95s = new[] { 0.0, 0.1, 19.999, mean, 20.001, 50.0, 1_000_000.0 };

        /* The loop bound is asserted rather than assumed: a grid mutated to zero rows would leave every
           assertion below unreached and this test would pass having checked nothing. */
        Assert.Equal(7, p95s.Length);
        var checked_ = 0;

        foreach (var p95 in p95s)
        {
            var r = Regression(baselineMsPerRun: mean, baselineP95MsPerRun: p95);
            Assert.True(r.ThresholdMsPerRun(factor) >= mean * factor,
                $"p95 {p95} produced a bound below the mean bound");
            Assert.Equal(System.Math.Max(mean, p95) * factor, r.ThresholdMsPerRun(factor), 6);
            checked_++;
        }

        Assert.Equal(p95s.Length, checked_);

        /* And the degenerate case is exactly the old bound, not merely "not below" it. */
        Assert.Equal(mean * factor,
            Regression(baselineMsPerRun: mean, baselineP95MsPerRun: 0.0).ThresholdMsPerRun(factor), 6);
    }

    /* ---------------- #3500: the opt-in store self-alert label (peers.storeName) ---------------- */

    /// <summary>The one fallback decision, pinned at its edges: blank spellings are NOT an opt-in, a real
    /// label is trimmed, and a label spelled exactly as the constant IS the constant — same bytes, same
    /// fingerprints, no re-key — because an "opt-in" that changes nothing but the key shape would orphan
    /// downstream work items for no visible difference at all.</summary>
    [Theory]
    [InlineData(null, "Monitor Store")]
    [InlineData("", "Monitor Store")]
    [InlineData("   ", "Monitor Store")]
    [InlineData("Monitor Store", "Monitor Store")]
    [InlineData("  use1-monitor-01  ", "use1-monitor-01")]
    public void StoreLabel_EffectiveStoreLabel_BlankIsNotAnOptIn_AndTheConstantIsItself(
        string? configured, string expected)
    {
        Assert.Equal(expected, DarlingSelfAlertEvaluator.EffectiveStoreLabel(configured));
    }

    /// <summary>
    /// THE REGRESSION PIN THE OPT-IN PROMISE STANDS ON: an evaluator built without the seam and one built
    /// with a blank spelling of it fire outcomes that are EQUAL AS RECORDS — server key, server name,
    /// metric, values, severity, prose, everything the deliverer and the fingerprint read — so every
    /// existing install's self-alert fingerprints are stable across the upgrade that ships the field.
    /// <see cref="AlertOutcome"/> being a record is what lets one equality say "byte-identical" instead of
    /// a field list that goes stale when the outcome grows a member.
    /// </summary>
    [Fact]
    public async Task StoreLabel_Unset_FiresByteIdenticalToTheConstantLabel()
    {
        var unsupplied = new Harness();
        var blank = new Harness { StoreName = "   " };

        await unsupplied.Build().ApplyStaleMuteRulesAsync(new[] { Mute(StaleDays + 1) }, Ct);
        await blank.Build().ApplyStaleMuteRulesAsync(new[] { Mute(StaleDays + 1) }, Ct);

        var a = Assert.Single(unsupplied.Deliverer.Outcomes);
        var b = Assert.Single(blank.Deliverer.Outcomes);

        Assert.Equal(a, b);
        Assert.Equal(DarlingSelfAlertEvaluator.StoreServerLabel, a.ServerName);
        Assert.Equal("mutestale", a.ServerKey);   // the raw family key: no label qualification when unset
    }

    /// <summary>
    /// The opted-in arm, on two families so "every family flows through the one seam" is shown behaving and
    /// not only pinned from source below: the label becomes the server NAME (what the card, the history row
    /// and a mute rule see) and PREFIX-QUALIFIES the server KEY — derived from the unset arm's own key
    /// rather than restated, so this test cannot drift apart from the family's real key shape. The key is
    /// the half that makes fingerprints distinct: the delivery dedup identity for a no-incident alert is
    /// <c>{serverKey}:{metric}</c> (<c>WebhookAlertService.DerivePagerDutyDedupKey</c>'s fallback), and the
    /// server name is not in it.
    /// </summary>
    [Fact]
    public async Task StoreLabel_OptedIn_NamesTheStore_AndQualifiesTheDeliveryKey()
    {
        var unset = new Harness();
        var opted = new Harness { StoreName = "  use1-monitor-01  " };   // trimmed on the way in

        var report = new DarlingSelfAlertEvaluator.StoreUpgradeReport(
            Succeeded: true, FromMajor: 17, ToMajor: 18,
            FromTimescale: "2.17.2", ToTimescale: "2.28.1",
            FailedStep: null, FailureMessage: null, WithoutRollbackCopy: false);

        var eUnset = unset.Build();
        var eOpted = opted.Build();
        await eUnset.ApplyStaleMuteRulesAsync(new[] { Mute(StaleDays + 1) }, Ct);
        await eOpted.ApplyStaleMuteRulesAsync(new[] { Mute(StaleDays + 1) }, Ct);
        await eUnset.EvaluateStoreUpgradeAsync(report, Ct);
        await eOpted.EvaluateStoreUpgradeAsync(report, Ct);

        Assert.Equal(2, unset.Deliverer.Outcomes.Count);
        Assert.Equal(2, opted.Deliverer.Outcomes.Count);

        for (int i = 0; i < unset.Deliverer.Outcomes.Count; i++)
        {
            var baseline = unset.Deliverer.Outcomes[i];
            var labeled = opted.Deliverer.Outcomes[i];

            Assert.Equal("use1-monitor-01", labeled.ServerName);
            Assert.Equal("use1-monitor-01:" + baseline.ServerKey, labeled.ServerKey);
            /* The metric is the stable automation key (#2768's triage map and the webhook contract both
               key on it) and must not move with the label. */
            Assert.Equal(baseline.MetricName, labeled.MetricName);
        }

        /* And the RESOLUTION rows carry the label too — the paired "Cleared" entry an operator correlates
           by server must name the same store its firing did. */
        await eOpted.ApplyStaleMuteRulesAsync(Array.Empty<MuteRule>(), Ct);
        var resolution = Assert.Single(opted.History.Records);
        Assert.Equal(DarlingSelfAlertEvaluator.StaleMuteResolvedMetric, resolution.MetricName);
        Assert.Equal("use1-monitor-01", resolution.ServerName);
        Assert.Equal("use1-monitor-01:mutestale", resolution.ServerId);
    }

    /// <summary>
    /// The reporter's acceptance criterion (#3500): two stores with distinct storeNames produce DISTINCT
    /// delivery fingerprints for the SAME self-alert family — the property whose absence silently folded
    /// two hosts' incidents into one downstream work item. Asserted on the (serverKey, metric) pair the
    /// no-incident fingerprint is a pure function of, and both must also differ from the unset arm's, or
    /// one labeled store would collide with every unlabeled one.
    /// </summary>
    [Fact]
    public async Task StoreLabel_TwoStores_SameFamily_DistinctDeliveryFingerprints()
    {
        var dc1 = new Harness { StoreName = "dc1-monitor" };
        var dc2 = new Harness { StoreName = "dc2-monitor" };
        var unset = new Harness();

        await dc1.Build().ApplyStaleMuteRulesAsync(new[] { Mute(StaleDays + 1) }, Ct);
        await dc2.Build().ApplyStaleMuteRulesAsync(new[] { Mute(StaleDays + 1) }, Ct);
        await unset.Build().ApplyStaleMuteRulesAsync(new[] { Mute(StaleDays + 1) }, Ct);

        var a = Assert.Single(dc1.Deliverer.Outcomes);
        var b = Assert.Single(dc2.Deliverer.Outcomes);
        var c = Assert.Single(unset.Deliverer.Outcomes);

        /* Same family, same metric — the collision the constant caused was never about the metric. */
        Assert.Equal(a.MetricName, b.MetricName);

        Assert.NotEqual(a.ServerKey, b.ServerKey);
        Assert.NotEqual(a.ServerKey, c.ServerKey);
        Assert.NotEqual(b.ServerKey, c.ServerKey);
    }

    /// <summary>
    /// THE MUTE-RULE COUPLING, both directions (#3500): mute rules match the alert row's server spelling,
    /// so on an opted-in store a rule scoped to the storeName suppresses — and one still scoped to the old
    /// constant no longer does, which is exactly what the field's comment and the CHANGELOG warn an
    /// operator to re-scope. Exercised on the stale-mute condition because its explicit-mute scan is the
    /// one mute path that does NOT go through the shared seam, so it needs its own proof that it matches
    /// against the label the row actually carries.
    /// </summary>
    [Fact]
    public async Task StoreLabel_OptedIn_MuteRulesMatchTheLabel_NotTheRetiredConstant()
    {
        var suppressed = new Harness { StoreName = "use1-monitor-01" };
        await suppressed.Build().ApplyStaleMuteRulesAsync(
            new[] { Mute(StaleDays + 1), ExplicitMute(serverName: "use1-monitor-01") }, Ct);
        var fired = Assert.Single(suppressed.Deliverer.Outcomes);
        Assert.True(fired.Muted);

        var notSuppressed = new Harness { StoreName = "use1-monitor-01" };
        await notSuppressed.Build().ApplyStaleMuteRulesAsync(
            new[] { Mute(StaleDays + 1), ExplicitMute(serverName: DarlingSelfAlertEvaluator.StoreServerLabel) }, Ct);
        var stillFired = Assert.Single(notSuppressed.Deliverer.Outcomes);
        Assert.False(stillFired.Muted,
            "a rule scoped to the retired constant must not match an opted-in store's rows. The coupling the docs warn about");
    }

    /// <summary>
    /// And the ELEVEN families that DO ask the shared seam ask it with the label: the seam's context is
    /// what every ordinary mute rule matches against, so if a fire site handed it the constant while the
    /// row carried the label, a rule copied off the row would suppress nothing — the silent half of the
    /// coupling. Captured at the seam itself rather than inferred from a rule's verdict.
    /// </summary>
    [Fact]
    public async Task StoreLabel_OptedIn_TheSharedMuteSeam_IsAskedWithTheLabel()
    {
        var h = new Harness();
        var seen = new List<AlertMuteContext>();

        var evaluator = new DarlingSelfAlertEvaluator(
            h.Settings, h.Deliverer, h.History,
            ctx => { seen.Add(ctx); return false; },
            storeName: "use1-monitor-01");

        await evaluator.EvaluateStoreUpgradeAsync(
            new DarlingSelfAlertEvaluator.StoreUpgradeReport(
                Succeeded: true, FromMajor: 17, ToMajor: 18,
                FromTimescale: "2.17.2", ToTimescale: "2.28.1",
                FailedStep: null, FailureMessage: null, WithoutRollbackCopy: false),
            Ct);

        var context = Assert.Single(seen);
        Assert.Equal("use1-monitor-01", context.ServerName);
        Assert.Equal("Store Runtime Upgrade", context.MetricName);
    }

    /* ---------------- #8302: the crash-backoff escalation states the backoff as the scheduler computes it ---------------- */

    [Fact]
    public async Task PolicyJobs_CrashBackoffEscalation_StatesTheLinearBackoff_AndTheRetryPeriodRemedy()
    {
        var h = new Harness();
        var e = h.Build();
        var rearm = new RearmRecorder();

        await e.ApplyPolicyJobsStuckAsync(CrashBackoff(1002), rearm.Delegate, Ct);
        h.Now = h.Now.AddHours(1);
        await e.ApplyPolicyJobsStuckAsync(CrashBackoff(1002), rearm.Delegate, Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Empty(rearm.Calls);

        /* The scheduler's wait after a crash is retry_period x consecutive_crashes, at least five minutes, restarted on
           every reload of its job list. It is not a doubling, and it does not clear by itself while anything reloads
           the list every hour; the remedy is the short retry period every job this product schedules carries. */
        Assert.DoesNotContain("doubles", fired.DetailText, StringComparison.Ordinal);
        Assert.Contains("retry_period", fired.DetailText, StringComparison.Ordinal);
        Assert.Contains("consecutive_crashes", fired.DetailText, StringComparison.Ordinal);
    }

    /* ---------------- #8302: a stale daily rollup is its own condition, not a stuck job ---------------- */

    private static StorePolicyJobHealth StaleRollup(params long[] jobIds) => Reading(jobIds.Select(id => new StuckPolicyJob(
        id, "query_store_stats_interval_daily", "newest materialized bucket ended 4.0 days behind its source's, refresh with "
            + "CALL refresh_continuous_aggregate('collect.query_store_stats_interval_daily', '2026-07-01 00:00', '2026-07-05 00:00')", SchedulerRetries: false,
        Family: TimescaleSupport.StorePolicyJobFamily.Refresh, Arm: StuckPolicyJobArm.DailyRollupStale)).ToList());

    [Fact]
    public async Task StaleDailyRollup_WarnsUnderItsOwnName_NeverRearms_AndResolvesWhenItCatchesUp()
    {
        var h = new Harness();
        var e = h.Build();
        var rearm = new RearmRecorder();

        await e.ApplyPolicyJobsStuckAsync(StaleRollup(7001), rearm.Delegate, Ct);

        /* A rollup behind its source is not a hung job: no re-arm, a Warning under its own name, its own text. */
        Assert.Empty(rearm.Calls);
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Daily Rollup Stale", fired.MetricName);
        Assert.Equal(AlertSeverityLevel.Warning, fired.Severity);
        Assert.Equal("rollupstale:7001", fired.ServerKey);
        Assert.Contains("query_store_stats_interval_daily", fired.DetailText, StringComparison.Ordinal);
        /* The command is in the text once, with real dates and no placeholder to fill in. */
        Assert.Equal(2, fired.DetailText!.Split("CALL refresh_continuous_aggregate").Length);
        Assert.DoesNotContain("<", fired.DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain("re-armed", fired.DetailText, StringComparison.Ordinal);

        /* Still behind an hour on: no escalation, no re-arm, and nothing more sent while refire is off. */
        h.Now = h.Now.AddHours(1);
        await e.ApplyPolicyJobsStuckAsync(StaleRollup(7001), rearm.Delegate, Ct);
        Assert.Empty(rearm.Calls);
        Assert.Single(h.Deliverer.Outcomes);

        /* Caught up: one resolution row under its own recovered name. */
        h.Now = h.Now.AddHours(1);
        await e.ApplyPolicyJobsStuckAsync(Stuck(), rearm.Delegate, Ct);
        Assert.Empty(rearm.Calls);
        var resolved = Assert.Single(h.History.Records);
        Assert.Equal("Daily Rollup Recovered", resolved.MetricName);
        Assert.Equal("rollupstale:7001", resolved.ServerId);
    }

    [Fact]
    public async Task StaleDailyRollup_IsCountedInThePassSummary()
    {
        var h = new Harness();
        var e = h.Build();

        await e.ApplyPolicyJobsStuckAsync(StaleRollup(7002), new RearmRecorder().Delegate, Ct);

        var summary = Assert.Single(h.Log.Entries, x => x.Message.StartsWith("Store job health:", StringComparison.Ordinal));
        Assert.Contains("1 stale", summary.Message, StringComparison.Ordinal);
    }

    /// <summary>A restart while a rollup is still behind: the open fire row in the history seeds the state, so the first pass
    /// announces nothing new, and the pass where it catches up still resolves the row.</summary>
    [Fact]
    public async Task StaleDailyRollup_StillBehindAcrossARestart_IsNotAnnouncedAgain_AndStillResolves()
    {
        var h = new Harness();
        h.History.OpenFireFor = (serverKey, metric) =>
            serverKey == "rollupstale:7005" && metric == "Daily Rollup Stale" ? new AlertHistoryFire(h.Now.AddHours(-3), 0, null) : null;
        var e = h.Build();
        var rearm = new RearmRecorder();

        await e.ApplyPolicyJobsStuckAsync(StaleRollup(7005), rearm.Delegate, Ct);
        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(rearm.Calls);

        h.Now = h.Now.AddHours(1);
        await e.ApplyPolicyJobsStuckAsync(Stuck(), rearm.Delegate, Ct);
        var resolved = Assert.Single(h.History.Records);
        Assert.Equal("Daily Rollup Recovered", resolved.MetricName);
        Assert.Equal("rollupstale:7005", resolved.ServerId);
    }

    /// <summary>A rollup refreshed by hand while the service was down: its fire row is still open in the history, no process
    /// tracked it, and the first pass that reads its job healthy closes the row, once.</summary>
    [Fact]
    public async Task StaleDailyRollup_CaughtUpWhileTheServiceWasDown_HasItsOpenRowClosedOnce()
    {
        var h = new Harness();
        h.History.OpenFireFor = (serverKey, metric) =>
            serverKey == "rollupstale:7006" && metric == "Daily Rollup Stale" ? new AlertHistoryFire(h.Now.AddDays(-1), 0, null) : null;
        var e = h.Build();
        var rearm = new RearmRecorder();
        var healthy = Reading(StuckJobs(), new PolicyJobRunReading(
            7006, TimescaleSupport.StorePolicyJobFamily.Refresh, "query_store_stats_interval_daily", Held: false, LastRunStatus: "Success", TotalFailures: 0));

        await e.ApplyPolicyJobsStuckAsync(healthy, rearm.Delegate, Ct);
        var resolved = Assert.Single(h.History.Records);
        Assert.Equal("Daily Rollup Recovered", resolved.MetricName);
        Assert.Equal("rollupstale:7006", resolved.ServerId);
        Assert.Empty(h.Deliverer.Outcomes);

        h.Now = h.Now.AddHours(1);
        await e.ApplyPolicyJobsStuckAsync(healthy, rearm.Delegate, Ct);
        Assert.Single(h.History.Records);
    }

    /// <summary>A rollup that is behind and whose job then crashes: the stale condition stands through the crash and is resolved
    /// once, when the rollup catches up, never while the lag is unchanged.</summary>
    [Fact]
    public async Task StaleDailyRollup_WhoseJobCrashesWhileBehind_IsNotResolvedUntilItCatchesUp()
    {
        var h = new Harness();
        var e = h.Build();
        var rearm = new RearmRecorder();

        await e.ApplyPolicyJobsStuckAsync(StaleRollup(7007), rearm.Delegate, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        /* The job crashes while the rollup is still behind: both arms arrive for the same job. */
        h.Now = h.Now.AddHours(1);
        var both = Reading(StaleRollup(7007).Stuck.Concat(CrashBackoffJobs(7007)).ToList());
        await e.ApplyPolicyJobsStuckAsync(both, rearm.Delegate, Ct);
        Assert.Empty(h.History.Records);
        Assert.Single(h.Deliverer.Outcomes);

        /* The crash clears, the rollup is still behind: nothing new is announced and nothing is resolved. */
        h.Now = h.Now.AddHours(1);
        await e.ApplyPolicyJobsStuckAsync(StaleRollup(7007), rearm.Delegate, Ct);
        Assert.Empty(h.History.Records);
        Assert.Single(h.Deliverer.Outcomes);

        /* It catches up: one resolution. */
        h.Now = h.Now.AddHours(1);
        await e.ApplyPolicyJobsStuckAsync(Stuck(), rearm.Delegate, Ct);
        Assert.Empty(rearm.Calls);
        var resolved = Assert.Single(h.History.Records);
        Assert.Equal("Daily Rollup Recovered", resolved.MetricName);
    }
}
