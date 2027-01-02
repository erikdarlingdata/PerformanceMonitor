/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// Pins the shared <see cref="AlertEngine"/>'s gating semantics (Phase-5 slice D) against fakes.
/// Every expectation is derived from Lite's <c>MainWindow.AlertEngine.cs</c> (the transplant
/// source) — the Lite line is cited per pin — so an engine change that diverges from Lite's
/// behavior must consciously update both the pin and the forwarding plan.
/// </summary>
public sealed class AlertEngineTests
{
    private const string Key = "101";
    private const string Name = "SRV-A";

    /* ---------------- fakes ---------------- */

    internal sealed class FakeSettings : IAlertEngineSettings
    {
        /* Lite's App.xaml.cs defaults for thresholds; per-alert enables default OFF here so each
           test switches on exactly the check it pins (a disabled check must not even fetch). */
        public bool AlertsEnabled { get; set; } = true;
        public bool CpuEnabled { get; set; }
        public bool BlockingEnabled { get; set; }
        public bool DeadlockEnabled { get; set; }
        public bool PoisonWaitEnabled { get; set; }
        public bool RunnableQueueEnabled { get; set; }
        public int RunnableQueueWarningPerScheduler { get; set; } = 8;
        public int RunnableQueueCriticalPerScheduler { get; set; } = 16;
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
        public bool InstanceRestartedEnabled { get; set; } = true;
        public bool MemoryDumpsEnabled { get; set; } = true;
        /* #8890: off, the shipped default; the severe error tests switch it on. */
        public bool SevereErrorEnabled { get; set; }
        /* #10153: off, the shipped default; the wait pile-up tests switch it on. Bars and window at their shipped defaults. */
        public bool WaitPileupEnabled { get; set; }
        public int WaitPileupWarningRequests { get; set; } = WaitPileupEvaluator.DefaultWarningRequests;
        public int WaitPileupCriticalRequests { get; set; } = WaitPileupEvaluator.DefaultCriticalRequests;
        public int WaitPileupWindowMinutes { get; set; } = WaitPileupEvaluator.DefaultWindowMinutes;
        public int CpuThresholdPercent { get; set; } = 80;
        public int BlockingCountThreshold { get; set; } = 1;
        /* #1839: 0 = off, the shipped default — a test must opt in for the wait gate to run at all. */
        public int BlockingWaitSecondsThreshold { get; set; }
        public int DeadlockCountThreshold { get; set; } = 1;
        /* #3653 (A8e): the shipped #3368 pair unless a test raises it — the grade a fire wears, never whether it fires. */
        public DeadlockRateThresholds DeadlockRateThresholds { get; set; } = DeadlockRateThresholds.Default;
        public int PoisonWaitThresholdMs { get; set; } = 500;
        public int LongRunningQueryThresholdMinutes { get; set; } = 30;
        public int LongRunningQueryMaxResults { get; set; } = 5;
        public bool LongRunningQueryExcludeSpServerDiagnostics { get; set; } = true;
        public bool LongRunningQueryExcludeWaitFor { get; set; } = true;
        public bool LongRunningQueryExcludeBackups { get; set; } = true;
        public bool LongRunningQueryExcludeMiscWaits { get; set; } = true;
        public bool LongRunningQueryExcludeCdc { get; set; } = true;
        /* #3653 (A5, Q5): the opt-out knob, empty unless a test sets it — every session evaluated. The SEEDING is
           the hosts' (App / DarlingAlertSettings), not the engine's, so the engine fakes start empty and the pins
           that want the seeds pass LongRunningQueryExclusions.Defaults explicitly. */
        public List<string> LongRunningQueryExcludedProgramNamePrefixesList { get; } = new();
        public List<string> LongRunningQueryExcludedLoginsList { get; } = new();
        public IReadOnlyList<string> LongRunningQueryExcludedProgramNamePrefixes => LongRunningQueryExcludedProgramNamePrefixesList;
        public IReadOnlyList<string> LongRunningQueryExcludedLogins => LongRunningQueryExcludedLoginsList;
        public int TempDbSpaceThresholdPercent { get; set; } = 80;
        public bool TempDbLogSpaceEnabled { get; set; }
        public int TempDbLogSpaceThresholdPercent { get; set; } = 80;
        public int LowDiskThresholdPercent { get; set; } = 10;
        public int LowDiskThresholdGb { get; set; } = 5;
        /* #2107: the previously-hardcoded knobs, at their shipped defaults. */
        public int DiskCriticalFreePercent { get; set; } = 3;
        public int DiskCriticalFreeGb { get; set; } = 2;
        public int SelfDiskFreeWarnPercent { get; set; } = 10;
        public int SelfDiskFreeWarnGb { get; set; } = 50;
        public int CollectionStaleMinutes { get; set; } = 30;
        public int CollectionFailureThreshold { get; set; } = 10;
        /* #1984: DarlingConfig defaults (40% / 1 GB); enable stays the class's opt-in OFF. */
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
        public List<string> ExcludedVolumesList { get; } = new();
        public IReadOnlyList<string> ExcludedVolumes => ExcludedVolumesList;
        public CpuAlertMode CpuAlertMode { get; set; } = CpuAlertMode.TotalServer;
    }

    internal sealed class FakeReadAdapter : IAlertReadAdapter
    {
        public List<BlockedProcessAlertRow> Blocking { get; } = new();
        public List<DeadlockAlertRow> Deadlocks { get; } = new();
        /* #3539 A4: the accumulation rows the engine grades. Whatever a test puts here comes back
           unfiltered — the seam contract is a dumb window sum; the engine does the thresholding. */
        public List<PoisonWaitAccumulation> PoisonWaits { get; } = new();
        public int PoisonWaitWindowMinutesAsked { get; private set; }
        /* #5641: the collections the engine grades; whatever a test puts here comes back as is (newest first). */
        public List<RunnableQueueSample> RunnableQueue { get; set; } = new();
        public int RunnableQueueLookbackMinutesAsked { get; private set; }
        public int RunnableQueueReads { get; private set; }
        public List<LongRunningQueryInfo> LongRunning { get; } = new();
        public List<VolumeFreeSpaceInfo> Volumes { get; } = new();
        public List<PvsPressureInfo> PvsDatabases { get; } = new();
        public TempDbSpaceInfo? TempDb { get; set; }
        public List<TempDbFileInfo> TempDbFiles { get; set; } = new();
        public List<AnomalousJobInfo> AnomalousJobs { get; } = new();

        /* #3653 (A5, Q5): the knob the engine handed the last LRQ read, so a pin can assert it travelled. The
           fake applies it the way both real reads do — IN the read, ahead of the cap, counting what it removed
           — through the shared C# rule, which is the same rule the SQL predicate spells. */
        public LongRunningQueryExclusions? LastLrqExclusions { get; private set; }

        public int BlockingFetches { get; private set; }
        public int DeadlockFetches { get; private set; }
        public int BlockingWaitFetches { get; private set; }

        /* #1839: null = the store holds no blocking snapshot at all (the shipped state of a server that
           has never blocked); tests that exercise the gate assign a result. */
        public CurrentBlockingWaitResult? BlockingWait { get; set; }
        public (int ThresholdMinutes, int MaxResults, bool Diag, bool WaitFor, bool Backups, bool Misc, bool Cdc, IReadOnlyList<string> Excluded)? LastLrqArgs { get; private set; }

        /* The blocking read throws while this is set, so a pin can drive the engine's log-and-skip arm through a streak of
           failures and a recovery, the way a store fault that comes and goes does. */
        public bool BlockingThrows { get; set; }
        public bool DeadlocksThrows { get; set; }

        /// <summary>#13784: what happens while the blocking read runs.</summary>
        public Action? OnBlockingFetch { get; set; }

        public Task<List<BlockedProcessAlertRow>> GetRecentBlockedProcessReportsAsync(string serverKey, int hoursBack, CancellationToken cancellationToken = default)
        {
            BlockingFetches++;
            OnBlockingFetch?.Invoke();
            if (BlockingThrows)
            {
                throw new InvalidOperationException("blocking read failed");
            }

            return Task.FromResult(new List<BlockedProcessAlertRow>(Blocking));
        }

        /// <summary>#13784: what the collectors last read. Null (the default) is a run that has just read the whole server.</summary>
        public Func<string, CollectorReads>? CollectorReadsOf { get; set; }

        public int CollectorReadsAsked { get; private set; }

        public IReadOnlyList<CollectorReads> GetCollectorReads(string serverKey, IReadOnlyList<string> collectors)
        {
            CollectorReadsAsked++;
            return collectors.Select(c => CollectorReadsOf?.Invoke(c) ?? new CollectorReads(c, DateTime.MaxValue, 1)).ToList();
        }

        /// <summary>What happens while the snapshot is read, after its answer is taken.</summary>
        public Action? DuringBlockingWaitRead { get; set; }

        public Task<CurrentBlockingWaitResult?> GetCurrentBlockingWaitAsync(string serverKey, CancellationToken cancellationToken = default)
        {
            BlockingWaitFetches++;
            var answer = BlockingWait;
            DuringBlockingWaitRead?.Invoke();
            return Task.FromResult(answer);
        }

        public Task<List<DeadlockAlertRow>> GetRecentDeadlocksAsync(string serverKey, int hoursBack, CancellationToken cancellationToken = default)
        {
            DeadlockFetches++;
            if (DeadlocksThrows)
            {
                throw new InvalidOperationException("the deadlock read failed");
            }

            return Task.FromResult(new List<DeadlockAlertRow>(Deadlocks));
        }

        public Task<List<PoisonWaitAccumulation>> GetPoisonWaitAccumulationAsync(string serverKey, int windowMinutes, CancellationToken cancellationToken = default)
        {
            PoisonWaitWindowMinutesAsked = windowMinutes;
            return Task.FromResult(new List<PoisonWaitAccumulation>(PoisonWaits));
        }

        public AttentionWindow Attention { get; set; } = AttentionWindow.Empty;

        public int AttentionLookbackMinutesAsked;

        public int AttentionReads;

        /* #5736: the baseline the engine asks for once a day per server, and how many times it was asked. */
        public AttentionBaseline? AttentionBaseline { get; set; }

        public int AttentionBaselineReads;

        public bool AttentionBaselineThrows { get; set; }

        public Task<AttentionBaseline?> GetAttentionBaselineAsync(string serverKey, DateTime nowUtc, CancellationToken cancellationToken = default)
        {
            AttentionBaselineReads++;
            if (AttentionBaselineThrows)
            {
                throw new InvalidOperationException("baseline read failed");
            }

            return Task.FromResult(AttentionBaseline);
        }

        public Task<AttentionWindow> GetAttentionWindowAsync(string serverKey, int lookbackMinutes, CancellationToken cancellationToken = default)

        {

            AttentionLookbackMinutesAsked = lookbackMinutes;

            AttentionReads++;

            return Task.FromResult(Attention);

        }

        

        public Task<IReadOnlyList<RunnableQueueSample>> GetRunnableQueueSamplesAsync(string serverKey, int lookbackMinutes, CancellationToken cancellationToken = default)
        {
            RunnableQueueLookbackMinutesAsked = lookbackMinutes;
            RunnableQueueReads++;
            return Task.FromResult<IReadOnlyList<RunnableQueueSample>>(new List<RunnableQueueSample>(RunnableQueue));
        }

        /* #3495's degrade arm: the CPU card's fire-time maintenance probe rides this same seam, and the
           pin that a failed probe costs the annotation and never the alert needs a read that faults. */
        public bool ThrowOnLongRunningRead { get; set; }

        /// <summary>#5641 round 1: whether the last active-session read asked for CPU order.</summary>
        public bool LastLrqOrderedByCpu { get; set; }

        public Task<LongRunningQueryReadResult> GetLongRunningQueriesAsync(
            string serverKey, int thresholdMinutes, int maxResults,
            bool excludeSpServerDiagnostics, bool excludeWaitFor, bool excludeBackups, bool excludeMiscWaits, bool excludeCdc,
            IReadOnlyList<string> excludedDatabases, LongRunningQueryExclusions exclusions, bool orderByCpu = false, CancellationToken cancellationToken = default)
        {
            if (ThrowOnLongRunningRead)
            {
                throw new InvalidOperationException("active-session read is down");
            }

            LastLrqArgs = (thresholdMinutes, maxResults, excludeSpServerDiagnostics, excludeWaitFor, excludeBackups, excludeMiscWaits, excludeCdc, excludedDatabases);
            LastLrqExclusions = exclusions;
            LastLrqOrderedByCpu = orderByCpu;
            /* #3742: the database list is applied HERE, ahead of the cap, exactly as both SQL reads now apply it —
               the rule the reads' third flag spells (exact, case-insensitive, normalised, a row with no database
               name is kept) — so an engine-level pin can plant six excluded-database sessions ahead of one real
               one and see the real one on a page of five. */
            var excluded = LongRunningQueryExclusions.Normalize(excludedDatabases);
            bool InExcludedDatabase(LongRunningQueryInfo q) => LongRunningQueryExclusions.MatchesExact(q.DatabaseName, excluded);
            /* #5641 round 1: orderByCpu ranks by CPU ahead of the cap, as both SQL reads do (CPU, then elapsed, then session id). */
            IEnumerable<LongRunningQueryInfo> source = orderByCpu
                ? LongRunning.OrderByDescending(q => q.CpuTimeMs).ThenByDescending(q => q.ElapsedSeconds).ThenBy(q => q.SessionId)
                : LongRunning;
            var kept = source.Where(q => !exclusions.Excludes(q.ProgramName, q.LoginName) && !InExcludedDatabase(q)).Take(Math.Clamp(maxResults, 1, 1000)).ToList();
            /* Counts in SESSIONS (distinct session_id), split by arm through the shared Classify — a session matching
               both arms lands under ProgramPrefix, exactly as the two SQL scalars count it; the database arm is LAST,
               taken AND NOT either knob arm, as the third scalar counts it. */
            var byProgram = LongRunning.Where(q => exclusions.Classify(q.ProgramName, q.LoginName) == LongRunningQueryExclusionArm.ProgramPrefix).Select(q => q.SessionId).Distinct().Count();
            var byLogin = LongRunning.Where(q => exclusions.Classify(q.ProgramName, q.LoginName) == LongRunningQueryExclusionArm.Login).Select(q => q.SessionId).Distinct().Count();
            var byDatabase = LongRunning.Where(q => InExcludedDatabase(q) && !exclusions.Excludes(q.ProgramName, q.LoginName)).Select(q => q.SessionId).Distinct().Count();
            return Task.FromResult(new LongRunningQueryReadResult(kept, byProgram, byLogin, byDatabase));
        }

        /// <summary>#13779: what the last captures of an open alert show. Null (the default) is a run that has just read the whole server and found nothing.</summary>
        public LongRunningQueryLastCaptures? LongRunningLastCaptures { get; set; }

        public int LongRunningLastCaptureReads { get; private set; }

        public bool ThrowOnLongRunningLastCaptures { get; set; }

        public Task<LongRunningQueryLastCaptures> GetLongRunningQueryLastCapturesAsync(
            string serverKey, DateTime openSince, DateTime now, int thresholdMinutes,
            bool excludeSpServerDiagnostics, bool excludeWaitFor, bool excludeBackups, bool excludeMiscWaits, bool excludeCdc,
            IReadOnlyList<string> excludedDatabases, LongRunningQueryExclusions exclusions, CancellationToken cancellationToken = default)
        {
            LongRunningLastCaptureReads++;
            if (ThrowOnLongRunningLastCaptures)
            {
                throw new InvalidOperationException("last-capture read is down");
            }

            var last = LongRunningLastCaptures ?? new LongRunningQueryLastCaptures([now], false, []);
            return Task.FromResult(last with { Sessions = last.Sessions.Where(s => s.NewestSampleUtc >= openSince).ToList() });
        }

        public Task<List<VolumeFreeSpaceInfo>> GetVolumeFreeSpaceAsync(string serverKey, CancellationToken cancellationToken = default) =>
            Task.FromResult(new List<VolumeFreeSpaceInfo>(Volumes));

        /* #2349: EMPTY by default. These tests mostly exercise other alerts, and a fabricated file would
           make the file-growth gate fire inside an unrelated scenario; the #3539 A8c pins below plant rows
           and read back the lookback the engine asked for. #3636: a fetch counter beside it, like the
           forced-plan seam, so the once-per-observation pins can assert both what fired and that the read
           still happened on every pass. */
        public List<DatabaseFileGrowthInfo> Files { get; } = new();
        public int? FileGrowthLookbackAsked { get; private set; }
        public int FileGrowthFetches { get; private set; }

        public Task<List<DatabaseFileGrowthInfo>> GetDatabaseFileGrowthAsync(
            string serverKey, int lookbackMinutes, CancellationToken cancellationToken = default)
        {
            FileGrowthLookbackAsked = lookbackMinutes;
            FileGrowthFetches++;
            return Task.FromResult(new List<DatabaseFileGrowthInfo>(Files));
        }

        public Task<TempDbSpaceInfo?> GetTempDbSpaceAsync(string serverKey, CancellationToken cancellationToken = default) =>
            Task.FromResult(TempDb);

        public Task<List<TempDbFileInfo>> GetTempDbFilesAsync(string serverKey, CancellationToken cancellationToken = default) =>
            Task.FromResult(new List<TempDbFileInfo>(TempDbFiles));

        public Task<List<PvsPressureInfo>> GetPvsPressureAsync(string serverKey, CancellationToken cancellationToken = default) =>
            Task.FromResult(new List<PvsPressureInfo>(PvsDatabases));

        /* #1812: fakes report a FRESH snapshot by default so every pre-existing scenario keeps its
           meaning; the staleness tests flip SnapshotIsStale to model a dead collector. */
        public bool SnapshotIsStale { get; set; }

        /// <summary>When true the anomalous-jobs read throws.</summary>
        public bool AnomalousJobsReadFails { get; set; }

        /// <summary>#10165: the limit the engine passed to the last anomalous-jobs read.</summary>
        public int LastAnomalousJobsMaxMinutes { get; private set; }

        public Task<AnomalousJobsResult> GetAnomalousJobsAsync(string serverKey, int multiplier, int maxMinutes = 0, CancellationToken cancellationToken = default)
        {
            LastAnomalousJobsMaxMinutes = maxMinutes;
            if (AnomalousJobsReadFails)
            {
                throw new InvalidOperationException("anomalous jobs read failed");
            }

            return Task.FromResult(SnapshotIsStale
                ? AnomalousJobsResult.Stale
                : new AnomalousJobsResult(SnapshotIsFresh: true, new List<AnomalousJobInfo>(AnomalousJobs)));
        }

        /* Database-state deviations the engine should fire on — the store's baseline/ignore comparison
           is already applied, so tests set the deviating rows directly. */
        public List<DatabaseStateInfo> DatabaseStates { get; } = new();
        public int DatabaseStateFetches { get; private set; }

        /// <summary>When true the store has no verdict: the read returns null instead of a list.</summary>
        public bool DatabaseStatesNoVerdict { get; set; }

        public Task<List<DatabaseStateInfo>?> GetDatabaseStatesAsync(string serverKey, CancellationToken cancellationToken = default)
        {
            DatabaseStateFetches++;
            return Task.FromResult<List<DatabaseStateInfo>?>(DatabaseStatesNoVerdict ? null : new List<DatabaseStateInfo>(DatabaseStates));
        }

        /* #2157: plantable rows + a fetch counter, mirroring the database-state seam above so the
           forced-plan alert's tests can assert both what fired and that the read happened. */
        public List<ForcePlanFailureInfo> ForcePlanFailures { get; } = new();

        public int ForcePlanFetches { get; private set; }

        /* #8884: what the store holds about a restart and a memory dump rise, as the adapter reads it. */
        public InstanceEventInfo InstanceEvents { get; set; } = new(null, null);

        public Task<InstanceEventInfo> GetInstanceEventsAsync(string serverKey, CancellationToken cancellationToken = default) =>
            Task.FromResult(InstanceEvents);

        /// <summary>#8890: the severe errors the fake store holds; the engine's read passes the lower bound it asked for into <see cref="LastSevereErrorSince"/>.</summary>
        public List<SevereErrorEventInfo> SevereErrors { get; set; } = new();
        public DateTime? LastSevereErrorSince { get; private set; }
        public int SevereErrorReads { get; private set; }
        public bool ThrowOnSevereErrors { get; set; }
        public bool ThrowOnSevereTraceErrors { get; set; }

        public Task<List<SevereErrorEventInfo>> GetSevereErrorsAsync(string serverKey, DateTime collectedSinceUtc, CancellationToken cancellationToken = default)
        {
            SevereErrorReads++;
            LastSevereErrorSince = collectedSinceUtc;
            if (ThrowOnSevereErrors)
            {
                throw new InvalidOperationException("store down");
            }

            return Task.FromResult(SevereErrors.Where(e => e.Source == SevereErrorSources.SystemHealth && e.CollectedAtUtc >= collectedSinceUtc).ToList());
        }

        public Task<List<SevereErrorEventInfo>> GetSevereTraceErrorsAsync(string serverKey, DateTime collectedSinceUtc, CancellationToken cancellationToken = default) =>
            ThrowOnSevereTraceErrors
                ? throw new InvalidOperationException("store down")
                : Task.FromResult(SevereErrors.Where(e => e.Source == SevereErrorSources.DefaultTrace && e.CollectedAtUtc >= collectedSinceUtc).ToList());

        /// <summary>#10153: the Wait Pile-up window and card rows the fake store holds; the engine's reads leave what they asked for here.</summary>
        public WaitPileupWindow WaitPileup { get; set; } = WaitPileupWindow.Empty;
        public List<WaitPileupRequest> WaitPileupRequests { get; set; } = new();
        /// <summary>#13698: the card rows of one collection, in place of the same rows for every one.</summary>
        public Dictionary<DateTime, List<WaitPileupRequest>>? WaitPileupRequestsByCollection { get; set; }
        public int WaitPileupReads { get; private set; }
        public int? LastWaitPileupLookbackMinutes { get; private set; }
        public DateTime? LastWaitPileupNow { get; private set; }
        public int? LastWaitPileupWindowMinutes { get; private set; }
        public DateTime? LastWaitPileupRequestsCollection { get; private set; }
        public IReadOnlyList<string>? LastWaitPileupRequestsExcludedDatabases { get; private set; }
        public IReadOnlyList<string>? LastWaitPileupRequestsWaitTypes { get; private set; }
        public bool ThrowOnWaitPileup { get; set; }
        public bool ThrowOnWaitPileupRequests { get; set; }

        public Task<WaitPileupWindow> GetWaitPileupWindowAsync(string serverKey, int lookbackMinutes, DateTime now, int windowMinutes, CancellationToken cancellationToken = default)
        {
            WaitPileupReads++;
            LastWaitPileupLookbackMinutes = lookbackMinutes;
            LastWaitPileupNow = now;
            LastWaitPileupWindowMinutes = windowMinutes;
            if (ThrowOnWaitPileup)
            {
                throw new InvalidOperationException("store down");
            }

            return Task.FromResult(WaitPileup);
        }

        public Task<IReadOnlyList<WaitPileupRequest>> GetWaitPileupRequestsAsync(
            string serverKey, DateTime collectionTimeUtc, IReadOnlyList<string> waitTypes, IReadOnlyList<string> excludedDatabases, int maxRows, CancellationToken cancellationToken = default)
        {
            LastWaitPileupRequestsCollection = collectionTimeUtc;
            LastWaitPileupRequestsExcludedDatabases = excludedDatabases;
            LastWaitPileupRequestsWaitTypes = waitTypes;
            if (ThrowOnWaitPileupRequests)
            {
                throw new InvalidOperationException("store down");
            }

            return Task.FromResult<IReadOnlyList<WaitPileupRequest>>(
                (WaitPileupRequestsByCollection is { } byCollection ? byCollection.GetValueOrDefault(collectionTimeUtc) ?? [] : WaitPileupRequests)
                .Where(r => waitTypes.Contains(r.WaitType)).Take(maxRows).ToList());
        }

        public Task<IReadOnlyList<WaitPileupRequest>> GetWaitPileupCaptureRequestsAsync(
            string serverKey, DateTime collectionTimeUtc, IReadOnlyList<WaitPileupPair> pairs, int maxRows, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<WaitPileupRequest>>(
                (WaitPileupRequestsByCollection?.GetValueOrDefault(collectionTimeUtc) ?? [])
                .Where(r => pairs.Any(p => p.WaitType == r.WaitType && p.DatabaseName == r.DatabaseName)).Take(maxRows).ToList());

        public bool ThrowOnForcePlanFailures { get; set; }

        public Task<List<ForcePlanFailureInfo>> GetForcePlanFailuresAsync(string serverKey, CancellationToken cancellationToken = default)
        {
            if (ThrowOnForcePlanFailures)
            {
                throw new InvalidOperationException("forced plan read failed");
            }

            ForcePlanFetches++;
            return Task.FromResult(new List<ForcePlanFailureInfo>(ForcePlanFailures));
        }
    }

    /// <summary>A state store whose persistence SAVE always throws — everything else behaves. #3282's
    /// degradation path: the gate must keep working from its in-memory record.</summary>
    private sealed class ThrowingPersistenceSaveStore : IAlertStateStore
    {
        private readonly FakeStateStore _inner = new();

        public int SaveAttempts { get; private set; }

        public Task<int?> LoadEdgeTriggerWatermarkAsync(string serverKey, string metricName) => _inner.LoadEdgeTriggerWatermarkAsync(serverKey, metricName);
        public Task SaveEdgeTriggerWatermarkAsync(string serverKey, string metricName, int watermark) => _inner.SaveEdgeTriggerWatermarkAsync(serverKey, metricName, watermark);
        public Task<FailedJobWatermark?> LoadFailedJobWatermarkAsync(string serverKey) => _inner.LoadFailedJobWatermarkAsync(serverKey);
        public Task SaveFailedJobWatermarkAsync(string serverKey, FailedJobWatermark watermark) => _inner.SaveFailedJobWatermarkAsync(serverKey, watermark);
        public Task SaveDatabaseStateAlertedAsync(string serverKey, string databaseName, string effectiveState) => _inner.SaveDatabaseStateAlertedAsync(serverKey, databaseName, effectiveState);
        public Task ClearDatabaseStateAlertedAsync(string serverKey, string databaseName) => _inner.ClearDatabaseStateAlertedAsync(serverKey, databaseName);
        public Task<IReadOnlyDictionary<string, IncidentOccurrenceState>> LoadIncidentOccurrencesAsync(string serverKey, string metricName) => _inner.LoadIncidentOccurrencesAsync(serverKey, metricName);
        public Task SaveIncidentOccurrencesAsync(string serverKey, string metricName, IReadOnlyDictionary<string, IncidentOccurrenceState> states) => _inner.SaveIncidentOccurrencesAsync(serverKey, metricName, states);

        public Task<AlertPersistenceRecord?> LoadAlertPersistenceAsync(string serverKey, string metricName) =>
            Task.FromResult<AlertPersistenceRecord?>(null);

        public Task SaveAlertPersistenceAsync(string serverKey, string metricName, AlertPersistenceRecord record)
        {
            SaveAttempts++;
            throw new InvalidOperationException("persistence store is down");
        }
    }

    internal sealed class FakeStateStore : IAlertStateStore
    {
        public Dictionary<(string Key, string Metric), int> EdgeWatermarks { get; } = new();
        public Dictionary<string, DateTime> FailedJobWatermarks { get; } = new();
        public Dictionary<string, int> FailedJobInstanceIds { get; } = new();
        public List<(string Key, string Metric, int Watermark)> SavedEdge { get; } = new();
        public List<(string Key, DateTime Watermark)> SavedFailedJob { get; } = new();

        /* #7295: how many of the next edge-watermark loads throw, as a store that cannot be read does. Every load counts. */
        public int FailEdgeLoads { get; set; }

        public int EdgeLoadAttempts { get; private set; }

        public Task<int?> LoadEdgeTriggerWatermarkAsync(string serverKey, string metricName)
        {
            EdgeLoadAttempts++;
            if (FailEdgeLoads > 0)
            {
                FailEdgeLoads--;
                throw new InvalidOperationException("edge watermark store read failed");
            }

            return Task.FromResult(EdgeWatermarks.TryGetValue((serverKey, metricName), out var w) ? (int?)w : null);
        }

        /* #7085: a metric name whose edge-watermark save throws, to pin that a failed save does not cost the page. */
        public string? ThrowOnSaveEdgeMetric { get; set; }

        public Task SaveEdgeTriggerWatermarkAsync(string serverKey, string metricName, int watermark)
        {
            if (metricName == ThrowOnSaveEdgeMetric)
            {
                throw new InvalidOperationException("edge watermark store write failed");
            }

            EdgeWatermarks[(serverKey, metricName)] = watermark;
            SavedEdge.Add((serverKey, metricName, watermark));
            return Task.CompletedTask;
        }

        /* #7295: how many of the next failed-job watermark loads throw, as a store that cannot be read does. */
        public int FailFailedJobLoads { get; set; }

        public Task<FailedJobWatermark?> LoadFailedJobWatermarkAsync(string serverKey)
        {
            if (FailFailedJobLoads > 0)
            {
                FailFailedJobLoads--;
                throw new InvalidOperationException("failed-job watermark store read failed");
            }

            return Task.FromResult(FailedJobWatermarks.TryGetValue(serverKey, out var w)
                ? (FailedJobWatermark?)new FailedJobWatermark(w, FailedJobInstanceIds.GetValueOrDefault(serverKey))
                : null);
        }

        public Task SaveFailedJobWatermarkAsync(string serverKey, FailedJobWatermark watermark)
        {
            FailedJobWatermarks[serverKey] = watermark.FailureEnd;
            FailedJobInstanceIds[serverKey] = watermark.InstanceId;
            SavedFailedJob.Add((serverKey, watermark.FailureEnd));
            return Task.CompletedTask;
        }

        /* #2216: real per-fingerprint occurrence state, so the engine tests can assert what the accumulator
           wrote AND seed a prior incident to accumulate against. */
        public Dictionary<(string Key, string Metric), Dictionary<string, IncidentOccurrenceState>> Occurrences { get; } = new();
        public List<(string Key, string Metric, int Count)> SavedOccurrences { get; } = new();

        /* How many of the next owed-clears loads throw, as a store that cannot be read does. */
        public int FailOwedClearsLoads { get; set; }

        public Task<IReadOnlyDictionary<string, IncidentOccurrenceState>> LoadIncidentOccurrencesAsync(string serverKey, string metricName)
        {
            if (metricName == AlertEngine.OwedClearsMetric && FailOwedClearsLoads > 0)
            {
                FailOwedClearsLoads--;
                throw new InvalidOperationException("owed clears store read failed");
            }

            return Task.FromResult<IReadOnlyDictionary<string, IncidentOccurrenceState>>(
                Occurrences.TryGetValue((serverKey, metricName), out var states)
                    ? states
                    : new Dictionary<string, IncidentOccurrenceState>(StringComparer.Ordinal));
        }


        /* #3282: REAL persistence, not a no-op — the gate's whole point is that it survives a restart, and
           a fake that forgot the record would let a broken seed path pass. Keyed like both real stores. */
        public Dictionary<(string Key, string Metric), AlertPersistenceRecord> Persistence { get; } = new();
        public List<(string Key, string Metric, AlertPersistenceRecord Record)> SavedPersistence { get; } = new();

        /* #7295: how many of the next persistence-record loads throw, as a store that cannot be read does. Every load counts. */
        public int FailPersistenceLoads { get; set; }

        public Task<AlertPersistenceRecord?> LoadAlertPersistenceAsync(string serverKey, string metricName)
        {
            if (FailPersistenceLoads > 0)
            {
                FailPersistenceLoads--;
                throw new InvalidOperationException("persistence store read failed");
            }

            return Task.FromResult(Persistence.TryGetValue((serverKey, metricName), out var r) ? (AlertPersistenceRecord?)r : null);
        }

        public Task SaveAlertPersistenceAsync(string serverKey, string metricName, AlertPersistenceRecord record)
        {
            Persistence[(serverKey, metricName)] = record;
            SavedPersistence.Add((serverKey, metricName, record));
            return Task.CompletedTask;
        }
        public Task SaveIncidentOccurrencesAsync(string serverKey, string metricName, IReadOnlyDictionary<string, IncidentOccurrenceState> states)
        {
            /* Replace-the-set, exactly like both real stores: whatever arrives IS the metric's state, so an
               empty map clears it. A fake that merged instead would hide the falling-edge bug class. */
            Occurrences[(serverKey, metricName)] = new Dictionary<string, IncidentOccurrenceState>(StringComparer.Ordinal);
            foreach (var entry in states)
            {
                Occurrences[(serverKey, metricName)][entry.Key] = entry.Value;
            }
            SavedOccurrences.Add((serverKey, metricName, states.Count));
            return Task.CompletedTask;
        }

        /* #2166 */
        public List<(string Server, string Db, string State)> DatabaseStateAlerted { get; } = new();

        public Task SaveDatabaseStateAlertedAsync(string serverKey, string databaseName, string effectiveState)
        {
            DatabaseStateAlerted.Add((serverKey, databaseName, effectiveState));
            Memory[databaseName] = effectiveState;
            return Task.CompletedTask;
        }

        public List<(string Server, string Db)> DatabaseStateCleared { get; } = new();

        /// <summary>
        /// What the store would HOLD, not merely which calls arrived. The engine's edge trigger is a
        /// round trip — write on fire, read back through the adapter next cycle — and a stub that only
        /// counts calls cannot fail when one direction of that trip is missing. A test can feed this
        /// back in as LastAlertedState to exercise the real composition.
        /// </summary>
        public Dictionary<string, string> Memory { get; } = new(StringComparer.OrdinalIgnoreCase);

        public Task ClearDatabaseStateAlertedAsync(string serverKey, string databaseName)
        {
            DatabaseStateCleared.Add((serverKey, databaseName));
            Memory.Remove(databaseName);
            return Task.CompletedTask;
        }
    }

    internal sealed class RecordingDeliverer : IAlertDeliverer
    {
        public List<AlertOutcome> Outcomes { get; } = new();

        /// <summary>What the channels did with a delivery (#4752): the answer DeliverAndReportAsync gives
        /// the engine. Null (the default) is "unreported", which reads as delivered.</summary>
        public Func<AlertOutcome, AlertDelivery?>? Report { get; set; }

        public Task DeliverAsync(AlertOutcome outcome, CancellationToken cancellationToken = default)
        {
            Outcomes.Add(outcome);
            return Task.CompletedTask;
        }

        /* #3580: DeliverAndReportAsync is REQUIRED on the seam rather than defaulted (CONTRIBUTING, Two-Store
           Parity), so every fake answers it by hand. This one delivers, then answers what a test staged in
           Report; with none staged it reports nothing: null is "unreported", which the two daily documents
           and the engine's retry treat as delivered, exactly as every fire before #3580 was. */
        public async Task<AlertDelivery?> DeliverAndReportAsync(AlertOutcome outcome, CancellationToken cancellationToken = default)
        {
            await DeliverAsync(outcome, cancellationToken);
            return Report?.Invoke(outcome);
        }
    }

    /// <summary>One engine + fakes + a controllable clock per test.</summary>
    internal sealed class Harness
    {
        public FakeSettings Settings { get; } = new();
        public FakeReadAdapter Adapter { get; } = new();
        /// <summary>A real read adapter for a live test. Null (the default) is <see cref="Adapter"/>.</summary>
        public IAlertReadAdapter? LiveAdapter { get; set; }
        public FakeStateStore StateStore { get; } = new();
        public RecordingDeliverer Deliverer { get; } = new();
        public List<AlertResolution> Resolutions { get; } = new();
        public List<FailedJobInfo> FailedJobs { get; } = new();
        public int FailedJobFetches { get; private set; }
        /// <summary>#10162: the window, in minutes, the engine asked the failed-jobs fetcher to read on each call.</summary>
        public List<int> FailedJobWindows { get; } = new();
        /// <summary>#10162: when true the fetcher answers like the real query, only the failures that ENDED inside the window it was asked for.
        /// False (the default) returns every entry whatever the window, as every pin above expects.</summary>
        public bool FailedJobsHonourWindow { get; set; }
        /// <summary>When true the failed-jobs fetcher throws.</summary>
        public bool FailedJobReadFails { get; set; }
        public bool Muted { get; set; }

        /* #3539: an optional mute PROBE for pins that need to see which AlertMuteContext the engine asked
           about (the poison-wait mute keys on the worst wait type); null keeps the flat Muted answer. */
        public Func<AlertMuteContext, bool>? IsMuted { get; set; }
        /// <summary>The reason of an open digest window, or null.</summary>
        public string? DigestWindow { get; set; }
        public DateTime Now { get; set; } = new(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc);

        /* #3013: the swallowed-read counter is an OPTIONAL harness input, defaulting to null, so every
           pin above builds an engine that counts nothing and no test can leak into another's totals or
           into the process-wide AlertReadFailureCounter.Shared. */
        public AlertReadFailureCounter? ReadFailures { get; set; }
        /// <summary>#7295 round 3: the engine's logger; null (the default) logs nothing, as before.</summary>
        public Microsoft.Extensions.Logging.ILogger? Logger { get; set; }
        /// <summary>#5715 part B: the alert-history reader that seeds the escalation tier; null (the default) leaves the engine memory-only.</summary>
        public Func<EscalationSeedQuery, CancellationToken, Task<AlertSeverityLevel?>>? EscalationSeedReader { get; set; }
        /// <summary>#7068: the alert-history reader that tells a standing Volume Free Space or PVS incident it is already open; null (the default) is the engine before #7068.</summary>
        public Func<OpenFireQuery, CancellationToken, Task<AlertHistoryStanding>>? OpenFireReader { get; set; }
        /// <summary>#5910: the threshold overrides; null (the default) is the engine before #5910, so every pin above is unchanged.</summary>
        public IAlertThresholdOverrides? Overrides { get; set; }

        /* #3497: the Agent-job resolver seam, null by default so every pre-existing pin builds the
           pre-#3497 engine. Tests set AgentJobNames (the answer map), flip AgentJobResolverThrows for
           the degrade arm, and read AgentJobResolverCalls for what the engine actually asked. */
        public IReadOnlyDictionary<AgentJobStepKey, AgentJobStepNames>? AgentJobNames { get; set; }
        public bool AgentJobResolverThrows { get; set; }
        public List<IReadOnlyList<AgentJobStepKey>> AgentJobResolverCalls { get; } = new();

        public AlertEngine Build(bool withFailedJobsFetcher = false, bool withAgentJobResolver = false) => new(
            Settings, LiveAdapter ?? Adapter, StateStore, Deliverer,
            isAlertMuted: ctx => IsMuted?.Invoke(ctx) ?? Muted,
            failedJobsFetcher: withFailedJobsFetcher
                ? (_, window, _) =>
                {
                    FailedJobFetches++;
                    FailedJobWindows.Add(window);
                    if (FailedJobReadFails)
                    {
                        throw new InvalidOperationException("failed jobs read failed");
                    }

                    return Task.FromResult(FailedJobsHonourWindow
                        ? FailedJobs.Where(j => j.FailedWithin(Now, window)).ToList()
                        : new List<FailedJobInfo>(FailedJobs));
                }
                : null,
            agentJobStepResolver: withAgentJobResolver
                ? (_, keys, _) =>
                {
                    AgentJobResolverCalls.Add(keys);
                    if (AgentJobResolverThrows)
                    {
                        throw new InvalidOperationException("msdb resolver is down");
                    }

                    return Task.FromResult(AgentJobNames ?? new Dictionary<AgentJobStepKey, AgentJobStepNames>());
                }
                : null,
            resolutionCallback: (r, _) => { Resolutions.Add(r); return Task.CompletedTask; },
            logger: Logger,
            utcNow: () => Now,
            readFailures: ReadFailures,
            escalationSeedReader: EscalationSeedReader,
            overrides: Overrides,
            openFireReader: OpenFireReader,
            digestWindowReason: _ => DigestWindow);

        /* #3282: every snapshot gets a DISTINCT, increasing CPU sample instant unless the test says
           otherwise, because that is the realistic case — the sweep sees a new ring-buffer sample each
           time — and because the alternative default would be dishonest in both directions. A fixed
           instant would make every sweep a stale re-read and silently freeze the CPU gate in tests that
           are not about the gate; a null would put them on the no-sample-instant DEGRADATION path while
           reading like the normal one. Tests that want a stale re-read pass the same instant twice, and
           the one test about the null path passes it explicitly. */
        private static int s_sampleTick;

        public static AlertServerSnapshot Snapshot(
            double? sqlCpu = null, double? totalCpu = null,
            bool isOnline = true, bool isAzureSqlDb = false, bool suppressed = false,
            DateTime? cpuSampleTime = null, bool noCpuSampleTime = false,
            IReadOnlyList<string>? separatelyMonitored = null, bool localStampOnly = false)
        {
            var sampleAt = noCpuSampleTime
                ? (DateTime?)null
                : cpuSampleTime ?? SampleBase.AddMinutes(System.Threading.Interlocked.Increment(ref s_sampleTick));
            var snapshot = new AlertServerSnapshot(Key, Name, isOnline, sqlCpu, totalCpu, isAzureSqlDb, suppressed, sampleAt,
                SeparatelyMonitoredDatabases: separatelyMonitored);

            /* #7085: the UTC twin every V134+ store hands the engine. The clear hold is measured on it, so a snapshot without it
               (localStampOnly: a pre-V134 row, whose only stamp is the target's local clock) is held on the sweep's clock instead.
               Only a reading under the default 80 bar carries it here: the hold reads it on clear samples alone, and on a breaching
               sample it would add the card's sample-age line to every pin that asserts the card byte for byte. */
            return sampleAt is { } utc && !localStampOnly && (totalCpu ?? sqlCpu) < 80 ? snapshot with { CpuSampleUtcOnly = utc } : snapshot;
        }

        /// <summary>The instant distinct sample times are counted from — arbitrary, only the ordering matters.</summary>
        public static readonly DateTime SampleBase = new(2026, 7, 1, 0, 0, 0, DateTimeKind.Utc);
    }

    internal static BlockedProcessAlertRow BlockingRow(
        int blockedSpid, string source = BlockedProcessAlertRow.XeReportSource, string database = "StackOverflow") => new()
    {
        EventTime = new DateTime(2026, 7, 1, 11, 55, 0),
        DatabaseName = database,
        BlockedSpid = blockedSpid,
        BlockingSpid = blockedSpid + 100,
        WaitTimeMs = 20000, /* #7083: over the count arm's 15 s worst-wait floor */
        LockMode = "X",
        BlockedSqlText = "UPDATE Users SET x = 1",
        BlockingSqlText = "BEGIN TRAN UPDATE Users",
        ContentiousObject = "StackOverflow.dbo.Users",
        Source = source
    };

    /// <summary>A wait that started a minute after <see cref="BlockingRow"/>'s, so no page for that one covers it (#12630).</summary>
    private static BlockedProcessAlertRow LaterBlockingRow(int blockedSpid, string source = BlockedProcessAlertRow.XeReportSource)
    {
        var row = BlockingRow(blockedSpid, source);
        row.EventTime = row.EventTime!.Value.AddMinutes(1);
        return row;
    }

    internal static DeadlockAlertRow DeadlockRow(string database = "StackOverflow") => new()
    {
        VictimProcessId = "process1",
        VictimSqlText = "UPDATE Users SET Reputation = 1",
        DeadlockGraphXml =
            $@"<deadlock><victim-list><victimProcess id=""process1""/></victim-list><process-list><process id=""process1"" spid=""55"" currentdbname=""{database}""><inputbuf>UPDATE Users SET Reputation = 1</inputbuf></process><process id=""process2"" spid=""60"" currentdbname=""{database}""><inputbuf>UPDATE Badges SET Name = 'x'</inputbuf></process></process-list><resource-list><keylock objectname=""{database}.dbo.Users""><owner id=""process2"" mode=""X""/><waiter id=""process1"" mode=""U""/></keylock></resource-list></deadlock>"
    };

    /// <summary>F14: the engine hands the snapshot's store id to the mute check, so an id-keyed rule silences
    /// that server's alert and NOT a same-named sibling's (a blank display name falls back to the host, so
    /// two registrations can read identically).</summary>
    [Fact]
    public async Task IdKeyedMuteRule_SuppressesThatServersAlert_AndNotASameNamedSiblings()
    {
        var rule = new MuteRule { ServerId = 7, ServerName = Name, MetricName = "Poison Wait" };
        var muted = new List<bool>();

        foreach (var id in new int?[] { 7, 8 })
        {
            var h = new Harness();
            h.Settings.PoisonWaitEnabled = true;
            h.IsMuted = ctx => rule.MatchesAt(ctx, h.Now);
            h.Adapter.PoisonWaits.Add(Poison(6_000_000, waitType: "RESOURCE_SEMAPHORE", waits: 100));
            var snapshot = Harness.Snapshot() with { ServerId = id };
            await h.Build().EvaluateServerAsync(snapshot);
            muted.Add(Assert.Single(h.Deliverer.Outcomes).Muted);
        }

        Assert.Equal(new[] { true, false }, muted);
    }

    /// <summary>F14: two registrations sharing a display name read alike in both snapshots; the dedup keys
    /// must still differ (the fingerprint takes the store id), while the mute context and the alert row keep
    /// the display name. A unique name is unchanged: the store id never reaches its key.</summary>
    [Fact]
    public async Task DeadlockDedupKey_SeparatesServersSharingADisplayName_AndLeavesTheMuteContextAlone()
    {
        var keys = new List<string>();
        foreach (var id in new int?[] { 7, 8 })
        {
            var h = new Harness();
            h.Settings.DeadlockEnabled = true;
            AlertMuteContext? muteAsked = null;
            h.IsMuted = ctx => { muteAsked = ctx; return false; };
            h.Adapter.Deadlocks.Add(DeadlockRow());
            var snapshot = new AlertServerSnapshot(Key, "host1", true, null, null, false, false, Harness.SampleBase)
            { ServerId = id, ServerNameIsShared = true };
            await h.Build().EvaluateServerAsync(snapshot);

            var fired = Assert.Single(h.Deliverer.Outcomes);
            keys.Add(Assert.Single(fired.Context!.Incidents!).DedupKey);
            Assert.Equal("host1", muteAsked!.ServerName);
            Assert.Equal("host1", fired.ServerName);
        }

        Assert.NotEqual(keys[0], keys[1]);
    }

    [Fact]
    public async Task DeadlockDedupKey_ForNamedServers_IsUnchangedByTheStoreId()
    {
        var expected = AlertFingerprint.ForObjects(
            "Prod SQL 1", AlertFingerprint.Deadlock,
            DeadlockObjectExtractor.FromGraphXml(DeadlockRow().DeadlockGraphXml))!.DedupKey;

        foreach (var id in new int?[] { 7, 8 })
        {
            var h = new Harness();
            h.Settings.DeadlockEnabled = true;
            h.Adapter.Deadlocks.Add(DeadlockRow());
            var snapshot = new AlertServerSnapshot(Key, "Prod SQL 1", true, null, null, false, false, Harness.SampleBase)
            { ServerId = id };
            await h.Build().EvaluateServerAsync(snapshot);

            var fired = Assert.Single(h.Deliverer.Outcomes);
            Assert.Equal(expected, Assert.Single(fired.Context!.Incidents!).DedupKey);
        }
    }

    /* ---------------- master switch ---------------- */

    [Fact]
    public async Task AlertsDisabled_RunsNoChecksAtAll()
    {
        /* Lite AlertEngine.cs:38 — the master gate short-circuits the whole sweep. */
        var h = new Harness();
        h.Settings.AlertsEnabled = false;
        h.Settings.CpuEnabled = true;
        h.Settings.BlockingEnabled = true;

        await h.Build().EvaluateServerAsync(Harness.Snapshot(sqlCpu: 99, totalCpu: 99));

        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Equal(0, h.Adapter.BlockingFetches);
    }

    /* ---------------- CPU: the #3282 persistence gate ---------------- */

    /// <summary>
    /// Drives <paramref name="samples"/> consecutive sweeps, each carrying a DISTINCT and increasing CPU
    /// sample instant — one gate observation per call, which is what the gate counts. Returns the instant
    /// of the last sample so a caller can keep the sequence going.
    /// </summary>
    private static async Task<DateTime> DriveCpuAsync(
        AlertEngine engine, double? sqlCpu, double? totalCpu, int samples,
        DateTime from, bool suppressed = false)
    {
        var at = from;
        for (var i = 0; i < samples; i++)
        {
            at = at.AddMinutes(1);
            await engine.EvaluateServerAsync(
                Harness.Snapshot(sqlCpu: sqlCpu, totalCpu: totalCpu, suppressed: suppressed, cpuSampleTime: at));
        }

        return at;
    }

    [Fact]
    public async Task Cpu_OneSampleOverTheBar_DoesNotFire()
    {
        /* THE #3282 defect, stated as a pin: a single sample over the threshold used to be an incident.
           This is the assertion that reddens if CpuBreachSamples goes back to 1. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        var engine = h.Build();

        await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 99, samples: 1, from: Harness.SampleBase);

        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.Resolutions);
    }

    [Fact]
    public async Task Cpu_FiresOnlyOnTheThirdConsecutiveBreachingSample_ThenCooldownSuppressesRepeat()
    {
        /* Lite AlertEngine.cs:65-67 (>= threshold) and :72 (cooldown gates the repeat), now behind the
           gate: the threshold comparison and the delivered shape are UNCHANGED, only the number of
           samples it takes to get there. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        var engine = h.Build();

        var at = await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 80, samples: AlertEngine.SqlCpuBreachSamples - 1, from: Harness.SampleBase);
        Assert.Empty(h.Deliverer.Outcomes);

        at = await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 80, samples: 1, from: at);
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("High CPU", fired.MetricName);
        Assert.Equal("80% (Total CPU)", fired.CurrentValue);    /* :82 current-value shape, :64 label */
        Assert.Equal("80%", fired.ThresholdValue);
        /* :91-98 passed no context; since #3653 (A8e) the context exists for its grade alone — no details,
           so every channel renders the same card plus the tier. 80% is at the knob and under the band's
           Critical bar: Warning, on the context AND the outcome. */
        Assert.NotNull(fired.Context);
        Assert.Empty(fired.Context!.Details);
        Assert.Equal(AlertSeverityLevel.Warning, fired.Context.SeverityOverride);
        Assert.Equal(AlertSeverityLevel.Warning, fired.Severity);
        /* #1830: the numerics are REQUIRED — without them the history stores text-parsed
           "80% (Total CPU)", failed on the parenthesized label, and stored 0 for every row. */
        Assert.Equal(80d, fired.NumericCurrentValue);
        Assert.Equal(80d, fired.NumericThresholdValue);
        Assert.False(fired.Muted);

        /* Same breach 1 minute later: inside the 5-minute cooldown — no repeat (:72). */
        h.Now = h.Now.AddMinutes(1);
        at = await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 85, samples: 1, from: at);
        Assert.Single(h.Deliverer.Outcomes);

        /* After the cooldown elapses the STANDING breach does not page again (#7085). An incident that has paged is held
           open and only an escalation pages inside it, so the cooldown reminder this test used to expect is gone. */
        h.Now = h.Now.AddMinutes(5);
        await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 85, samples: 1, from: at);
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task Cpu_AStreakBrokenByOneClearSample_NeverFires()
    {
        /* Two breaches, one sample under the bar, then two more breaches: four breaching samples in all
           and never three in a ROW, so nothing fires. The reset is what makes "sustained" mean sustained
           rather than "often". */
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        var engine = h.Build();

        var at = await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 90, samples: 2, from: Harness.SampleBase);
        at = await DriveCpuAsync(engine, sqlCpu: 20, totalCpu: 40, samples: 1, from: at);
        await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 90, samples: 2, from: at);

        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task Cpu_RepeatedSampleInstant_DoesNotAdvanceTheStreak()
    {
        /* The reason the gate counts SAMPLES and not sweeps. The alert sweep is 30 seconds and a CPU
           sample advances about a minute, so the sweep re-reads the same row roughly every other pass.
           Here the SAME instant is offered CpuBreachSamples x 3 times: one observation, no fire.

           Without the freshness check this test fires, and with it the measured excursions stay
           suppressed — that is the whole difference between fixing #3282 and adding 90 seconds of
           latency to it. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        var engine = h.Build();

        var stuck = Harness.SampleBase.AddMinutes(1);
        for (var i = 0; i < AlertEngine.SqlCpuBreachSamples * 3; i++)
        {
            await engine.EvaluateServerAsync(Harness.Snapshot(sqlCpu: 70, totalCpu: 95, cpuSampleTime: stuck));
        }

        Assert.Empty(h.Deliverer.Outcomes);

        /* Two genuinely new samples on top of that one observation reach the bar. */
        await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 95, samples: AlertEngine.SqlCpuBreachSamples - 1, from: stuck);
        Assert.Single(h.Deliverer.Outcomes);
    }

    /* ---------------- CPU: the #3744 identity rule — equality, not order ---------------- */

    /// <summary>One sweep carrying one sample instant, breaching or not, with the same CPU pair the other CPU
    /// fixtures use; the #3744 fixtures hand-pick each instant, so a shared driver would obscure the sequence.</summary>
    private static Task ObserveCpuAsync(AlertEngine engine, DateTime sampleInstant, bool breaching) =>
        engine.EvaluateServerAsync(Harness.Snapshot(
            sqlCpu: breaching ? 70 : 20, totalCpu: breaching ? 95 : 30, cpuSampleTime: sampleInstant));

    [Fact]
    public async Task Cpu_AFallBack_RunsTheStampBackwards_AndTheStreakStillAdvances()
    {
        /* THE #3744 defect, first shape. cpu_utilization.sample_time is the monitored server's LOCAL wall
           clock, and on a zone that observes DST that clock repeats an hour every autumn: 01:59 is followed
           by 01:00. Under the pre-#3744 rule (fresh = strictly GREATER than the last counted instant) every
           sample in the repeated hour read as stale, so a breach that began at 01:58 never reached the bar
           and an open incident never cleared, for an hour, on every non-UTC server, once a year. The rule is
           now equality — a different instant is a different sample whichever clock stamped it — and the two
           samples one local hour apart across the fall-back are the DISTINCT identities they always were.

           The instants are local-frame stamps on purpose: this is what the gate was fed before V134 and what
           it is still fed off a pre-rung row, and the fix must hold there too, not only once the identity has
           moved to the UTC twin. Under `>` the third observation below is "not fresh" and the fire never
           comes; that is the assertion that reddens if the predicate goes back to order. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        var engine = h.Build();

        var local = new DateTime(2026, 11, 1, 1, 58, 0);              /* 01:58 EDT, Kind=Unspecified as stored */
        await ObserveCpuAsync(engine, local, breaching: true);            /* 1 */
        await ObserveCpuAsync(engine, local.AddMinutes(1), breaching: true); /* 01:59 EDT — 2 */
        Assert.Empty(h.Deliverer.Outcomes);

        var fallenBack = new DateTime(2026, 11, 1, 1, 0, 0);          /* 01:00 EST: one real minute later, 59 local minutes EARLIER */
        Assert.True(fallenBack < local, "the fixture must run the stamp backwards, or it tests nothing #3744 changed");
        await ObserveCpuAsync(engine, fallenBack, breaching: true);       /* 3 */
        await ObserveCpuAsync(engine, fallenBack.AddMinutes(1), breaching: true); /* 4 */
        Assert.Empty(h.Deliverer.Outcomes);
        await ObserveCpuAsync(engine, fallenBack.AddMinutes(2), breaching: true); /* 5 — the bar */
        Assert.Single(h.Deliverer.Outcomes);

        /* The same rule on the falling edge: an incident open across the fall-back clears in the repeated
           hour rather than waiting for the local clock to climb past 01:59 again. Fifteen minutes under the bar (#7085). */
        for (var i = 3; i <= 17; i++)
        {
            await ObserveCpuAsync(engine, fallenBack.AddMinutes(i), breaching: false);
        }

        Assert.Empty(h.Resolutions);
        await ObserveCpuAsync(engine, fallenBack.AddMinutes(18), breaching: false);
        Assert.Single(h.Resolutions);

        /* And a repeat of the LAST counted instant is still the same sample: the streak holds and nothing is
           written — equality lost none of #3282. */
        var writes = h.StateStore.SavedPersistence.Count;
        await ObserveCpuAsync(engine, fallenBack.AddMinutes(18), breaching: false);
        Assert.Equal(writes, h.StateStore.SavedPersistence.Count);
    }

    [Fact]
    public async Task Cpu_TheUpgradeFrameSwitch_EastOfUtc_IsFreshExactlyOnce_AndNeverFreezes()
    {
        /* THE #3744 defect, second shape — the one #3730 saw coming and worked around by leaving the gate's
           identity on the local stamp. The identity is now the row's UTC twin where the store has one, so a
           record persisted by a pre-#3744 build (a LOCAL instant) meets a UTC instant on the first post-upgrade
           sweep. East of UTC the UTC instant reads EARLIER by the offset: at UTC+3, local 12:00 becomes UTC
           09:00. Under `>` the gate would have seen no fresh sample until the UTC clock climbed past the last
           local stamp — three hours of frozen CPU alerting on every server east of UTC, once, on upgrade day.
           Under equality the switch is one new identity: counted ONCE, then the same UTC instant re-read is
           the same sample, then `!=` within the UTC frame as the samples advance.

           A new engine over the same store IS the restart the upgrade implies, so the seed path is the one
           that hands the local record to the UTC-fed sweep. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;

        /* The pre-#3744 build: one breaching sample, identity = the local stamp. */
        var local = new DateTime(2026, 9, 21, 12, 0, 0);
        await ObserveCpuAsync(h.Build(), local, breaching: true);                                         /* 1 */
        Assert.Equal(local, Assert.Single(h.StateStore.Persistence).Value.LastObservedSampleUtc);

        /* The upgraded build's first sweep: the SAME sample, now identified by its UTC twin — three hours
           earlier as a value. Fresh exactly once (the accepted one-time re-anchor), never frozen. */
        var upgraded = h.Build();
        var utc = local.AddHours(-3);
        Assert.True(utc < local, "east of UTC the twin must read earlier than the local stamp, or this is the west fixture");
        await ObserveCpuAsync(upgraded, utc, breaching: true);                                            /* 2 */
        Assert.Empty(h.Deliverer.Outcomes);

        /* The re-read of that identity on the next sweep is the same sample: NOT counted, NOT written. If the
           switch were treated as "fresh by frame" on every sweep rather than once, this is where the bar would
           be reached early — the assertion that reddens if a re-anchor is not one-time. */
        var writes = h.StateStore.SavedPersistence.Count;
        await ObserveCpuAsync(upgraded, utc, breaching: true);
        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Equal(writes, h.StateStore.SavedPersistence.Count);

        /* Within the UTC frame the samples advance and the bar is reached where it should be. */
        await ObserveCpuAsync(upgraded, utc.AddMinutes(1), breaching: true);                              /* 3 */
        await ObserveCpuAsync(upgraded, utc.AddMinutes(2), breaching: true);                              /* 4 */
        Assert.Empty(h.Deliverer.Outcomes);
        await ObserveCpuAsync(upgraded, utc.AddMinutes(3), breaching: true);                              /* 5 — the bar */
        Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(utc.AddMinutes(3), Assert.Single(h.StateStore.Persistence).Value.LastObservedSampleUtc);
    }

    [Fact]
    public async Task Cpu_TheUpgradeFrameSwitch_WestOfUtc_CountsTheSameSampleOnceMoreAtMost()
    {
        /* The other direction of the same switch. West of UTC the twin reads LATER than the local stamp
           (UTC−5: local 12:00 is UTC 17:00), so even under `>` the first post-upgrade sweep counted the
           sample it had already counted — #3730 named that as the west-of-UTC cost of switching. Equality
           has the same cost and the same bound, and this pins the bound: the same physical sample is counted
           once more at the switch, the re-read of its UTC identity is held, and the streak then needs the
           genuinely new samples it always needed. One extra count of one sample per server, once, is the
           whole price of moving the identity to the honest clock. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;

        var local = new DateTime(2026, 9, 21, 12, 0, 0);
        await ObserveCpuAsync(h.Build(), local, breaching: true);                                         /* 1 */

        var upgraded = h.Build();
        var utc = local.AddHours(5);
        await ObserveCpuAsync(upgraded, utc, breaching: true);                                            /* 2 — the once-more */
        await ObserveCpuAsync(upgraded, utc, breaching: true);                                            /* held */
        await ObserveCpuAsync(upgraded, utc, breaching: true);                                            /* held */
        Assert.Empty(h.Deliverer.Outcomes);

        await ObserveCpuAsync(upgraded, utc.AddMinutes(1), breaching: true);                              /* 3 */
        await ObserveCpuAsync(upgraded, utc.AddMinutes(2), breaching: true);                              /* 4 */
        Assert.Empty(h.Deliverer.Outcomes);
        await ObserveCpuAsync(upgraded, utc.AddMinutes(3), breaching: true);                              /* 5 — the bar */
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task Cpu_TheMeasuredTwoMinuteExcursion_IsNotAnIncident()
    {
        /* A replay of the worst real excursion behind #3282, one minute per stored sample: total CPU
           39 → 68 → 73 → 93 → 93 → 53 → 55 → 21 against the 80% default. Two consecutive samples at or
           above the bar, then back to a ~20% baseline. The pre-gate engine delivered a High CPU at 93%
           and a CPU Resolved at 55% about 147 seconds apart; both are noise, and neither should appear. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        var engine = h.Build();

        var at = Harness.SampleBase;
        foreach (var total in new double[] { 39, 68, 73, 93, 93, 53, 55, 21 })
        {
            at = at.AddMinutes(1);
            await engine.EvaluateServerAsync(Harness.Snapshot(sqlCpu: total - 3, totalCpu: total, cpuSampleTime: at));
        }

        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.Resolutions);
    }

    [Fact]
    public async Task Cpu_ModeSelection_HappensInsideTheEngine()
    {
        /* CpuPercentForAlert semantics (Lite LocalDataService.Overview.cs:143-144):
           Total → TotalCpuPercent ?? CpuPercent; SqlOnly → CpuPercent. Unchanged by #3282 — the gate
           sits after the mode selection, so each engine here is driven CpuBreachSamples times. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;

        /* The sample instant is threaded FORWARD across the sub-cases rather than restarted, because every
           h.Build() here shares one state store: a re-used instant is a sample the gate has already
           counted, so restarting the sequence silently freezes it and each sub-case would assert against
           an engine that observed nothing. (Found by running these, not by reading them.) */
        var at = Harness.SampleBase;

        /* SqlProcess mode compares the SQL value even when total is higher. */
        h.Settings.CpuAlertMode = CpuAlertMode.SqlProcess;
        at = await DriveCpuAsync(h.Build(), sqlCpu: 50, totalCpu: 95, samples: AlertEngine.SqlCpuBreachSamples, from: at);
        Assert.Empty(h.Deliverer.Outcomes);

        at = await DriveCpuAsync(h.Build(), sqlCpu: 85, totalCpu: 95, samples: AlertEngine.SqlCpuBreachSamples, from: at);
        Assert.Equal("85% (SQL CPU)", Assert.Single(h.Deliverer.Outcomes).CurrentValue);

        /* TotalServer mode falls back to the SQL value when no total is available. A fresh harness, so the
           incident the sub-case above opened cannot mask this one's rising edge. */
        h = new Harness { Settings = { CpuEnabled = true, CpuAlertMode = CpuAlertMode.TotalServer } };
        at = await DriveCpuAsync(h.Build(), sqlCpu: 90, totalCpu: null, samples: AlertEngine.SqlCpuBreachSamples, from: at);
        Assert.Equal("90% (Total CPU)", Assert.Single(h.Deliverer.Outcomes).CurrentValue);

        /* No CPU sample at all → no alert (:66 HasValue gate), on a fresh harness so nothing is open. */
        h = new Harness { Settings = { CpuEnabled = true, CpuAlertMode = CpuAlertMode.TotalServer } };
        await DriveCpuAsync(h.Build(), sqlCpu: null, totalCpu: null, samples: AlertEngine.SqlCpuBreachSamples, from: at);
        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task Cpu_ResolvesOnlyAfterFifteenMinutesUnderTheBar_WithLiteToastStrings_UnlessSuppressed()
    {
        /* Lite AlertEngine.cs:101-113 — the "CPU Resolved" strings are unchanged; what changed is that
           ONE sample under the bar no longer announces a recovery. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        var engine = h.Build();

        var at = await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 90, samples: AlertEngine.SqlCpuBreachSamples, from: Harness.SampleBase);
        Assert.Single(h.Deliverer.Outcomes);

        at = await DriveCpuAsync(engine, sqlCpu: 20, totalCpu: 40, samples: ((int)AlertEngine.SqlCpuClearHold.TotalMinutes + 1) - 1, from: at);
        Assert.Empty(h.Resolutions);

        at = await DriveCpuAsync(engine, sqlCpu: 20, totalCpu: 40, samples: 1, from: at);
        var resolution = Assert.Single(h.Resolutions);
        Assert.Equal("CPU Resolved", resolution.Title);                       /* :110 */
        Assert.Equal("SRV-A: Total CPU back to 40%", resolution.Message);     /* :111 */
        Assert.Equal("High CPU", resolution.MetricName);

        /* Suppressed: the gate still advances (suppression is evaluate-but-don't-deliver) and says
           nothing (:107). */
        h.Resolutions.Clear();
        h.Deliverer.Outcomes.Clear();
        at = await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 90, samples: AlertEngine.SqlCpuBreachSamples, from: at, suppressed: true);
        await DriveCpuAsync(engine, sqlCpu: 20, totalCpu: 40, samples: ((int)AlertEngine.SqlCpuClearHold.TotalMinutes + 1), from: at, suppressed: true);
        Assert.Empty(h.Resolutions);
        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task Cpu_ABreachBeforeTheClearThreshold_KeepsTheIncidentOpen()
    {
        /* The other half of the resolve rule, and the shape #3282 measured as "fired at 99% and resolved
           to 23% within two minutes": an open incident that dips under the bar for one sample is still
           the same incident, so no resolve/re-fire pair is produced. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        var engine = h.Build();

        var at = await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 99, samples: AlertEngine.SqlCpuBreachSamples, from: Harness.SampleBase);
        at = await DriveCpuAsync(engine, sqlCpu: 20, totalCpu: 23, samples: 1, from: at);
        await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 99, samples: 1, from: at);

        Assert.Single(h.Deliverer.Outcomes);
        Assert.Empty(h.Resolutions);
    }

    [Fact]
    public async Task Cpu_MissingValueFreezesTheGate_AndNeverAnnouncesARecovery()
    {
        /* A CPU sample that stops arriving is not a recovery. The pre-#3282 code fell through to its
           resolve arm on a null value and sent "SRV-A: Total CPU back to %" — a recovery message with
           no number in it, about a measurement nobody took. The streak is frozen instead, so the sample
           that eventually arrives continues where the last real one left off. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        var engine = h.Build();

        var at = await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 90, samples: AlertEngine.SqlCpuBreachSamples, from: Harness.SampleBase);
        Assert.Single(h.Deliverer.Outcomes);

        at = await DriveCpuAsync(engine, sqlCpu: null, totalCpu: null, samples: 5, from: at);
        Assert.Empty(h.Resolutions);

        /* And the frozen streak is the BREACH streak: real clear samples short of the fifteen-minute hold are not enough. */
        at = await DriveCpuAsync(engine, sqlCpu: 20, totalCpu: 40, samples: ((int)AlertEngine.SqlCpuClearHold.TotalMinutes), from: at);
        Assert.Empty(h.Resolutions);

        await DriveCpuAsync(engine, sqlCpu: 20, totalCpu: 40, samples: 1, from: at);
        Assert.Single(h.Resolutions);
    }

    [Fact]
    public async Task Cpu_NoSampleInstant_CountsEverySweep()
    {
        /* The documented DEGRADATION for a host that supplies no sample instant (see
           AlertServerSnapshot.CpuSampleTimeUtc). Persistence is then per-sweep rather than per-sample —
           weaker, but the alert still fires, because silence is the one failure a monitoring product
           cannot tell apart from health. Pinned so the fallback is a decision rather than an accident. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        var engine = h.Build();

        for (var i = 0; i < AlertEngine.SqlCpuBreachSamples; i++)
        {
            await engine.EvaluateServerAsync(Harness.Snapshot(sqlCpu: 70, totalCpu: 95, noCpuSampleTime: true));
        }

        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task Cpu_PersistsTheStreakAndResumesAcrossARestart()
    {
        /* Erik's restart requirement, first half: a partly-built streak must not be lost in a way that
           makes a sustained event never fire. It is PERSISTED, so a new engine over the same store
           resumes and the very next sample completes the streak — rather than restarting the count, which
           would delay a real saturation event by CpuBreachSamples samples on every service restart. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;

        var at = await DriveCpuAsync(h.Build(), sqlCpu: 70, totalCpu: 95, samples: AlertEngine.SqlCpuBreachSamples - 1, from: Harness.SampleBase);
        Assert.Empty(h.Deliverer.Outcomes);

        var persisted = Assert.Single(h.StateStore.Persistence);
        Assert.Equal(AlertEngine.CpuPersistenceMetric, persisted.Key.Metric);
        Assert.Equal(AlertEngine.SqlCpuBreachSamples - 1, persisted.Value.State.ConsecutiveBreaches);
        Assert.False(persisted.Value.State.Firing);

        /* A brand-new engine over the same state store IS the restart. */
        await DriveCpuAsync(h.Build(), sqlCpu: 70, totalCpu: 95, samples: 1, from: at);
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task Cpu_ARestartDoesNotReAnnounceAnAlreadyOpenIncident()
    {
        /* Erik's restart requirement, second half, and the reason the Firing bit had to leave memory: the
           pre-#3282 flag was in-memory only, so the first post-restart sweep over a standing condition
           delivered the same incident again. The persisted bit means the restarted engine knows the
           incident is open, and the only thing that can produce another message is the ordinary cooldown
           reminder — which is why the clock is left alone here. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;

        var at = await DriveCpuAsync(h.Build(), sqlCpu: 70, totalCpu: 95, samples: AlertEngine.SqlCpuBreachSamples, from: Harness.SampleBase);
        Assert.Single(h.Deliverer.Outcomes);
        Assert.True(Assert.Single(h.StateStore.Persistence).Value.State.Firing);

        var restarted = h.Build();
        at = await DriveCpuAsync(restarted, sqlCpu: 70, totalCpu: 95, samples: 1, from: at);
        Assert.Single(h.Deliverer.Outcomes);

        /* And it resolves normally rather than being orphaned. */
        at = await DriveCpuAsync(restarted, sqlCpu: 20, totalCpu: 30, samples: ((int)AlertEngine.SqlCpuClearHold.TotalMinutes + 1), from: at);
        Assert.Single(h.Resolutions);
    }

    [Fact]
    public async Task Cpu_AFailedPersistenceReadOnTheFirstSweep_SkipsTheCheck_AndTheNextSweepResumesTheSavedStreak()
    {
        /* #7295: a store that cannot be read used to look like a store with no row. The CPU record was left at Initial and marked seeded,
           so the streak the last life had built (one sample short of the page) restarted from zero and the page that was due came
           late. The failed read now leaves the check unseeded and skipped, and the next sweep resumes the saved streak: the one sample
           after it completes the streak and pages. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;

        var at = await DriveCpuAsync(h.Build(), sqlCpu: 70, totalCpu: 95, samples: AlertEngine.SqlCpuBreachSamples - 1, from: Harness.SampleBase);
        Assert.Empty(h.Deliverer.Outcomes);
        var savedBefore = h.StateStore.SavedPersistence.Count;

        h.StateStore.FailPersistenceLoads = 1;
        var restarted = h.Build();
        at = await DriveCpuAsync(restarted, sqlCpu: 70, totalCpu: 95, samples: 1, from: at);
        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Equal(savedBefore, h.StateStore.SavedPersistence.Count);

        await DriveCpuAsync(restarted, sqlCpu: 70, totalCpu: 95, samples: 1, from: at);
        Assert.Equal("High CPU", Assert.Single(h.Deliverer.Outcomes).MetricName);
    }

    [Fact]
    public async Task Cpu_APersistenceReadThatKeepsFailing_SeedsEmptyOnTheThirdSweep_AndTheNextStreakPages()
    {
        /* #7295 round 3: a persistence table that stays unreadable must not hold the CPU check back for as long as the failure lasts.
           The first two failed sweeps skip the check (their samples count for nothing and nothing is saved). The third failed read
           seeds an empty record and the check runs from it, so that sweep's sample is the first of a new streak and the streak that
           follows pages. */
        var h = new Harness();
        var log = new CapturingTestLogger();
        h.Logger = log;
        h.Settings.CpuEnabled = true;
        h.StateStore.FailPersistenceLoads = 1000;
        var engine = h.Build();

        var at = await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 95, samples: SeedLoadCap.MaxFailedLoads - 1, from: Harness.SampleBase);
        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.StateStore.SavedPersistence);

        at = await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 95, samples: AlertEngine.SqlCpuBreachSamples - 1, from: at);
        Assert.Empty(h.Deliverer.Outcomes);
        Assert.NotEmpty(h.StateStore.SavedPersistence);

        /* The store works again. The step is done: nothing is loaded again and the streak goes on. */
        h.StateStore.FailPersistenceLoads = 0;
        await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 95, samples: 1, from: at);
        Assert.Equal("High CPU", Assert.Single(h.Deliverer.Outcomes).MetricName);

        var warning = CapWarnings(log).First(l => l.Contains("CPU persistence record", StringComparison.Ordinal));
        Assert.Contains(nameof(FakeStateStore), warning, StringComparison.Ordinal);
        Assert.Contains(Key, warning, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Cpu_TheGateAdvancesUnderSuppression_SoOneUnsuppressedSampleDelivers()
    {
        /* Suppression is evaluate-but-don't-deliver, and that has to remain true of the GATE and not just
           of the send: a suppressed streak must count, so that un-acknowledging a server reports the
           condition it is actually in rather than starting a fresh three-sample wait.

           This pin exists because its Lite twin cannot be run here. Lite.Tests is net10.0-windows and its
           harness is the WPF app, so LiteAlertForwardingTests.SuppressedSweep_... is CI's to execute —
           and it is the exact claim that test now depends on after #3282. The engine is shared, so
           asserting it here makes the Lite edit a verified claim rather than a plausible one. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        var engine = h.Build();

        var at = await DriveCpuAsync(engine, sqlCpu: 95, totalCpu: 99, samples: AlertEngine.SqlCpuBreachSamples, from: Harness.SampleBase, suppressed: true);
        Assert.Empty(h.Deliverer.Outcomes);

        /* One UNsuppressed sample: the incident is already open from the suppressed streak, so this is the
           standing-condition delivery rather than a rising edge that has to be earned again. */
        await DriveCpuAsync(engine, sqlCpu: 95, totalCpu: 99, samples: 1, from: at);
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task Cpu_APersistenceSaveFailure_StillFires_AndIsNotCountedAsASwallowedRead()
    {
        /* Two claims, and the second is the one that is easy to get wrong — I did.

           The gate decides each observation from its IN-MEMORY record, so a store that cannot be written
           costs the streak across a restart and never an alert: the incident still fires on the third
           sample.

           And the failure is NOT recorded on #3013's counter. That counter is about READS the alert pass
           performs and swallows, against a denominator of alert passes, and an operator reads a non-zero
           value as the pass going blind on a condition. A write in its numerator says that about a
           condition that was in fact evaluated correctly — only the memory of it was lost. Same call
           SaveOccurrencesAsync already makes for the same reason, and it is a claim no compiler or
           text-assertion can carry. */
        var counter = new AlertReadFailureCounter(() => new DateTime(2026, 9, 5, 8, 0, 0, DateTimeKind.Utc));
        var store = new ThrowingPersistenceSaveStore();
        var h = new Harness { ReadFailures = counter };
        h.Settings.CpuEnabled = true;

        var engine = new AlertEngine(
            h.Settings, h.Adapter, store, h.Deliverer, _ => false,
            resolutionCallback: (r, _) => { h.Resolutions.Add(r); return Task.CompletedTask; },
            utcNow: () => h.Now, readFailures: counter);

        await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 95, samples: AlertEngine.SqlCpuBreachSamples, from: Harness.SampleBase);

        Assert.True(store.SaveAttempts > 0, "the engine must have tried to persist, or this pin proves nothing");
        Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(0, counter.ReadFor(Key).ServerReadFailures);
        Assert.Equal(0, counter.ReadFor(Key).InstanceReadFailures);

        /* And it resolves normally too — a broken save must not strand an open incident. */
        await DriveCpuAsync(engine, sqlCpu: 20, totalCpu: 30, samples: ((int)AlertEngine.SqlCpuClearHold.TotalMinutes + 1),
            from: Harness.SampleBase.AddMinutes(AlertEngine.SqlCpuBreachSamples));
        Assert.Single(h.Resolutions);
    }

    /* #7085: samples one minute apart with the engine clock moving WITH them, so the five-minute alert cooldown really
       elapses during a long run. On a frozen clock the old reminder path could never show. */
    private static async Task<DateTime> DriveCpuTimedAsync(
        Harness h, AlertEngine engine, double totalCpu, int samples, DateTime from, bool suppressed = false)
    {
        var at = from;
        for (var i = 0; i < samples; i++)
        {
            at = at.AddMinutes(1);
            h.Now = at;
            await engine.EvaluateServerAsync(Harness.Snapshot(sqlCpu: 70, totalCpu: totalCpu, suppressed: suppressed, cpuSampleTime: at));
        }

        return at;
    }

    /* #7085 review: the alert history as the restart seed reads it. Each row is a delivered High CPU page (a fire whose every channel
       failed, or one raised under suppression, is never in it), with the tier its context carries. */
    private static Func<OpenFireQuery, CancellationToken, Task<AlertHistoryStanding>> HistoryOfPages(params (DateTime At, AlertSeverityLevel Tier)[] pages) =>
        (_, _) => Task.FromResult(new AlertHistoryStanding(
            pages.OrderByDescending(p => p.At)
                .Select(p => new AlertHistoryFire(p.At, 90, AlertContextSerializer.Serialize(new AlertContext { SeverityOverride = p.Tier })))
                .ToList(),
            Array.Empty<AlertHistoryClear>()));

    [Fact]
    public async Task Cpu_ADipUnderTheBarForThreeMinutes_HoldsTheIncident_OnePageAndNoResolved()
    {
        /* #7085 verify 1: 90% for 5 minutes, 70% for 3, 90% for 5 again. Before: the 3-minute dip took two clear samples to
           resolve and the second run paged again once the cooldown had passed. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        var engine = h.Build();

        var at = await DriveCpuTimedAsync(h, engine, 90, 5, Harness.SampleBase);
        Assert.Single(h.Deliverer.Outcomes);
        at = await DriveCpuTimedAsync(h, engine, 70, 3, at);
        at = await DriveCpuTimedAsync(h, engine, 90, 5, at);

        Assert.Single(h.Deliverer.Outcomes);
        Assert.Empty(h.Resolutions);
    }

    [Fact]
    public async Task Cpu_SixteenMinutesUnderTheBar_ResolvesOnce_AndTheNextIncidentPagesAgain()
    {
        /* #7085 verify 2: the same shape with 16 minutes under the bar in between: two pages, one Resolved between. Fifteen
           minutes of samples under the bar is not yet fifteen minutes of CPU under the bar (the first clear sample starts the run). */
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        var engine = h.Build();

        var at = await DriveCpuTimedAsync(h, engine, 90, 5, Harness.SampleBase);
        at = await DriveCpuTimedAsync(h, engine, 70, 15, at);
        Assert.Single(h.Deliverer.Outcomes);
        Assert.Empty(h.Resolutions);

        at = await DriveCpuTimedAsync(h, engine, 70, 1, at);
        var resolution = Assert.Single(h.Resolutions);
        Assert.Equal("CPU Resolved", resolution.Title);

        at = await DriveCpuTimedAsync(h, engine, 70, 1, at);
        Assert.Single(h.Resolutions);

        at = await DriveCpuTimedAsync(h, engine, 90, 5, at);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Single(h.Resolutions);
    }

    [Fact]
    public async Task Cpu_AFourSampleSpike_DoesNotPage()
    {
        /* #7085 verify 3: three samples used to open an incident; four still do not. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        var engine = h.Build();

        var at = await DriveCpuTimedAsync(h, engine, 99, AlertEngine.SqlCpuBreachSamples - 1, Harness.SampleBase);
        at = await DriveCpuTimedAsync(h, engine, 30, 20, at);

        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.Resolutions);
    }

    [Fact]
    public async Task Cpu_SustainedWarningThatRisesToCritical_PagesTwice_AndADropBackToWarningAddsNothing()
    {
        /* #7085 verify 4: open at Warning, rise to Critical (page two), fall back to Warning and rise again: nothing more. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        var engine = h.Build();

        var at = await DriveCpuTimedAsync(h, engine, 90, 5, Harness.SampleBase);
        Assert.Single(h.Deliverer.Outcomes);
        at = await DriveCpuTimedAsync(h, engine, 90, 12, at);
        Assert.Single(h.Deliverer.Outcomes);

        at = await DriveCpuTimedAsync(h, engine, 97, 1, at);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Equal(AlertSeverityLevel.Critical, h.Deliverer.Outcomes[1].Severity);

        at = await DriveCpuTimedAsync(h, engine, 90, 12, at);
        at = await DriveCpuTimedAsync(h, engine, 97, 12, at);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Empty(h.Resolutions);
    }

    [Fact]
    public async Task Cpu_AStandingIncidentPastTheCooldown_IsNotRemindedOf()
    {
        /* #7085: a held incident pages once. Before, every 5-minute cooldown that elapsed on a still-breaching sample
           delivered another page for the same incident. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        var engine = h.Build();

        await DriveCpuTimedAsync(h, engine, 90, 40, Harness.SampleBase);

        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task Cpu_AnIncidentOpenBeforeARestart_IsNotPagedAgainAfterTheCooldown()
    {
        /* #7085 and the restart seed: the persisted Firing bit restores an open incident, and the alert history says its page was
           delivered. The first fire it judges only learns the tier, so neither the restart nor the cooldown after it re-pages. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;

        var at = await DriveCpuTimedAsync(h, h.Build(), 90, 5, Harness.SampleBase);
        Assert.Single(h.Deliverer.Outcomes);

        h.OpenFireReader = HistoryOfPages((at, AlertSeverityLevel.Warning));
        var restarted = h.Build();
        at = await DriveCpuTimedAsync(h, restarted, 90, 20, at);
        Assert.Single(h.Deliverer.Outcomes);

        at = await DriveCpuTimedAsync(h, restarted, 97, 1, at);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task Cpu_AnIncidentOpenedUnderSuppression_PagesOnceAfterARestart()
    {
        /* #7085 review: the gate advances under suppression, so the persisted Firing bit says "open" for an incident nobody was paged
           for. The history holds no delivered High CPU row, so the first unsuppressed breach after the restart is the opening page,
           and the incident stays at that one page. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        h.OpenFireReader = HistoryOfPages();

        var at = await DriveCpuTimedAsync(h, h.Build(), 90, 5, Harness.SampleBase, suppressed: true);
        Assert.Empty(h.Deliverer.Outcomes);
        Assert.True(Assert.Single(h.StateStore.Persistence).Value.State.Firing);

        var restarted = h.Build();
        at = await DriveCpuTimedAsync(h, restarted, 90, 20, at);

        var page = Assert.Single(h.Deliverer.Outcomes);
        Assert.False(page.Context!.EscalationBypassesCooldown);
    }

    [Fact]
    public async Task Cpu_AnOlderUnresolvedCriticalRow_DoesNotStandForAnIncidentOpenedUnderSuppression()
    {
        /* #7085: Monday's incident paged Critical and its clear completed under suppression, which writes no CPU Resolved row, so its
           fire row still looks open. Friday's incident opens under suppression, the service restarts and suppression ends while it
           still breaches. The seed counts only the rows of the incident that is open now: the old Critical is not its page, so the
           first unsuppressed breaching sample pages once. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        h.OpenFireReader = HistoryOfPages((Harness.SampleBase.AddDays(-4), AlertSeverityLevel.Critical));

        var at = await DriveCpuTimedAsync(h, h.Build(), 90, 5, Harness.SampleBase, suppressed: true);
        Assert.Empty(h.Deliverer.Outcomes);

        var restarted = h.Build();
        at = await DriveCpuTimedAsync(h, restarted, 90, 20, at);

        var page = Assert.Single(h.Deliverer.Outcomes);
        Assert.False(page.Context!.EscalationBypassesCooldown);
    }

    [Fact]
    public async Task Cpu_AWarningPagedLongBeforeARestart_StillPagesTheCriticalThatFollows()
    {
        /* #7085 review: the Warning page is 90 minutes old, older than the one-cooldown window the tier seed reads, so only the open
           incident's own delivered rows can say it was paged. The first sample after the restart is already Critical: an escalation. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;

        var engine = h.Build();
        var at = await DriveCpuTimedAsync(h, engine, 90, 5, Harness.SampleBase);
        Assert.Single(h.Deliverer.Outcomes);
        var pagedAt = at;
        at = await DriveCpuTimedAsync(h, engine, 90, 90, at);
        Assert.Single(h.Deliverer.Outcomes);

        h.OpenFireReader = HistoryOfPages((pagedAt, AlertSeverityLevel.Warning));
        h.EscalationSeedReader = (_, _) => Task.FromResult<AlertSeverityLevel?>(null);
        var restarted = h.Build();
        at = await DriveCpuTimedAsync(h, restarted, 97, 1, at);

        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        var escalation = h.Deliverer.Outcomes[1];
        Assert.Equal(AlertSeverityLevel.Critical, escalation.Severity);
        Assert.True(escalation.Context!.EscalationBypassesCooldown);
    }

    [Fact]
    public async Task Cpu_AClearHoldOnLocalClockStamps_IsMeasuredOnTheSweepsUtcClock_NotOnTheStampsDifference()
    {
        /* #7085 review: a row from before V134 carries only the target's LOCAL clock. Across a spring-forward gap its stamps jump an
           hour, which used to complete the fifteen-minute hold after two real minutes. With no UTC instant the hold runs on the sweep's
           clock, so the stamps' jump changes nothing: fifteen real minutes under the bar, then the Resolved. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        var engine = h.Build();

        var at = await DriveCpuTimedAsync(h, engine, 90, 5, Harness.SampleBase);
        Assert.Single(h.Deliverer.Outcomes);

        var utc = at;
        var local = at;
        for (var i = 1; i <= 15; i++)
        {
            utc = utc.AddMinutes(1);
            h.Now = utc;
            local = i == 3 ? local.AddMinutes(61) : local.AddMinutes(1);
            await engine.EvaluateServerAsync(Harness.Snapshot(sqlCpu: 70, totalCpu: 30, cpuSampleTime: local, localStampOnly: true));
        }

        Assert.Empty(h.Resolutions);

        utc = utc.AddMinutes(1);
        h.Now = utc;
        await engine.EvaluateServerAsync(Harness.Snapshot(sqlCpu: 70, totalCpu: 30, cpuSampleTime: local.AddMinutes(1), localStampOnly: true));
        Assert.Single(h.Resolutions);
    }

    [Fact]
    public void CpuGateDefaults_AreDerivedFromTheSampleCadence()
    {
        /* The numbers are a real decision, so they are pinned rather than left to drift silently. Five
           breaching samples at the ~60-second SCHEDULER_MONITOR cadence is about five minutes (#7085: three
           still paged on isolated spikes of one to six minutes), and an open incident clears only after
           fifteen minutes of sample time under the bar (the 22-pages-in-three-mornings flap closed on two). */
        Assert.Equal(5, AlertEngine.SqlCpuBreachSamples);
        Assert.Equal(TimeSpan.FromMinutes(15), AlertEngine.SqlCpuClearHold);
        /* The PostgreSQL target gate keeps its own numbers (#7085 changed only the SQL Server arm). */
        Assert.Equal(3, AlertEngine.CpuBreachSamples);
        Assert.Equal(2, AlertEngine.CpuClearSamples);

        /* The persisted subject is the metric an operator already knows, not a second spelling of it. */
        Assert.Equal("High CPU", AlertEngine.CpuPersistenceMetric);
    }

    /* ---------------- mute ---------------- */

    [Fact]
    public async Task MutedAlert_IsDeliveredFlaggedMuted_AndStampsTheCooldown()
    {
        /* Lite AlertEngine.cs:74-98 — the mute check resolves BEFORE the stamp (:76), the email
           service is still called with muted: true (:97) so history records the muted fire. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        h.Muted = true;
        var engine = h.Build();

        var at = await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 90, samples: AlertEngine.SqlCpuBreachSamples, from: Harness.SampleBase);
        Assert.True(Assert.Single(h.Deliverer.Outcomes).Muted);

        /* Unmuting inside the cooldown does not re-fire — the muted fire stamped it (:76). */
        h.Muted = false;
        h.Now = h.Now.AddMinutes(1);
        await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 90, samples: 1, from: at);
        Assert.Single(h.Deliverer.Outcomes);
    }

    /* ---------------- the clear of an event alert (#13784) ---------------- */

    /// <summary>One minute per character: "E3 q2" is EEEqq.</summary>
    private static string PerMinute(string parts) => string.Concat(parts.Split(' ').Select(p =>
        new string(p[0], int.Parse(p[1..], System.Globalization.CultureInfo.InvariantCulture))));

    /// <summary>
    /// An open alert clears only once a run read the events' database after the last event. One run a minute, and each part of
    /// <paramref name="billing"/> and <paramref name="crm"/> is that database's result for so many minutes: E an event, q quiet, x not read,
    /// d no longer listed, - no run at all. An event stays in the alert's window for 5 minutes here, as long as the cooldown. The last two
    /// numbers are the pages for blocking and for deadlocks: events that arrive while a clear waits are a new page.
    /// </summary>
    [Theory]
    [InlineData("E1 q10", "q11", 1, 5, null, 1, 1)]
    [InlineData("E1 -40", "q1 -40", 1, 35, "run for 30 minutes", 1, 1)]
    [InlineData("E1 x40", "q41", 1, 35, "did not read Billing for 30 minutes", 1, 1)]
    [InlineData("E1 -9 q2", "q1 -9 q2", 1, 10, null, 1, 1)]
    [InlineData("E1 x9 q2", "q12", 1, 10, null, 1, 1)]
    [InlineData("E1 x9 E1 q9", "q20", 1, 15, null, 2, 2)]                                  /* The late run delivered another event. */
    [InlineData("E1 x9 d3", "q13", 1, 10, null, 1, 1)]
    [InlineData("E1 x40", "E1 q40", 2, 35, "did not read Billing for 30 minutes", 1, 1)]   /* Only together over the bar, one read. */
    [InlineData("E3 x40", "E6 x37", 2, 39, "did not read Billing, Crm for 30 minutes", 2, 1)]
    [InlineData("E3 x9 q30", "E6 x37", 2, 39, "did not read Crm for 30 minutes", 2, 1)]    /* Billing came back, Crm did not. */
    [InlineData("E1 x20 q20", "E1 q20 x20", 2, 21, null, 1, 1)]                            /* They take turns. */
    [InlineData("E1 x40", "q31 E1 q10", 1, 36, "did not read Billing for 30 minutes", 2, 2)]    /* Crm held the alert past Billing's limit. */
    [InlineData("E1 x40", "q20 E1 q19", 1, 35, "did not read Billing for 30 minutes", 2, 2)]
    public async Task EventAlerts_ClearOnlyOnAReadAfterTheLastEvent(
        string billing, string crm, int threshold, int clearsAt, string? reason, int blockingPages, int deadlockPages)
    {
        var results = new Dictionary<string, string>(StringComparer.Ordinal) { ["Billing"] = PerMinute(billing), ["Crm"] = PerMinute(crm) };
        foreach (var metric in new[] { "Blocking Detected", "Deadlocks Detected" })
        {
            var h = new Harness();
            h.Settings.BlockingEnabled = metric == "Blocking Detected";
            h.Settings.DeadlockEnabled = !h.Settings.BlockingEnabled;
            h.Settings.BlockingCountThreshold = h.Settings.DeadlockCountThreshold = threshold;
            var reach = new PerformanceMonitor.Collectors.SnapshotPassReach();
            /* The blocking snapshot has never run: it does not read each database. */
            h.Adapter.CollectorReadsOf = c => c == "dmv_blocking_snapshot"
                ? new CollectorReads(c, null, 1)
                : new CollectorReads(c, reach.NewestRead(1), 1, reach.DatabaseReads(1));
            var engine = h.Build();
            var start = h.Now;
            var events = new List<(DateTime At, string Database)>();
            int? cleared = null;
            for (var minute = 0; minute < 70 && cleared is null; minute++)
            {
                /* The last state goes on. */
                char At(string database) => results[database][Math.Min(minute, results[database].Length - 1)];
                var run = start.AddMinutes(minute);
                h.Now = run.AddSeconds(10);
                if (At("Billing") != '-')
                {
                    events.AddRange(results.Keys.Where(d => At(d) == 'E').Select(d => (run, d)));
                    reach.PassEnded(1, results.Keys.Where(d => At(d) != 'd').ToList(), results.Keys.Where(d => At(d) is 'E' or 'q').ToList(), run, storedRows: false);
                }

                h.Adapter.Blocking.Clear();
                h.Adapter.Deadlocks.Clear();
                foreach (var (at, database) in events.Where(e => e.At > run.AddMinutes(-5)))
                {
                    var blocked = BlockingRow((database == "Crm" ? 200 : 100) + (int)(at - start).TotalMinutes);
                    blocked.DatabaseName = database;
                    blocked.EventTime = at.AddMinutes(-1);
                    blocked.WaitTimeMs = 20_000;
                    h.Adapter.Blocking.Add(blocked);
                    var deadlock = DeadlockRow(database);
                    deadlock.NewestSampleUtc = at;
                    h.Adapter.Deadlocks.Add(deadlock);
                }

                await engine.EvaluateServerAsync(Harness.Snapshot());
                cleared = h.Resolutions.Count > 0 ? minute : null;
            }

            Assert.Equal((metric, (int?)clearsAt), (metric, cleared));
            Assert.Equal((metric, metric == "Blocking Detected" ? blockingPages : deadlockPages), (metric, h.Deliverer.Outcomes.Count));
            var resolution = Assert.Single(h.Resolutions);
            Assert.Equal(metric == "Blocking Detected" ? "Blocking Cleared" : "Deadlocks Cleared", resolution.Title);
            Assert.Equal((metric, reason is not null), (metric, resolution.NotRechecked));
            Assert.Contains(reason ?? (metric == "Blocking Detected" ? "last 60 minutes" : "No deadlocks in the last hour"), resolution.Message, StringComparison.Ordinal);

            /* Closed: a further quiet check asks nothing and says nothing. */
            var asked = h.Adapter.CollectorReadsAsked;
            h.Adapter.Blocking.Clear();
            h.Adapter.Deadlocks.Clear();
            await engine.EvaluateServerAsync(Harness.Snapshot());
            Assert.Equal(asked, h.Adapter.CollectorReadsAsked);
            Assert.Single(h.Resolutions);
        }
    }

    /// <summary>
    /// What ends or holds an open Blocking Detected alert while the blocked process collector stands still. A held alert saves one thing,
    /// once: that its clear waits.
    /// </summary>
    [Theory]
    [InlineData("nothing", 1, false, null)]
    [InlineData("nothing", 60, false, null)]
    [InlineData("nothing, 31 minutes later", 1, true, "for 30 minutes")]
    [InlineData("nothing, 31 minutes later", 60, false, null)]                 /* Two intervals of an hourly collector. */
    [InlineData("nothing, 121 minutes later", 60, true, "for 120 minutes")]
    [InlineData("the snapshot runs", 1, true, "last 60 minutes")]
    [InlineData("the threshold is raised", 1, true, "last 60 minutes")]
    [InlineData("the database is excluded", 1, true, "last 60 minutes")]
    [InlineData("nothing from the snapshot, which alone saw it, 31 minutes later", 1, true, "no successful dmv_blocking_snapshot run for 30 minutes")]
    [InlineData("the threshold is raised after two databases took turns", 1, true, "last 60 minutes")]
    [InlineData("the last run started during the check", 1, false, null)]
    public async Task Blocking_AStoppedCollector_HoldsTheAlert_UnlessTheFallbackOrASettingEndsIt(string change, int cadence, bool clears, string? text)
    {
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        var before = h.Now.AddSeconds(-5);
        var snapshotRun = before;
        var onlySnapshotSawIt = change.Contains("which alone saw it", StringComparison.Ordinal);
        h.Adapter.CollectorReadsOf = c => new CollectorReads(c, c == "dmv_blocking_snapshot" ? snapshotRun : onlySnapshotSawIt ? h.Now : before, cadence);
        if (change == "the last run started during the check")
        {
            before = h.Now.AddSeconds(5);
            h.Adapter.OnBlockingFetch = () => h.Now = h.Now.AddSeconds(10);
        }

        var engine = h.Build();
        h.Adapter.Blocking.Add(BlockingRow(55, onlySnapshotSawIt ? BlockedProcessAlertRow.DmvSnapshotSource : BlockedProcessAlertRow.XeReportSource, "Billing"));
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);
        var tookTurns = change.Contains("took turns", StringComparison.Ordinal);
        if (tookTurns)
        {
            h.Adapter.Blocking.Clear();
            h.Adapter.Blocking.Add(BlockingRow(56, database: "Crm"));
            await engine.EvaluateServerAsync(Harness.Snapshot());
        }

        var saved = h.StateStore.SavedEdge.Count;

        h.Now = h.Now.AddMinutes(60);
        h.Adapter.Blocking.Clear();
        snapshotRun = change == "the snapshot runs" ? h.Now.AddSeconds(-5) : before;
        h.Settings.BlockingCountThreshold = tookTurns ? 2 : change == "the threshold is raised" ? 5 : 1;
        if (change == "the database is excluded")
        {
            h.Settings.ExcludedDatabasesList.Add("Billing");
        }

        var server = Harness.Snapshot();
        await engine.EvaluateServerAsync(server);
        if (change.StartsWith("nothing", StringComparison.Ordinal))
        {
            Assert.Empty(h.Resolutions);
            Assert.Equal((server.ServerKey, "Blocking Clear Waiting", 1), Assert.Single(h.StateStore.SavedEdge.Skip(saved)));
            await engine.EvaluateServerAsync(server);
            Assert.Single(h.StateStore.SavedEdge.Skip(saved));
            if (change != "nothing")
            {
                h.Now = h.Now.AddMinutes(change.Contains("121", StringComparison.Ordinal) ? 121 : 31);
                await engine.EvaluateServerAsync(server);
            }
        }

        Assert.Equal(clears ? 1 : 0, h.Resolutions.Count);
        if (text is not null)
        {
            Assert.Contains(text, h.Resolutions[0].Message, StringComparison.Ordinal);
        }
    }

    /// <summary>
    /// The minutes at which an alert pages while no collector run follows. Each part of <paramref name="steps"/> is a check: its minute and
    /// the numbers of the events in the window. A window under the bar is a clear that waits, and what comes after it is a new episode.
    /// </summary>
    [Theory]
    [InlineData("Blocking Detected", 1, 5, "0:1-5 60: 80:6-9", "0 80")]
    [InlineData("Deadlocks Detected", 1, 5, "0:1-1 60: 80:2-16", "0 80")]
    [InlineData("Deadlocks Detected", 1, 5, "0:1-25 60: 80:26-50", "0 80")]            /* A second storm after a Critical page. */
    [InlineData("Blocking Detected", 1, 90, "0:1-5 60: 80:6-9 91:6-9", "0 91")]        /* The cooldown still applies. */
    [InlineData("Deadlocks Detected", 1, 90, "0:1-25 60: 80:26-50 91:26-50", "0 91")]
    [InlineData("Blocking Detected", 1, 5, "0:1-5 60: 80:1-5", "0")]                   /* The waits already paged. */
    [InlineData("Blocking Detected", 2, 5, "0:1-2 6:2-2 7:2-3 13:2-3", "0 7")]         /* One check under a bar of 2, then one more event. */
    [InlineData("Deadlocks Detected", 2, 5, "0:1-2 6:2-2 7:2-3 13:2-3", "0 7")]
    public async Task EventAlerts_EventsAfterAWaitingClear_PageAsANewEpisode(string metric, int threshold, int cooldown, string steps, string pagesAt)
    {
        var h = new Harness();
        h.Settings.BlockingEnabled = metric == "Blocking Detected";
        h.Settings.DeadlockEnabled = !h.Settings.BlockingEnabled;
        h.Settings.BlockingCountThreshold = h.Settings.DeadlockCountThreshold = threshold;
        h.Settings.CooldownMinutes = cooldown;
        var start = h.Now;
        h.Adapter.CollectorReadsOf = c => new CollectorReads(c, start.AddSeconds(-5), 60);
        var engine = h.Build();
        var firstSeen = new Dictionary<int, DateTime>();
        var pages = new List<int>();
        foreach (var step in steps.Split(' ').Select(s => s.Split(':')))
        {
            var minute = int.Parse(step[0], System.Globalization.CultureInfo.InvariantCulture);
            h.Now = start.AddMinutes(minute);
            h.Adapter.Blocking.Clear();
            h.Adapter.Deadlocks.Clear();
            var range = step[1].Split('-', StringSplitOptions.RemoveEmptyEntries).Select(n => int.Parse(n, System.Globalization.CultureInfo.InvariantCulture)).ToList();
            for (var id = range.FirstOrDefault(); range.Count > 0 && id <= range[1]; id++)
            {
                firstSeen.TryAdd(id, h.Now);
                var blocked = BlockingRow(100 + id);
                blocked.EventTime = firstSeen[id];
                h.Adapter.Blocking.Add(blocked);
                var deadlock = DeadlockRow();
                deadlock.NewestSampleUtc = firstSeen[id];
                h.Adapter.Deadlocks.Add(deadlock);
            }

            var before = h.Deliverer.Outcomes.Count;
            await engine.EvaluateServerAsync(Harness.Snapshot());
            pages.AddRange(Enumerable.Repeat(minute, h.Deliverer.Outcomes.Count - before));
        }

        Assert.Equal(pagesAt, string.Join(' ', pages));
        Assert.Empty(h.Resolutions);
    }

    /// <summary>
    /// An alert whose clear waited at a restart ends as it would have without one: with a run, with the reason, or with a new page, also when
    /// the first check already finds the new events. The events of an alert whose clear did not wait stay quiet after a restart.
    /// </summary>
    [Theory]
    [InlineData("Blocking Detected", "a run", "last 60 minutes")]
    [InlineData("Deadlocks Detected", "a run", "No deadlocks in the last hour")]
    [InlineData("Blocking Detected", "nothing", "for 30 minutes")]
    [InlineData("Deadlocks Detected", "nothing", "for 30 minutes")]
    [InlineData("Blocking Detected", "new events", null)]
    [InlineData("Deadlocks Detected", "new events", null)]
    [InlineData("Blocking Detected", "new events at the first check", null)]
    [InlineData("Deadlocks Detected", "new events at the first check", null)]
    [InlineData("Blocking Detected", "the same events and no wait", null)]
    [InlineData("Deadlocks Detected", "the same events and no wait", null)]
    [InlineData("Blocking Detected", "switched off and on, then new events", null)]
    [InlineData("Deadlocks Detected", "switched off and on, then new events", null)]
    [InlineData("Blocking Detected", "only the report runs", "no successful dmv_blocking_snapshot run for 30 minutes")]
    [InlineData("Blocking Detected", "only the snapshot runs, on Azure", "no successful blocked_process_report run for 30 minutes")]
    [InlineData("Blocking Detected", "a pass that misses Billing", "the blocked_process_report runs did not read Billing for 30 minutes")]
    [InlineData("Deadlocks Detected", "a pass that misses Billing", "the deadlocks runs did not read Billing for 30 minutes")]
    [InlineData("Blocking Detected", "a run that misses only an excluded database", "last 60 minutes")]
    [InlineData("Deadlocks Detected", "a run that misses only an excluded database", "No deadlocks in the last hour")]
    public async Task EventAlerts_ARestartWhileAClearWaits_KeepsTheAlertOpen(string metric, string then, string? text)
    {
        var h = new Harness();
        h.Settings.BlockingEnabled = metric == "Blocking Detected";
        h.Settings.DeadlockEnabled = !h.Settings.BlockingEnabled;
        var run = h.Now.AddSeconds(-5);
        var stopped = then switch
        {
            "only the report runs" => "dmv_blocking_snapshot",
            "only the snapshot runs, on Azure" => "blocked_process_report",
            _ => null,
        };
        var missesBilling = then.Contains("misses", StringComparison.Ordinal);
        var firstRun = run;
        h.Adapter.CollectorReadsOf = c => new CollectorReads(c, c == stopped ? firstRun : run, 1,
            missesBilling && c != "dmv_blocking_snapshot" ? new Dictionary<string, DateTime?> { ["Billing"] = null, ["Crm"] = run } : null);
        var server = Harness.Snapshot(isAzureSqlDb: missesBilling || stopped == "blocked_process_report");
        h.Adapter.Blocking.Add(BlockingRow(55));
        h.Adapter.Deadlocks.Add(DeadlockRow());
        var first = h.Build();
        await first.EvaluateServerAsync(server);
        Assert.Single(h.Deliverer.Outcomes);

        var waits = then != "the same events and no wait";
        void NewEvents()
        {
            h.Adapter.Blocking.Add(LaterBlockingRow(77));
            h.Adapter.Deadlocks.Add(DeadlockRow());
        }

        if (waits)
        {
            h.Now = h.Now.AddMinutes(60);
            h.Adapter.Blocking.Clear();
            h.Adapter.Deadlocks.Clear();
        }

        await first.EvaluateServerAsync(server);
        h.Now = h.Now.AddMinutes(6);
        if (then == "new events at the first check")
        {
            NewEvents();
        }

        var restarted = h.Build();
        await restarted.EvaluateServerAsync(server);
        Assert.Empty(h.Resolutions);
        if (then == "a run that misses only an excluded database")
        {
            h.Settings.ExcludedDatabasesList.Add("Billing");
        }

        if (stopped is not null || then == "a pass that misses Billing")
        {
            h.Now = h.Now.AddMinutes(2);
            run = h.Now.AddSeconds(-5);
            await restarted.EvaluateServerAsync(server);
            Assert.Empty(h.Resolutions);
        }

        h.Now = h.Now.AddMinutes(text?.Contains("30 minutes", StringComparison.Ordinal) == true ? 31 : 2);
        run = then != "nothing" && text is not null ? h.Now.AddSeconds(-5) : run;
        if (then == "switched off and on, then new events")
        {
            h.Settings.BlockingEnabled = h.Settings.DeadlockEnabled = false;
            await restarted.EvaluateServerAsync(server);
            h.Settings.BlockingEnabled = metric == "Blocking Detected";
            h.Settings.DeadlockEnabled = !h.Settings.BlockingEnabled;
        }

        if (then.EndsWith("new events", StringComparison.Ordinal))
        {
            NewEvents();
        }

        await restarted.EvaluateServerAsync(server);
        await restarted.EvaluateServerAsync(server);
        Assert.Equal(text is null && waits ? 2 : 1, h.Deliverer.Outcomes.Count);
        Assert.Equal(text is null ? 0 : 1, h.Resolutions.Count);
        if (text is not null)
        {
            Assert.Contains(text, h.Resolutions[0].Message, StringComparison.Ordinal);
        }

        /* Written when the wait starts and when it ends, not at each check and not by the restart. */
        Assert.Equal(waits ? "1 0" : "", string.Join(' ', h.StateStore.SavedEdge.Where(s => s.Metric.EndsWith("Clear Waiting", StringComparison.Ordinal)).Select(s => s.Watermark)));
    }

    /// <summary>
    /// The PostgreSQL checks keep their watermark and wait marks in the rows of the same names. After a restart the engine neither opens and
    /// clears an alert from them nor saves over them.
    /// </summary>
    [Theory]
    [InlineData("Blocking Detected")]
    [InlineData("Deadlocks Detected")]
    public async Task EventAlerts_OfAPostgreSqlServer_AreLeftToItsOwnChecks(string metric)
    {
        var h = new Harness();
        h.Adapter.CollectorReadsOf = c => new CollectorReads(c, null, 1);
        h.StateStore.EdgeWatermarks[(Key, metric)] = 3;
        h.StateStore.EdgeWatermarks[(Key, AlertEngine.BlockingLongWaitMetric)] = 70;
        h.StateStore.EdgeWatermarks[(Key, AlertEngine.BlockingCountWaitMetric)] = 80;
        var rows = h.StateStore.EdgeWatermarks.ToList();

        var engine = h.Build();
        foreach (var minutes in new[] { 0, 10, 31, 31 })
        {
            h.Now = h.Now.AddMinutes(minutes);
            await engine.EvaluateServerAsync(Harness.Snapshot() with { IsPostgreSql = true });
        }

        Assert.Empty(h.Resolutions);
        Assert.Empty(h.StateStore.SavedEdge);
        Assert.Equal(rows, h.StateStore.EdgeWatermarks.ToList());
    }

    /// <summary>
    /// A new blocking episode of waits that do not page keeps the old alert open, across a restart too. It ends with one Cleared, and the next
    /// new wait pages even when it takes the place of another one, so that the count does not rise.
    /// </summary>
    [Theory]
    [InlineData("3 short waits", true, "quiet")]
    [InlineData("3 short waits", false, "quiet")]
    [InlineData("3 short waits", true, "a new wait in place of one")]
    [InlineData("3 short waits", false, "a new wait in place of one")]
    [InlineData("the paged waits", true, "quiet")]
    [InlineData("the paged waits", true, "a new wait in place of one")]
    public async Task Blocking_AnEpisodeThatDoesNotPage_StaysOpen_AndTheNextNewWaitPages(string back, bool restart, string then)
    {
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingCountThreshold = 3;
        var run = h.Now.AddSeconds(-5);
        h.Adapter.CollectorReadsOf = c => new CollectorReads(c, run, 1);
        void Window(int firstSpid, int waits, long waitMs)
        {
            h.Adapter.Blocking.Clear();
            for (var spid = firstSpid; spid < firstSpid + waits; spid++)
            {
                var row = BlockingRow(spid);
                row.WaitTimeMs = waitMs;
                h.Adapter.Blocking.Add(row);
            }
        }

        var engine = h.Build();
        Window(51, 5, 20_000);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        h.Now = h.Now.AddMinutes(60);
        h.Adapter.Blocking.Clear();
        await engine.EvaluateServerAsync(Harness.Snapshot());

        h.Now = h.Now.AddMinutes(20);
        if (back == "the paged waits")
        {
            Window(51, 3, 20_000);
        }
        else
        {
            Window(71, 3, 5_000);
        }

        await engine.EvaluateServerAsync(Harness.Snapshot());
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);
        if (restart)
        {
            engine = h.Build();
            await engine.EvaluateServerAsync(Harness.Snapshot());
        }

        h.Now = h.Now.AddMinutes(10);
        run = h.Now.AddSeconds(-5);
        if (then == "quiet")
        {
            h.Adapter.Blocking.Clear();
        }
        else
        {
            h.Adapter.Blocking[0] = LaterBlockingRow(91);
        }

        await engine.EvaluateServerAsync(Harness.Snapshot());
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(then == "quiet" ? (1, 1) : (2, 0), (h.Deliverer.Outcomes.Count, h.Resolutions.Count));
    }

    /// <summary>
    /// A stale blocking snapshot ends an open Blocking Wait Time alert when a later run stored nothing. With no later run the alert stays open
    /// until 30 minutes after the snapshot went stale.
    /// </summary>
    [Theory]
    [InlineData(true, 10, "back under 60s", false)]
    [InlineData(false, 10, null, false)]
    [InlineData(false, 45, "could not be re-checked", true)]
    public async Task BlockingWait_AStaleSnapshot_ClearsOnlyAfterALaterRun(bool laterRun, int minutesLater, string? text, bool notRechecked)
    {
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = 60;
        var snapshot = h.Now.AddSeconds(-5);
        h.Adapter.CollectorReadsOf = c => new CollectorReads(c, laterRun ? snapshot.AddMinutes(1) : snapshot, 1);
        h.Adapter.BlockingWait = new CurrentBlockingWaitResult(snapshot, 600_000, 2, true, 1);
        var engine = h.Build();
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal("Blocking Wait Time", Assert.Single(h.Deliverer.Outcomes).MetricName);

        h.Now = h.Now.AddMinutes(minutesLater);
        h.Adapter.BlockingWait = h.Adapter.BlockingWait with { SnapshotIsFresh = false };
        await engine.EvaluateServerAsync(Harness.Snapshot());
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(text is null ? 0 : 1, h.Resolutions.Count);
        if (text is not null)
        {
            Assert.Contains(text, h.Resolutions[0].Message, StringComparison.Ordinal);
            Assert.Equal(notRechecked, h.Resolutions[0].NotRechecked);
        }
    }

    /// <summary>
    /// #13667: on Azure SQL Database one run can miss the database that was blocked, and a quiet snapshot of another database, or a stale one,
    /// says nothing about it. The alert clears once that database was read. An engine whose run reads the whole server clears at once.
    /// </summary>
    [Theory]
    [InlineData(true, false)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    public async Task BlockingWait_StaysOpenUntilTheBlockedDatabaseWasReadAgain(bool azure, bool stale)
    {
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = 60;
        var blockedAt = h.Now.AddSeconds(-5);
        var newestRun = blockedAt;
        var shopRead = blockedAt;
        h.Adapter.CollectorReadsOf = c => new CollectorReads(c, newestRun, 1,
            azure ? new Dictionary<string, DateTime?> { ["shop"] = shopRead, ["ledger"] = newestRun } : null);
        h.Adapter.BlockingWait = new CurrentBlockingWaitResult(blockedAt, 600_000, 2, true, 1) { BlockedDatabases = azure ? ["shop"] : [] };
        var engine = h.Build();
        await engine.EvaluateServerAsync(Harness.Snapshot(isAzureSqlDb: azure));
        Assert.Equal("Blocking Wait Time", Assert.Single(h.Deliverer.Outcomes).MetricName);

        h.Now = h.Now.AddMinutes(5);
        newestRun = h.Now.AddSeconds(-5);
        h.Adapter.BlockingWait = stale
            ? h.Adapter.BlockingWait with { SnapshotIsFresh = false }
            : new CurrentBlockingWaitResult(newestRun, 1_000, 1, true, 1) { BlockedDatabases = azure ? ["ledger"] : [] };
        await engine.EvaluateServerAsync(Harness.Snapshot(isAzureSqlDb: azure));
        Assert.Equal(azure ? 0 : 1, h.Resolutions.Count);

        /* A run that ends while the snapshot is read is not in that snapshot, so it is no proof for this check. */
        h.Adapter.DuringBlockingWaitRead = () => shopRead = newestRun;
        await engine.EvaluateServerAsync(Harness.Snapshot(isAzureSqlDb: azure));
        Assert.Equal(azure ? 0 : 1, h.Resolutions.Count);

        await engine.EvaluateServerAsync(Harness.Snapshot(isAzureSqlDb: azure));
        Assert.Single(h.Resolutions);
    }

    /// <summary>
    /// #13667: a restart forgets which database was blocked. On Azure SQL Database the open alert then clears once every listed database was
    /// read after the restart, or at the 30-minute limit. An engine whose run reads the whole server clears at once.
    /// </summary>
    [Theory]
    [InlineData(true, false, 5, false)]
    [InlineData(true, true, 5, true)]
    [InlineData(true, false, 31, true)]
    [InlineData(false, false, 5, true)]
    public async Task BlockingWait_AfterARestart_ClearsOnceEveryDatabaseWasRead(bool azure, bool ledgerRead, int minutesLater, bool clears)
    {
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = 60;
        var beforeRestart = h.Now.AddSeconds(-5);
        var newestRun = beforeRestart;
        var ledgerReadAt = beforeRestart;
        h.Adapter.CollectorReadsOf = c => new CollectorReads(c, newestRun, 1,
            azure ? new Dictionary<string, DateTime?> { ["shop"] = newestRun, ["ledger"] = ledgerReadAt } : null);
        h.Adapter.BlockingWait = new CurrentBlockingWaitResult(beforeRestart, 600_000, 2, true, 1) { BlockedDatabases = azure ? ["shop"] : [] };
        await h.Build().EvaluateServerAsync(Harness.Snapshot(isAzureSqlDb: azure));
        Assert.Equal("Blocking Wait Time", Assert.Single(h.Deliverer.Outcomes).MetricName);

        /* The first check after the restart comes before any new run: the last snapshot is stale and nothing was read again. */
        h.Now = h.Now.AddMinutes(5);
        var restarted = h.Build();
        h.Adapter.BlockingWait = h.Adapter.BlockingWait with { SnapshotIsFresh = false };
        await restarted.EvaluateServerAsync(Harness.Snapshot(isAzureSqlDb: azure));
        Assert.Empty(h.Resolutions);

        h.Now = h.Now.AddMinutes(minutesLater);
        newestRun = h.Now.AddSeconds(-5);
        if (ledgerRead)
        {
            ledgerReadAt = newestRun;
        }

        await restarted.EvaluateServerAsync(Harness.Snapshot(isAzureSqlDb: azure));
        Assert.Equal(clears ? 1 : 0, h.Resolutions.Count);
    }

    /// <summary>#13667: session 82 blocked in one database and session 82 blocking in another are two waits of one session each, not a chain.</summary>
    [Theory]
    [InlineData("shop", "ledger", 1)]
    [InlineData("", "", 2)]
    public async Task Blocking_TheLongestChain_StaysInsideOneSessionScope(string first, string second, int chain)
    {
        var h = NewDefaultsHarness();
        h.Settings.BlockingCountThreshold = 2;
        BlockedProcessAlertRow Row(int blocked, int blocking, string scope)
        {
            var row = TimedBlockingRow(blocked, 2_000);
            row.BlockingSpid = blocking;
            row.SessionScope = scope;
            return row;
        }

        h.Adapter.Blocking.Add(Row(82, 60, first));
        h.Adapter.Blocking.Add(Row(90, 82, second));
        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        var held = Assert.Single(h.Deliverer.Outcomes);
        Assert.Contains($"longest chain {chain}", held.Hold!.Reason, StringComparison.Ordinal);
    }

    /* ---------------- blocking ---------------- */

    [Fact]
    public async Task Blocking_EdgeTrigger_FiresOnNewEventsOnly_AndPersistsTheWatermark()
    {
        /* Lite AlertEngine.cs:135-153 + RollingCountAlertGate (#1091/#1145). */
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        var engine = h.Build();

        h.Adapter.Blocking.Add(BlockingRow(55));
        await engine.EvaluateServerAsync(Harness.Snapshot());
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Blocking Detected", fired.MetricName);
        Assert.Equal("1", fired.CurrentValue);
        Assert.NotNull(fired.Context);
        Assert.Contains((Key, AlertEngine.BlockingWatermarkMetric, 1), h.StateStore.SavedEdge); /* :147-149 */

        /* The SAME lingering report does not re-fire even after the cooldown elapses (#1091). */
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        /* A genuinely new report (count climbs past the watermark) fires again. */
        h.Adapter.Blocking.Add(LaterBlockingRow(77));
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Equal("2", h.Deliverer.Outcomes[1].CurrentValue);

        /* Window empties: watermark resets to 0 (persisted) and "Blocking Cleared" is emitted
           (:185-193 + RollingCountAlertGate.cs:64-66). */
        h.Adapter.Blocking.Clear();
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Contains((Key, AlertEngine.BlockingWatermarkMetric, 0), h.StateStore.SavedEdge);
        var resolution = Assert.Single(h.Resolutions);
        Assert.Equal("Blocking Cleared", resolution.Title);                   /* :190 */
        /* #7083: the text names the window and what clears the alert. */
        Assert.Equal(BlockingPageRule.ClearedMessage("SRV-A", 1, 0), resolution.Message);
        Assert.Contains("last 60 minutes", resolution.Message);
    }

    private static BlockedProcessAlertRow TimedBlockingRow(int blockedSpid, long waitMs)
    {
        var row = BlockingRow(blockedSpid);
        row.WaitTimeMs = waitMs;
        /* One wait start (11:54:00), reports written as the wait ran on: the reports of one wait differ in EventTime and WaitTimeMs. */
        row.EventTime = new DateTime(2026, 7, 1, 11, 54, 0).AddMilliseconds(waitMs);
        return row;
    }

    private static Harness NewDefaultsHarness()
    {
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingCountThreshold = BlockingPageRule.CountThresholdDefault;
        h.Settings.BlockingWaitSecondsThreshold = BlockingPageRule.WaitSecondsThresholdDefault;
        return h;
    }

    [Fact]
    public async Task Blocking_OneShortEvent_DoesNotPage_WithTheNewDefaults()
    {
        /* #7083: one blocked event of 2 seconds paged under count = 1. Defaults now: count 3, wait bar 60 s. */
        var h = NewDefaultsHarness();
        h.Adapter.Blocking.Add(TimedBlockingRow(55, 2000));
        await h.Build().EvaluateServerAsync(Harness.Snapshot());
        Assert.DoesNotContain(h.Deliverer.Outcomes, o => o.MetricName == "Blocking Detected");
    }

    [Fact]
    public async Task Blocking_OneVictimWhoseReportsReach90Seconds_PagesAtOnce_And25SecondsDoesNot()
    {
        var h = NewDefaultsHarness();
        /* Three reports of the SAME blocked process collapse to one event at its largest wait. */
        h.Adapter.Blocking.Add(TimedBlockingRow(55, 30000));
        h.Adapter.Blocking.Add(TimedBlockingRow(55, 60000));
        h.Adapter.Blocking.Add(TimedBlockingRow(55, 90000));
        await h.Build().EvaluateServerAsync(Harness.Snapshot());
        var fired = Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Blocking Detected");
        Assert.Equal("1", fired.CurrentValue);

        var quiet = NewDefaultsHarness();
        quiet.Adapter.Blocking.Add(TimedBlockingRow(55, 10000));
        quiet.Adapter.Blocking.Add(TimedBlockingRow(55, 25000));
        await quiet.Build().EvaluateServerAsync(Harness.Snapshot());
        Assert.DoesNotContain(quiet.Deliverer.Outcomes, o => o.MetricName == "Blocking Detected");
    }

    [Fact]
    public async Task Blocking_ThreeEventsWorstWait20Seconds_Page_ButSixEventsWorst5SecondsDoNot()
    {
        var h = NewDefaultsHarness();
        h.Adapter.Blocking.Add(TimedBlockingRow(55, 20000));
        h.Adapter.Blocking.Add(TimedBlockingRow(56, 3000));
        h.Adapter.Blocking.Add(TimedBlockingRow(57, 3000));
        await h.Build().EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal("3", Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Blocking Detected").CurrentValue);

        /* Six events of 5 s each: 30 s of total wait, worst 5 s. No page; #7083 part 2 records it as a held (digest) row. */
        var quiet = NewDefaultsHarness();
        for (var spid = 60; spid < 66; spid++)
        {
            quiet.Adapter.Blocking.Add(TimedBlockingRow(spid, 5000));
        }
        await quiet.Build().EvaluateServerAsync(Harness.Snapshot());
        Assert.All(quiet.Deliverer.Outcomes.Where(o => o.MetricName == "Blocking Detected"), o => Assert.NotNull(o.Hold));
    }

    /// <summary>#7083 part 2: 14 events, none over 9 s, one of them stacked behind another (a chain of 2).</summary>
    private static void AddFourteenShortEvents(Harness h)
    {
        for (var spid = 60; spid < 73; spid++)
        {
            h.Adapter.Blocking.Add(TimedBlockingRow(spid, 9000));
        }

        /* Session 160 is the blocker of session 60 (60 + 100) and is itself blocked: a chain of two. */
        h.Adapter.Blocking.Add(TimedBlockingRow(160, 9000));
    }

    [Fact]
    public async Task Blocking_FourteenEventsWorstWait9Seconds_WriteOneHeldRow_SendNothing_AndAnUnchangedWindowWritesNoSecondRow()
    {
        var h = NewDefaultsHarness();
        AddFourteenShortEvents(h);
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());

        var held = Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Blocking Detected");
        Assert.NotNull(held.Hold);
        Assert.Equal("14 blocking events, worst wait 9 s, longest chain 2", held.Hold!.Reason);
        Assert.False(held.Muted);
        Assert.Equal("14", held.CurrentValue);
        Assert.Empty(h.Resolutions);

        /* Inside the cooldown (5 minutes): the same pattern writes nothing more. */
        h.Now = h.Now.AddMinutes(2);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Blocking Detected");

        /* One cooldown later the rolling hour still holds the same 14 events and none is newer: no second row (#7083 review). */
        h.Now = h.Now.AddMinutes(4);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Blocking Detected");

        /* A newer wait arrives in the window, still short: past the cooldown it earns the next held row. */
        var later = TimedBlockingRow(200, 9000);
        later.EventTime = later.EventTime!.Value.AddMinutes(8);
        h.Adapter.Blocking.Add(later);
        h.Now = h.Now.AddMinutes(1);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        var rows = h.Deliverer.Outcomes.Where(o => o.MetricName == "Blocking Detected").ToList();
        Assert.Equal(2, rows.Count);
        Assert.All(rows, o => Assert.NotNull(o.Hold));
        Assert.Equal("15", rows[1].CurrentValue);
    }

    [Fact]
    public async Task Blocking_OneBurstOfShortWaits_AnHourOfSweeps_WritesExactlyOneHeldRow()
    {
        var h = NewDefaultsHarness();
        h.Adapter.Blocking.Add(TimedBlockingRow(60, 2000));
        h.Adapter.Blocking.Add(TimedBlockingRow(61, 2000));
        h.Adapter.Blocking.Add(TimedBlockingRow(62, 2000));
        var engine = h.Build();

        /* The adapter hands back the same three events at every sweep, as the rolling hour does until they age out. */
        for (var i = 0; i < 121; i++)
        {
            await engine.EvaluateServerAsync(Harness.Snapshot());
            h.Now = h.Now.AddSeconds(30);
        }

        var held = Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Blocking Detected");
        Assert.NotNull(held.Hold);
        Assert.Equal("3 blocking events, worst wait 2 s, longest chain 1", held.Hold!.Reason);
    }

    [Fact]
    public async Task Blocking_ThreeEventsWorstWait20Seconds_PageAndWriteNoHeldRow()
    {
        var h = NewDefaultsHarness();
        h.Adapter.Blocking.Add(TimedBlockingRow(55, 20000));
        h.Adapter.Blocking.Add(TimedBlockingRow(56, 3000));
        h.Adapter.Blocking.Add(TimedBlockingRow(57, 3000));

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Blocking Detected");
        Assert.Null(fired.Hold);
    }

    [Fact]
    public async Task Blocking_AHeldRowThenA90SecondEvent_PagesAtOnce()
    {
        var h = NewDefaultsHarness();
        AddFourteenShortEvents(h);
        var engine = h.Build();
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.NotNull(Assert.Single(h.Deliverer.Outcomes).Hold);

        /* A minute later one event has waited 90 s: the held row stamped no page cooldown and no tier. */
        h.Now = h.Now.AddMinutes(1);
        h.Adapter.Blocking.Add(TimedBlockingRow(99, 90000));
        await engine.EvaluateServerAsync(Harness.Snapshot());

        var page = h.Deliverer.Outcomes.Last(o => o.MetricName == "Blocking Detected");
        Assert.Null(page.Hold);
        Assert.Equal("15", page.CurrentValue);
        Assert.Equal(2, h.Deliverer.Outcomes.Count(o => o.MetricName == "Blocking Detected"));

        /* The incident is open now, so a later sweep over the same window holds nothing back. */
        h.Now = h.Now.AddMinutes(10);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count(o => o.MetricName == "Blocking Detected"));
    }

    [Fact]
    public async Task Blocking_CountBarOff_WritesNoHeldRow()
    {
        var h = NewDefaultsHarness();
        h.Settings.BlockingCountThreshold = 0;
        AddFourteenShortEvents(h);

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        Assert.DoesNotContain(h.Deliverer.Outcomes, o => o.MetricName == "Blocking Detected");
    }

    [Fact]
    public async Task Blocking_FewerEventsThanTheCountBar_OrAMutedServer_WriteNoHeldRow()
    {
        var few = NewDefaultsHarness();
        few.Adapter.Blocking.Add(TimedBlockingRow(55, 9000));
        few.Adapter.Blocking.Add(TimedBlockingRow(56, 9000));
        await few.Build().EvaluateServerAsync(Harness.Snapshot());
        Assert.DoesNotContain(few.Deliverer.Outcomes, o => o.MetricName == "Blocking Detected");

        var muted = NewDefaultsHarness();
        muted.Muted = true;
        AddFourteenShortEvents(muted);
        await muted.Build().EvaluateServerAsync(Harness.Snapshot());
        Assert.DoesNotContain(muted.Deliverer.Outcomes, o => o.MetricName == "Blocking Detected");
    }

    [Fact]
    public async Task Blocking_WaitBarOff_TurnsTheSingleEventRouteOff()
    {
        var h = NewDefaultsHarness();
        h.Settings.BlockingWaitSecondsThreshold = 0;
        h.Adapter.Blocking.Add(TimedBlockingRow(55, 90000));
        await h.Build().EvaluateServerAsync(Harness.Snapshot());
        Assert.DoesNotContain(h.Deliverer.Outcomes, o => o.MetricName == "Blocking Detected");
    }

    [Fact]
    public async Task Blocking_CountPrefersXeRows_FallsBackToDmvOnlyWhenNoXe()
    {
        /* Lite's overview count (LocalDataService.Overview.cs:74-77): COALESCE(NULLIF(xe,0),dmv). */
        var h = new Harness();
        h.Settings.BlockingEnabled = true;

        /* 1 XE + 1 uncovered DMV row in the merged feed → the count is the XE count (1). */
        h.Adapter.Blocking.Add(BlockingRow(55));
        h.Adapter.Blocking.Add(BlockingRow(77, source: BlockedProcessAlertRow.DmvSnapshotSource));
        await h.Build().EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal("1", Assert.Single(h.Deliverer.Outcomes).CurrentValue);

        /* No XE rows at all → the DMV fallback count (2). */
        h.Deliverer.Outcomes.Clear();
        h.Adapter.Blocking.Clear();
        h.Adapter.Blocking.Add(LaterBlockingRow(55, BlockedProcessAlertRow.DmvSnapshotSource));
        h.Adapter.Blocking.Add(LaterBlockingRow(77, BlockedProcessAlertRow.DmvSnapshotSource));
        await h.Build().EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal("2", Assert.Single(h.Deliverer.Outcomes).CurrentValue);
    }

    [Fact]
    public async Task Blocking_Suppressed_EvaluatesWithoutDelivering_AndWatermarkDoesNotAdvance()
    {
        /* RollingCountAlertGate.cs:76-84 via Lite AlertEngine.cs:141 — an event arriving while
           suppressed is NOT consumed; it fires on the next unsuppressed check. */
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        var engine = h.Build();

        h.Adapter.Blocking.Add(BlockingRow(55));
        await engine.EvaluateServerAsync(Harness.Snapshot(suppressed: true));
        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.StateStore.SavedEdge);

        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);
        Assert.Contains((Key, AlertEngine.BlockingWatermarkMetric, 1), h.StateStore.SavedEdge);
    }

    [Fact]
    public async Task Blocking_Disabled_NeverFetches()
    {
        /* Lite AlertEngine.cs:140-142 — the gate collapses to inactive; no store read happens
           (Lite's count came from the summary; the engine skips its fetch entirely). */
        var h = new Harness();
        h.Adapter.Blocking.Add(BlockingRow(55));

        await h.Build().EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(0, h.Adapter.BlockingFetches);
        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task Blocking_ExcludedDatabases_ReduceTheEffectiveCount()
    {
        /* Lite AlertEngine.cs:118-127 — rows in excluded databases don't count (rows with no
           database always pass). */
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.ExcludedDatabasesList.Add("stackoverflow");

        h.Adapter.Blocking.Add(BlockingRow(55, database: "StackOverflow"));
        await h.Build().EvaluateServerAsync(Harness.Snapshot());
        Assert.Empty(h.Deliverer.Outcomes);

        h.Adapter.Blocking.Add(BlockingRow(77, database: "OtherDb"));
        await h.Build().EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal("1", Assert.Single(h.Deliverer.Outcomes).CurrentValue);
    }

    /// <summary>One session behind three blockers and two sessions of another database page as three waits. With the other database
    /// excluded, the wait that is left is under the threshold, so the alert clears without a new run.</summary>
    [Fact]
    public async Task Blocking_AnExcludedDatabase_LeavesOneWaitWithThreeBlockers_AndTheAlertClears()
    {
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingCountThreshold = 3;
        var run = h.Now.AddMinutes(-10);
        h.Adapter.CollectorReadsOf = c => new CollectorReads(c, run, 1);
        for (var blocker = 60; blocker < 63; blocker++)
        {
            var row = BlockingRow(55);
            row.BlockingSpid = blocker;
            h.Adapter.Blocking.Add(row);
        }

        h.Adapter.Blocking.AddRange([BlockingRow(77, database: "Billing"), BlockingRow(78, database: "Billing")]);
        var engine = h.Build();
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal("3", Assert.Single(h.Deliverer.Outcomes).CurrentValue);

        h.Settings.ExcludedDatabasesList.Add("Billing");
        h.Now = h.Now.AddMinutes(1);
        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Single(h.Resolutions);
    }

    /* ---------------- Azure SQL Database master target: databases monitored as their own targets ---------------- */

    private static readonly string[] Gp = ["GP"];

    private static AlertServerSnapshot MasterSnapshot(IReadOnlyList<string>? separatelyMonitored = null) =>
        Harness.Snapshot(isAzureSqlDb: true, separatelyMonitored: separatelyMonitored);

    private static Harness MasterHarness()
    {
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingCountThreshold = 1;
        h.Settings.DeadlockEnabled = true;
        h.Settings.DeadlockCountThreshold = 1;
        return h;
    }

    [Fact]
    public async Task AzureMaster_EventsForASeparatelyMonitoredDatabase_DoNotAlert()
    {
        var h = MasterHarness();
        h.Adapter.Blocking.Add(BlockingRow(55, database: "GP"));
        h.Adapter.Deadlocks.Add(DeadlockRow("GP"));

        await h.Build().EvaluateServerAsync(MasterSnapshot(Gp));

        Assert.DoesNotContain(h.Deliverer.Outcomes, o => o.MetricName == "Blocking Detected");
        Assert.DoesNotContain(h.Deliverer.Outcomes, o => o.MetricName == "Deadlocks Detected");
    }

    [Fact]
    public async Task AzureMaster_TheSameEvents_AlertWhenTheDatabaseIsNotSeparatelyMonitored()
    {
        var h = MasterHarness();
        h.Adapter.Blocking.Add(BlockingRow(55, database: "GP"));
        h.Adapter.Deadlocks.Add(DeadlockRow("GP"));

        await h.Build().EvaluateServerAsync(MasterSnapshot(null));

        Assert.Contains(h.Deliverer.Outcomes, o => o.MetricName == "Blocking Detected");
        Assert.Contains(h.Deliverer.Outcomes, o => o.MetricName == "Deadlocks Detected");
    }

    [Fact]
    public async Task AzureMaster_EventsForADatabaseNotInTheList_StillAlert()
    {
        var h = MasterHarness();
        h.Adapter.Blocking.Add(BlockingRow(55, database: "HS"));
        h.Adapter.Deadlocks.Add(DeadlockRow("HS"));

        await h.Build().EvaluateServerAsync(MasterSnapshot(Gp));

        Assert.Contains(h.Deliverer.Outcomes, o => o.MetricName == "Blocking Detected");
        Assert.Contains(h.Deliverer.Outcomes, o => o.MetricName == "Deadlocks Detected");
        /* #6703: a count of one reads in the singular. */
        Assert.Equal("1 blocking session", Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Blocking Detected").ShortMessage);
        Assert.Equal("1 deadlock in the last hour", Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Deadlocks Detected").ShortMessage);
    }

    [Fact]
    public async Task AzureMaster_Blocking_CountAndWatermarkCoverOnlyTheUnlistedDatabases()
    {
        var h = MasterHarness();
        h.Adapter.Blocking.Add(BlockingRow(1, database: "GP"));
        h.Adapter.Blocking.Add(BlockingRow(2, database: "GP"));
        h.Adapter.Blocking.Add(BlockingRow(3, database: "GP"));
        h.Adapter.Blocking.Add(BlockingRow(4, database: "HS"));
        h.Adapter.Blocking.Add(BlockingRow(5, database: "HS"));

        await h.Build().EvaluateServerAsync(MasterSnapshot(Gp));

        var outcome = Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Blocking Detected");
        Assert.Equal("2", outcome.CurrentValue);
        Assert.Equal("2 blocking sessions", outcome.ShortMessage);
        Assert.Equal(2, h.StateStore.EdgeWatermarks[(Key, AlertEngine.BlockingWatermarkMetric)]);
    }

    [Fact]
    public async Task AzureMaster_Deadlocks_CountAndWatermarkCoverOnlyTheUnlistedDatabases()
    {
        var h = MasterHarness();
        h.Adapter.Deadlocks.Add(DeadlockRow("GP"));
        h.Adapter.Deadlocks.Add(DeadlockRow("GP"));
        h.Adapter.Deadlocks.Add(DeadlockRow("GP"));
        h.Adapter.Deadlocks.Add(DeadlockRow("HS"));
        h.Adapter.Deadlocks.Add(DeadlockMixedRow("GP", "HS"));

        await h.Build().EvaluateServerAsync(MasterSnapshot(Gp));

        var outcome = Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Deadlocks Detected");
        Assert.Equal("2", outcome.CurrentValue);
        Assert.Equal("2 deadlocks in the last hour", outcome.ShortMessage);
        Assert.Equal(2, h.StateStore.EdgeWatermarks[(Key, AlertEngine.DeadlockWatermarkMetric)]);
    }

    [Fact]
    public async Task AzureMaster_Blocking_RecountKeepsThePreferenceForExtendedEventRows()
    {
        var h = MasterHarness();
        h.Adapter.Blocking.Add(BlockingRow(1, database: "HS"));
        h.Adapter.Blocking.Add(BlockingRow(2, database: "HS"));
        h.Adapter.Blocking.Add(BlockingRow(3, database: "GP"));
        h.Adapter.Blocking.Add(BlockingRow(4, database: "GP"));
        h.Adapter.Blocking.Add(BlockingRow(5, source: BlockedProcessAlertRow.DmvSnapshotSource, database: "HS"));

        await h.Build().EvaluateServerAsync(MasterSnapshot(Gp));

        Assert.Equal("2", Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Blocking Detected").CurrentValue);
    }

    private static DeadlockAlertRow DeadlockMixedRow(string first, string second) => new()
    {
        VictimProcessId = "process1",
        VictimSqlText = "UPDATE Users SET Reputation = 1",
        DeadlockGraphXml =
            $@"<deadlock><victim-list><victimProcess id=""process1""/></victim-list><process-list><process id=""process1"" spid=""55"" currentdbname=""{first}""><inputbuf>UPDATE Users SET Reputation = 1</inputbuf></process><process id=""process2"" spid=""60"" currentdbname=""{second}""><inputbuf>UPDATE Badges SET Name = 'x'</inputbuf></process></process-list><resource-list><keylock objectname=""{first}.dbo.Users""><owner id=""process2"" mode=""X""/><waiter id=""process1"" mode=""U""/></keylock></resource-list></deadlock>"
    };

    /* ---------------- blocking wait time (#1839; gated by #3653 A5, ruling Q4) ---------------- */

    /// <summary>A snapshot totalling <paramref name="totalWaitMs"/> across <paramref name="sessions"/> SPIDs, collected
    /// at <paramref name="at"/> (a fixed instant when the test does not care) on a <paramref name="cadenceMinutes"/>
    /// schedule. Fresh unless the test says otherwise.</summary>
    private static CurrentBlockingWaitResult WaitSnapshot(
        long totalWaitMs, int sessions = 3, bool fresh = true, DateTime? at = null, int? cadenceMinutes = 1) =>
        new(at ?? new DateTime(2026, 7, 1, 11, 59, 0), totalWaitMs, sessions, fresh, cadenceMinutes);

    /// <summary>
    /// Drives <paramref name="samples"/> DISTINCT blocking snapshots through the engine, one collector cycle
    /// (<paramref name="stepMinutes"/>) apart starting after <paramref name="from"/>, each totalling
    /// <paramref name="totalWaitMs"/>. Returns the last collection instant so a test can thread it into the next
    /// call — the gate keys on it, and a re-used instant is a sample already counted. The blocking-wait twin of
    /// <c>DriveTempDbAsync</c>.
    /// </summary>
    private static async Task<DateTime> DriveBlockingWaitAsync(
        AlertEngine engine, Harness h, long totalWaitMs, int samples, DateTime from,
        int stepMinutes = 1, int? cadenceMinutes = 1, int sessions = 3, bool suppressed = false)
    {
        var at = from;
        for (var i = 0; i < samples; i++)
        {
            at = at.AddMinutes(stepMinutes);
            h.Adapter.BlockingWait = WaitSnapshot(totalWaitMs, sessions, at: at, cadenceMinutes: cadenceMinutes);
            await engine.EvaluateServerAsync(Harness.Snapshot(suppressed: suppressed));
        }

        return at;
    }

    /// <summary>The <c>Fired By</c> token on a Blocking Wait Time outcome's gate item, which the engine prepends.</summary>
    private static string FiredBy(AlertOutcome fired)
    {
        Assert.NotNull(fired.Context);
        var gateItem = fired.Context!.Details[0];
        Assert.StartsWith("Blocking Wait Time: ", gateItem.Heading, StringComparison.Ordinal);
        return Assert.Single(gateItem.Fields, f => f.Label == AlertContextBuilders.BlockingWaitFiredByLabel).Value;
    }

    [Fact]
    public async Task BlockingWait_OffByDefault_NeverReadsOrFires()
    {
        /* The shipped state: threshold 0 with blocking alerts ON. The gate must not even ask the store —
           an off feature that still costs a query per sweep per server is not off. */
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Adapter.BlockingWait = WaitSnapshot(600_000);

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        Assert.Equal(0, h.Adapter.BlockingWaitFetches);
        Assert.DoesNotContain(h.Deliverer.Outcomes, o => o.MetricName == "Blocking Wait Time");
    }

    [Fact]
    public async Task BlockingWait_FiresAtThresholdInclusive_WithRealNumericsAndContent()
    {
        /* At/above, not strictly above — the same inclusive comparison every other threshold uses. Since
           #3653 (A5) a snapshot exactly AT the bar is under the single-snapshot multiple, so it takes
           BlockingWaitBreachSamples consecutive collections to become an incident; the delivered shape is
           what it always was, plus the gate item in front naming the arm. */
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = 600;
        h.Adapter.Blocking.Add(BlockingRow(55));
        var engine = h.Build();

        await DriveBlockingWaitAsync(engine, h, 600_000, samples: AlertEngine.BlockingWaitBreachSamples, from: Harness.SampleBase);

        var fired = Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Blocking Wait Time");
        Assert.Equal("600s across 3 blocked sessions", fired.CurrentValue);
        Assert.Equal("600s", fired.ThresholdValue);
        /* #1830: the numerics must carry the real values — the display text is prose no parser recovers. */
        Assert.Equal(600d, fired.NumericCurrentValue);
        Assert.Equal(600d, fired.NumericThresholdValue);
        /* The reporter asked for today's Blocking Detected content, built from this sweep's rows — it is still
           there, BEHIND the gate item. */
        Assert.NotNull(fired.Context);
        Assert.Equal(AlertEngine.BlockingWaitFiredByConsecutive, FiredBy(fired));
        Assert.Contains(fired.Context!.Details, d => d.Heading.StartsWith("Blocking chain", StringComparison.Ordinal));
        Assert.False(string.IsNullOrWhiteSpace(fired.DetailText));
        Assert.Contains($"{AlertContextBuilders.BlockingWaitFiredByLabel}: {AlertEngine.BlockingWaitFiredByConsecutive}", fired.DetailText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task BlockingWait_BelowThreshold_DoesNotFire()
    {
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = 600;
        h.Adapter.BlockingWait = WaitSnapshot(599_999);

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        Assert.Equal(1, h.Adapter.BlockingWaitFetches);
        Assert.DoesNotContain(h.Deliverer.Outcomes, o => o.MetricName == "Blocking Wait Time");
    }

    [Fact]
    public async Task BlockingWait_ASingleSnapshotAtThreeTimesTheBar_FiresAtOnce_AndSaysSo()
    {
        /* THE Q4 RULING's first arm, and the pin the whole disjunction exists for: on the measured store class 97
           of 102 episodes were ONE snapshot long — including the p99, 1,509 s across 145 sessions, gone by the next
           collection — and a plain K = 3 gate drops every one of them. One fresh snapshot at N = 3× the bar is an
           incident on its own, the card says which arm admitted it, and the record opens exactly as the
           consecutive arm would have opened it. No blocked-process rows are planted: a DMV-only episode has no
           report, and the fire must carry its gate evidence regardless. */
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = 60;
        var engine = h.Build();

        await DriveBlockingWaitAsync(engine, h, 180_000, samples: 1, from: Harness.SampleBase, sessions: 145);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Blocking Wait Time", fired.MetricName);
        Assert.Equal("180s across 145 blocked sessions", fired.CurrentValue);
        Assert.Equal(AlertEngine.BlockingWaitFiredBySingleSnapshot, FiredBy(fired));
        var gateItem = fired.Context!.Details[0];
        Assert.Equal("180s", Assert.Single(gateItem.Fields, f => f.Label == "Total Blocked Wait").Value);
        Assert.Equal("60s", Assert.Single(gateItem.Fields, f => f.Label == "Threshold").Value);
        Assert.StartsWith("180s (3× threshold", Assert.Single(gateItem.Fields, f => f.Label == "Single-Snapshot Bar").Value, StringComparison.Ordinal);
        /* #3422: the snapshot instant declares its clock. */
        Assert.EndsWith("Z", Assert.Single(gateItem.Fields, f => f.Label == "Snapshot").Value, StringComparison.Ordinal);

        /* "Still RECORDS the observation": the incident is open on the persisted record, under the arm's metric. */
        var persisted = Assert.Single(h.StateStore.Persistence);
        Assert.Equal(AlertEngine.BlockingWaitPersistenceMetric, persisted.Key.Metric);
        Assert.True(persisted.Value.State.Firing);
    }

    [Fact]
    public async Task BlockingWait_JustUnderThreeTimesTheBar_IsSilentForTwoCollections_AndFiresOnTheThird()
    {
        /* The ruling's second arm: 1.5× the bar is over the threshold but under the single-snapshot multiple, so it
           is the K = 3 consecutive-collections gate that decides — and exactly one fire on the third, named as such.
           This is the assertion that reddens if either arm's number moves: a multiplier of 1 fires on the first
           sample here, a K of 2 on the second. */
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = 60;
        var engine = h.Build();

        var at = await DriveBlockingWaitAsync(engine, h, 90_000, samples: AlertEngine.BlockingWaitBreachSamples - 1, from: Harness.SampleBase);
        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.Resolutions);

        await DriveBlockingWaitAsync(engine, h, 90_000, samples: 1, from: at);
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Blocking Wait Time", fired.MetricName);
        Assert.Equal(AlertEngine.BlockingWaitFiredByConsecutive, FiredBy(fired));
        Assert.False(fired.Muted);
    }

    [Fact]
    public async Task BlockingWait_JustUnderThreeTimesTheBar_ThenExactlyThreeTimes_FiresOnThatSnapshot()
    {
        /* The two arms compose: a streak that is one short of K and then WORSENS past the multiple fires on the
           worsening snapshot, as the single-snapshot arm — the operator is not made to wait for a third collection
           of a pile-up that just tripled. */
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = 60;
        var engine = h.Build();

        var at = await DriveBlockingWaitAsync(engine, h, 90_000, samples: 1, from: Harness.SampleBase);
        Assert.Empty(h.Deliverer.Outcomes);

        await DriveBlockingWaitAsync(engine, h, 180_000, samples: 1, from: at);
        Assert.Equal(AlertEngine.BlockingWaitFiredBySingleSnapshot, FiredBy(Assert.Single(h.Deliverer.Outcomes)));
    }

    [Fact]
    public async Task BlockingWait_RepeatedSnapshotTime_DoesNotAdvanceTheStreak()
    {
        /* The reason the gate counts COLLECTIONS and not sweeps, and the pin that matters most on this arm: the
           sweep is 30 s and the collector lands a snapshot about once a minute (~72 s measured), so the sweep
           re-reads the same snapshot roughly every other pass. The SAME collection_time offered
           BlockingWaitBreachSamples × 3 times is one observation: no fire. Without the freshness rule this fires,
           and the measured one-snapshot flap comes straight back, one row re-counted three times in 90 seconds. */
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = 60;
        var engine = h.Build();

        var stuck = Harness.SampleBase.AddMinutes(1);
        for (var i = 0; i < AlertEngine.BlockingWaitBreachSamples * 3; i++)
        {
            h.Adapter.BlockingWait = WaitSnapshot(90_000, at: stuck);
            await engine.EvaluateServerAsync(Harness.Snapshot());
        }

        Assert.Empty(h.Deliverer.Outcomes);

        /* Two genuinely new collections on top of that one observation reach the bar. */
        await DriveBlockingWaitAsync(engine, h, 90_000, samples: AlertEngine.BlockingWaitBreachSamples - 1, from: stuck);
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task BlockingWait_AStreakBrokenByAClearSnapshot_Restarts()
    {
        /* Breach, clear, breach, breach: three breaching snapshots in all and never three in a ROW, so nothing
           fires — the reset is what makes "sustained" mean sustained rather than "often". */
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = 60;
        var engine = h.Build();

        var at = await DriveBlockingWaitAsync(engine, h, 90_000, samples: 1, from: Harness.SampleBase);
        at = await DriveBlockingWaitAsync(engine, h, 1_000, samples: 1, from: at);
        at = await DriveBlockingWaitAsync(engine, h, 90_000, samples: 2, from: at);
        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.Resolutions);

        await DriveBlockingWaitAsync(engine, h, 90_000, samples: 1, from: at);
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task BlockingWait_AQuietCollectionBetweenTwoBreachingSnapshots_StartsANewEpisode()
    {
        /* WHAT MAKES THIS ARM UNLIKE TEMPDB'S: dmv_blocking_snapshot writes rows only while something is blocked,
           so a quiet cycle leaves no row for the engine to see as a clear — the "latest snapshot" simply stops
           advancing. Two breaching snapshots on a 1-minute cadence, then the next one three minutes later: at
           least one collection in between found nothing to write, so the third is a NEW episode and restarts
           the streak rather than completing it. Without the gap rule this fires here as "consecutive", which is
           the measured one-snapshot flap re-created three episodes at a time. */
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = 60;
        var engine = h.Build();

        var at = await DriveBlockingWaitAsync(engine, h, 90_000, samples: AlertEngine.BlockingWaitBreachSamples - 1, from: Harness.SampleBase);
        Assert.Empty(h.Deliverer.Outcomes);

        at = await DriveBlockingWaitAsync(engine, h, 90_000, samples: 1, from: at, stepMinutes: 3);
        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Equal(1, Assert.Single(h.StateStore.Persistence).Value.State.ConsecutiveBreaches);

        /* The restarted streak completes on its own two adjacent collections. */
        await DriveBlockingWaitAsync(engine, h, 90_000, samples: AlertEngine.BlockingWaitBreachSamples - 1, from: at);
        Assert.Equal(AlertEngine.BlockingWaitFiredByConsecutive, FiredBy(Assert.Single(h.Deliverer.Outcomes)));
    }

    [Fact]
    public async Task BlockingWait_AnAdjacentCollectionAtTheMeasuredOverrun_IsStillConsecutive()
    {
        /* The bar the gap rule sits at: the measured collector ran at ~72 s against a 60 s schedule, and adjacent
           snapshots at that spacing must still count as consecutive — 1.2 cadences is under the 1.5 factor. A
           skipped cycle is at least 2.0. Pinned from both sides so the factor cannot drift into treating the
           real collector's jitter as a gap (every episode restarting, never firing) or a skipped cycle as
           adjacency. */
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = 60;
        var engine = h.Build();

        var at = Harness.SampleBase;
        for (var i = 0; i < AlertEngine.BlockingWaitBreachSamples; i++)
        {
            at = at.AddSeconds(72);
            h.Adapter.BlockingWait = WaitSnapshot(90_000, at: at);
            await engine.EvaluateServerAsync(Harness.Snapshot());
        }

        Assert.Single(h.Deliverer.Outcomes);
        Assert.InRange(AlertEngine.BlockingWaitEpisodeGapFactor, 1.21, 1.99);
    }

    [Fact]
    public async Task BlockingWait_AShortGapDoesNotRestartAnOpenIncident()
    {
        /* Only a streak that has not fired restarts on a gap. An OPEN incident holds across a quiet minute exactly
           as the level-triggered arm always held it: one sustained event with a lull inside it is one incident,
           reminded on cooldown, resolved by a fresh snapshot under the bar — not resolved and re-paged. */
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = 60;
        h.Settings.CooldownMinutes = 5;
        /* The run that wrote the newest snapshot is the newest run: the blocking goes on. */
        h.Adapter.CollectorReadsOf = c => new CollectorReads(c, h.Adapter.BlockingWait?.SnapshotTime, 1);
        var engine = h.Build();

        var at = await DriveBlockingWaitAsync(engine, h, 180_000, samples: 1, from: Harness.SampleBase);
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddMinutes(6);
        at = await DriveBlockingWaitAsync(engine, h, 90_000, samples: 1, from: at, stepMinutes: 4);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Empty(h.Resolutions);
        Assert.True(Assert.Single(h.StateStore.Persistence).Value.State.Firing);
        /* The reminder names the rule that admitted THIS snapshot — held on a breaching sample under the multiple. */
        Assert.Equal(AlertEngine.BlockingWaitFiredByConsecutive, FiredBy(h.Deliverer.Outcomes[1]));

        await DriveBlockingWaitAsync(engine, h, 1_000, samples: 1, from: at);
        Assert.Single(h.Resolutions);
    }

    [Fact]
    public async Task BlockingWait_NoCadence_CountsBreachingSnapshotsInsideTheFreshnessWindow()
    {
        /* The documented DEGRADATION for a host that supplies no cadence (CurrentBlockingWaitResult.CadenceMinutes):
           the gap rule cannot run, so three breaching snapshots inside the freshness window are consecutive
           whatever lies between them — weaker persistence, never silence, the same direction the CPU and tempdb
           gates take on a missing instant. Pinned so the fallback is a decision rather than an accident. */
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = 60;
        var engine = h.Build();

        await DriveBlockingWaitAsync(engine, h, 90_000, samples: AlertEngine.BlockingWaitBreachSamples, from: Harness.SampleBase, stepMinutes: 4, cadenceMinutes: null);
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task BlockingWait_IsLevelTriggered_CooldownSuppressesThenRefiresWhileStillAbove()
    {
        /* The distinguishing behavior vs the count gate's edge trigger: blocking that STAYS above the
           threshold keeps announcing itself every cooldown instead of going quiet after one alert. The gate
           changed what counts as an incident, deliberately not how often a standing one repeats — the same
           line the CPU and tempdb gates drew. */
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = 60;
        /* The run that wrote the newest snapshot is the newest run: the blocking goes on. */
        h.Adapter.CollectorReadsOf = c => new CollectorReads(c, h.Adapter.BlockingWait?.SnapshotTime, 1);
        h.Settings.CooldownMinutes = 5;
        var engine = h.Build();

        var at = await DriveBlockingWaitAsync(engine, h, 120_000, samples: AlertEngine.BlockingWaitBreachSamples, from: Harness.SampleBase);
        Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Blocking Wait Time");

        /* Inside the cooldown, still above: no second alert. */
        h.Now = h.Now.AddMinutes(4);
        at = await DriveBlockingWaitAsync(engine, h, 120_000, samples: 1, from: at);
        Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Blocking Wait Time");

        /* Cooldown elapsed, still above: it re-fires — no edge required. */
        h.Now = h.Now.AddMinutes(2);
        await DriveBlockingWaitAsync(engine, h, 120_000, samples: 1, from: at);
        Assert.Equal(2, h.Deliverer.Outcomes.Count(o => o.MetricName == "Blocking Wait Time"));
        Assert.Empty(h.Resolutions);
    }

    [Fact]
    public async Task BlockingWait_ResolvesWhenItDropsBelow()
    {
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = 60;
        var engine = h.Build();

        var at = await DriveBlockingWaitAsync(engine, h, 120_000, samples: AlertEngine.BlockingWaitBreachSamples, from: Harness.SampleBase);
        Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Blocking Wait Time");

        await DriveBlockingWaitAsync(engine, h, 1_000, samples: AlertEngine.BlockingWaitClearSamples, from: at);

        var resolution = Assert.Single(h.Resolutions);
        Assert.Equal("Blocking Wait Cleared", resolution.Title);
        Assert.Equal("Blocking Wait Time", resolution.MetricName);
        Assert.Equal("SRV-A: Total blocked wait back under 60s", resolution.Message);
        /* A resolution is not a history row — nothing new was delivered. */
        Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Blocking Wait Time");
        Assert.False(Assert.Single(h.StateStore.Persistence).Value.State.Firing);
    }

    [Fact]
    public async Task BlockingWait_ThreeTimesFire_ThenOneClearSnapshot_ResolvesExactlyOnce()
    {
        /* The "still RECORDS the observation" half of the ruling, measured at the operator: one page from the
           single-snapshot arm, one Cleared on the first fresh snapshot under the bar, and a second clear snapshot
           produces nothing — the incident the 3× arm opened is the same incident the gate closes. */
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = 60;
        var engine = h.Build();

        var at = await DriveBlockingWaitAsync(engine, h, 180_000, samples: 1, from: Harness.SampleBase);
        Assert.Single(h.Deliverer.Outcomes);

        at = await DriveBlockingWaitAsync(engine, h, 1_000, samples: 1, from: at);
        Assert.Single(h.Resolutions);

        await DriveBlockingWaitAsync(engine, h, 1_000, samples: 1, from: at);
        Assert.Single(h.Resolutions);
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task BlockingWait_StaleSnapshot_NeitherFiresNorHoldsTheAlertActive()
    {
        /* #1812's rule, KEPT through the gate and the reason a stale snapshot is a clear here when a missing
           tempdb row is not: the collector writes rows only while blocking exists, so a snapshot that has aged
           past three cycles is the collector saying the blocking ended. A level-triggered gate latched on it
           would re-fire every cooldown forever; it RESOLVES instead, on the first stale sweep (one clear), and a
           stale snapshot from cold never fires however large its total. */
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = 60;
        var engine = h.Build();

        var at = await DriveBlockingWaitAsync(engine, h, 180_000, samples: 1, from: Harness.SampleBase);
        Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Blocking Wait Time");

        /* Same over-threshold numbers, same collection_time, now stale: no re-fire even once the cooldown has
           elapsed, and a Cleared. */
        h.Adapter.BlockingWait = WaitSnapshot(180_000, fresh: false, at: at);
        h.Now = h.Now.AddMinutes(30);
        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Blocking Wait Time");
        Assert.Equal("Blocking Wait Cleared", Assert.Single(h.Resolutions).Title);
        Assert.False(Assert.Single(h.StateStore.Persistence).Value.State.Firing);

        /* Still stale on the next sweep: nothing more to say, and nothing more written. */
        var writes = h.StateStore.SavedPersistence.Count;
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Resolutions);
        Assert.Equal(writes, h.StateStore.SavedPersistence.Count);
    }

    [Fact]
    public async Task BlockingWait_AStaleSnapshotFromCold_NeverFires_AndWritesNothing()
    {
        /* A server whose only snapshot is an old one it was never counted on has nothing to clear: no fire, no
           Cleared, and no persistence row — the stale arm observes only subjects the gate has counted. */
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = 60;
        h.Adapter.BlockingWait = WaitSnapshot(180_000, fresh: false);

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.Resolutions);
        Assert.Empty(h.StateStore.Persistence);
    }

    [Fact]
    public async Task BlockingWait_AStaleSnapshot_ResetsAPartialStreak()
    {
        /* Two breaching collections, then ten quiet minutes: the streak is over, and the next breaching snapshot
           starts from one — the stale clear resets the count the same way a fresh sub-bar snapshot does. */
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = 60;
        var engine = h.Build();

        var at = await DriveBlockingWaitAsync(engine, h, 90_000, samples: AlertEngine.BlockingWaitBreachSamples - 1, from: Harness.SampleBase);
        h.Adapter.BlockingWait = WaitSnapshot(90_000, fresh: false, at: at);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Empty(h.Resolutions);
        Assert.Equal(0, Assert.Single(h.StateStore.Persistence).Value.State.ConsecutiveBreaches);

        await DriveBlockingWaitAsync(engine, h, 90_000, samples: 1, from: at.AddMinutes(10));
        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task BlockingWait_NoSnapshotAtAll_DoesNotFire()
    {
        /* A server that has never blocked has no snapshot row; null must read as "not above". */
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = 60;
        h.Adapter.BlockingWait = null;

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        Assert.Equal(1, h.Adapter.BlockingWaitFetches);
        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.Resolutions);
    }

    [Fact]
    public async Task BlockingWait_NoSnapshotAtAll_FreezesAnOpenIncident_RatherThanClearingIt()
    {
        /* NO-DATA FREEZES THE GATE (#3653 A5): the rows of an open incident going away — a retention pass, a reset
           store — is an absence of evidence, not a recovery. The pre-gate arm read null as "not above" and
           announced a Cleared off it. The incident holds, un-announced, until a real snapshot decides it. */
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = 60;
        var engine = h.Build();

        var at = await DriveBlockingWaitAsync(engine, h, 180_000, samples: 1, from: Harness.SampleBase);
        Assert.Single(h.Deliverer.Outcomes);

        h.Adapter.BlockingWait = null;
        h.Now = h.Now.AddMinutes(30);
        for (var i = 0; i < 5; i++)
        {
            await engine.EvaluateServerAsync(Harness.Snapshot());
        }

        Assert.Empty(h.Resolutions);
        Assert.Single(h.Deliverer.Outcomes);
        Assert.True(Assert.Single(h.StateStore.Persistence).Value.State.Firing);

        await DriveBlockingWaitAsync(engine, h, 1_000, samples: 1, from: at);
        Assert.Single(h.Resolutions);
    }

    [Fact]
    public async Task BlockingWait_FollowsTheBlockingEnabledToggle()
    {
        /* Turning blocking alerts off silences BOTH gates — one toggle, as a user reading it expects. */
        var h = new Harness();
        h.Settings.BlockingEnabled = false;
        h.Settings.BlockingWaitSecondsThreshold = 60;
        h.Adapter.BlockingWait = WaitSnapshot(120_000);

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        Assert.Equal(0, h.Adapter.BlockingWaitFetches);
        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task BlockingWait_DisablingTheGate_IsNotAClear_AndReEnablingResumes()
    {
        /* The CPU arm's rule, now this arm's: switching the gate off is not the blocking clearing, so no Cleared
           is announced and the record is left as it stands. The pre-gate arm reached the same silence but FORGOT
           the incident; re-enabling here resumes it — a fresh snapshot under the bar resolves it, a breaching one
           reminds. */
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = 60;
        var engine = h.Build();

        var at = await DriveBlockingWaitAsync(engine, h, 180_000, samples: 1, from: Harness.SampleBase);
        Assert.Single(h.Deliverer.Outcomes);

        h.Settings.BlockingWaitSecondsThreshold = 0;
        at = await DriveBlockingWaitAsync(engine, h, 1_000, samples: 2, from: at);
        Assert.Empty(h.Resolutions);
        Assert.True(Assert.Single(h.StateStore.Persistence).Value.State.Firing);

        h.Settings.BlockingWaitSecondsThreshold = 60;
        await DriveBlockingWaitAsync(engine, h, 1_000, samples: 1, from: at);
        Assert.Single(h.Resolutions);
    }

    [Fact]
    public async Task BlockingWait_IsADistinctMetricFromTheCountGate()
    {
        /* Both gates can be over threshold in the same sweep and must produce two separate alerts, so
           muting or acknowledging one never silences the other. The wait total is at the single-snapshot
           multiple so both fire on the one sweep. */
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingCountThreshold = 1;
        h.Settings.BlockingWaitSecondsThreshold = 60;
        h.Adapter.Blocking.Add(BlockingRow(55));
        h.Adapter.BlockingWait = WaitSnapshot(180_000);

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        Assert.Equal(
            new[] { "Blocking Detected", "Blocking Wait Time" },
            h.Deliverer.Outcomes.Select(o => o.MetricName).OrderBy(n => n, StringComparer.Ordinal).ToArray());
    }

    [Fact]
    public async Task BlockingWait_Muted_IsStillDeliveredFlagged()
    {
        /* Lite's flow: a muted alert is recorded, not sent — the deliverer decides, the engine flags. */
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = 60;
        h.Adapter.BlockingWait = WaitSnapshot(180_000);
        h.Muted = true;

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        Assert.True(Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Blocking Wait Time").Muted);
    }

    [Fact]
    public async Task BlockingWait_TheGateAdvancesUnderSuppression_SoOneUnsuppressedSampleDelivers()
    {
        /* Suppression is evaluate-but-don't-deliver, for the GATE and not just the send: a suppressed streak
           counts, so un-acknowledging a server reports the condition it is in rather than starting a fresh
           K-sample wait — the CPU and tempdb twins' rule. */
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = 60;
        var engine = h.Build();

        var at = await DriveBlockingWaitAsync(engine, h, 90_000, samples: AlertEngine.BlockingWaitBreachSamples, from: Harness.SampleBase, suppressed: true);
        Assert.Empty(h.Deliverer.Outcomes);

        await DriveBlockingWaitAsync(engine, h, 90_000, samples: 1, from: at);
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task BlockingWait_PersistsTheStreakUnderItsOwnMetric_AndResumesAcrossARestart()
    {
        /* The persisted record lives under the alert's own metric name in the SAME (server, metric) table the CPU
           and tempdb gates use — which is why no migration rung was needed — and a partly-built streak survives a
           restart, so a real event spanning a service restart is not delayed by K samples. */
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = 60;

        var at = await DriveBlockingWaitAsync(h.Build(), h, 90_000, samples: AlertEngine.BlockingWaitBreachSamples - 1, from: Harness.SampleBase);
        Assert.Empty(h.Deliverer.Outcomes);

        var persisted = Assert.Single(h.StateStore.Persistence);
        Assert.Equal(Key, persisted.Key.Key);
        Assert.Equal(AlertEngine.BlockingWaitPersistenceMetric, persisted.Key.Metric);
        Assert.Equal(AlertEngine.BlockingWaitBreachSamples - 1, persisted.Value.State.ConsecutiveBreaches);
        Assert.False(persisted.Value.State.Firing);
        Assert.Equal(at, persisted.Value.LastObservedSampleUtc);

        /* A brand-new engine over the same state store IS the restart; the very next collection completes the
           streak. */
        await DriveBlockingWaitAsync(h.Build(), h, 90_000, samples: 1, from: at);
        Assert.Single(h.Deliverer.Outcomes);
        Assert.True(Assert.Single(h.StateStore.Persistence).Value.State.Firing);
    }

    [Fact]
    public async Task BlockingWait_ARestartDoesNotReAnnounceAnAlreadyOpenIncident()
    {
        /* The reason the in-memory _activeBlockingWaitAlert flag had to go: it forgot the open incident on every
           restart, so the first post-restart sweep over standing blocking delivered the same page again. The
           persisted Firing bit tells the restarted engine the incident is open, and the seed stamps the cooldown
           clock so the reminder waits its full cooldown — the two-part guard the CPU and tempdb seeds carry. */
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = 60;
        /* The run that wrote the newest snapshot is the newest run: the blocking goes on. */
        h.Adapter.CollectorReadsOf = c => new CollectorReads(c, h.Adapter.BlockingWait?.SnapshotTime, 1);

        var at = await DriveBlockingWaitAsync(h.Build(), h, 180_000, samples: 1, from: Harness.SampleBase);
        Assert.Single(h.Deliverer.Outcomes);

        var restarted = h.Build();
        at = await DriveBlockingWaitAsync(restarted, h, 180_000, samples: 1, from: at);
        Assert.Single(h.Deliverer.Outcomes);

        /* The stamped clock is a COOLDOWN, not a silence: once it elapses the reminder is delivered as usual. */
        h.Now = h.Now.AddMinutes(6);
        at = await DriveBlockingWaitAsync(restarted, h, 180_000, samples: 1, from: at);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);

        await DriveBlockingWaitAsync(restarted, h, 1_000, samples: 1, from: at);
        Assert.Single(h.Resolutions);
        Assert.False(Assert.Single(h.StateStore.Persistence).Value.State.Firing);
    }

    [Fact]
    public void BlockingWaitGateConstants_AreTheNumbersErikRuled()
    {
        /* Q4 on #3653, verbatim: "fire on a single snapshot at N = 3× the configured Blocking Wait Time threshold;
           otherwise K = 3 consecutive collections through the shared AlertPersistenceGate." The numbers are a
           ruling over a measurement (102 episodes, 97 single-snapshot, p99 1,509 s / 145 sessions on one production
           store class), so they are pinned rather than left to drift. ONE clear keeps the pre-gate resolve, for
           the tempdb arm's reason. */
        Assert.Equal(3, AlertEngine.BlockingWaitSingleSnapshotMultiplier);
        Assert.Equal(3, AlertEngine.BlockingWaitBreachSamples);
        Assert.Equal(1, AlertEngine.BlockingWaitClearSamples);
        Assert.Equal(1.5, AlertEngine.BlockingWaitEpisodeGapFactor);

        /* The tokens the fire payload carries are the ones the brief named, derived from the constants so they
           cannot lie after a change — and pinned to the literals so a change is a visible decision. */
        Assert.Equal("single_snapshot_3x", AlertEngine.BlockingWaitFiredBySingleSnapshot);
        Assert.Equal("consecutive_k3", AlertEngine.BlockingWaitFiredByConsecutive);
        Assert.Equal("Fired By", AlertContextBuilders.BlockingWaitFiredByLabel);

        /* The persisted subject is the metric an operator already knows — the mute context's, the history row's
           and the resolve's spelling — and distinct from the other two gated metrics' rows. */
        Assert.Equal("Blocking Wait Time", AlertEngine.BlockingWaitPersistenceMetric);
        Assert.NotEqual(AlertEngine.CpuPersistenceMetric, AlertEngine.BlockingWaitPersistenceMetric);
        Assert.NotEqual(AlertEngine.TempDbSpacePersistenceMetric, AlertEngine.BlockingWaitPersistenceMetric);
    }

    /* ---------------- deadlocks ---------------- */

    [Fact]
    public async Task Deadlock_FiresWithFingerprintedContext_ThenWatermarkBlocksTheRefire()
    {
        /* Lite AlertEngine.cs:213-260 — the same #1091 gate, and the built context carries the
           #1140 involved-object fingerprint. */
        var h = new Harness();
        h.Settings.DeadlockEnabled = true;
        var engine = h.Build();

        h.Adapter.Deadlocks.Add(DeadlockRow());
        await engine.EvaluateServerAsync(Harness.Snapshot());
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Deadlocks Detected", fired.MetricName);
        Assert.NotNull(fired.Context);
        Assert.NotNull(fired.Context!.Incidents);
        Assert.False(string.IsNullOrEmpty(fired.Context.Incidents![0].DedupKey));
        Assert.Contains((Key, AlertEngine.DeadlockWatermarkMetric, 1), h.StateStore.SavedEdge);

        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task Deadlock_WatermarkSeededFromStore_PreventsThePostRestartRefire()
    {
        /* #1145 — Lite seeds its in-memory watermarks from the persisted store at startup
           (MainWindow.xaml.cs:1563-1579); the engine seeds per-key on first evaluation. */
        var h = new Harness();
        h.Settings.DeadlockEnabled = true;
        h.StateStore.EdgeWatermarks[(Key, AlertEngine.DeadlockWatermarkMetric)] = 1;

        h.Adapter.Deadlocks.Add(DeadlockRow());
        await h.Build().EvaluateServerAsync(Harness.Snapshot());
        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task Deadlock_AFailedWatermarkReadOnTheFirstSweep_SkipsTheCheck_AndTheNextSweepSeedsFromTheSavedWatermark()
    {
        /* #7295: the saved watermark (1) covers the report in the window. A store that cannot be read used to look like a store with
           no row: the key was marked seeded at 0 and the report was paged again. The failed read now leaves the key unseeded and
           the deadlock check is skipped for that sweep, so nothing is paged and nothing is saved. */
        var h = new Harness();
        h.Settings.DeadlockEnabled = true;
        h.StateStore.EdgeWatermarks[(Key, AlertEngine.DeadlockWatermarkMetric)] = 1;
        h.StateStore.FailEdgeLoads = 1;
        var engine = h.Build();

        h.Adapter.Deadlocks.Add(DeadlockRow());
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.StateStore.SavedEdge);

        /* The store works again. The next sweep reads the saved watermark and the report it covers stays quiet, once the cooldown is out too. */
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.StateStore.SavedEdge);

        /* The positive control: the check can page once it is seeded. Under the #7086 rule a rise inside an open episode does not page,
           so the report leaves the hour (the episode ends and the watermark resets) and a new deadlock is a new episode. */
        h.Adapter.Deadlocks.Clear();
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Empty(h.Deliverer.Outcomes);
        h.Adapter.Deadlocks.Add(DeadlockRow());
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal("Deadlocks Detected", Assert.Single(h.Deliverer.Outcomes).MetricName);
    }

    [Fact]
    public async Task Blocking_AFailedWatermarkReadOnTheFirstSweep_SkipsTheCheck_AndTheNextSweepSeedsFromTheSavedWatermark()
    {
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.StateStore.EdgeWatermarks[(Key, AlertEngine.BlockingWatermarkMetric)] = 1;
        h.StateStore.FailEdgeLoads = 1;
        var engine = h.Build();

        h.Adapter.Blocking.Add(BlockingRow(55));
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.StateStore.SavedEdge);

        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.StateStore.SavedEdge);

        h.Adapter.Blocking.Add(BlockingRow(77));
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal("2", Assert.Single(h.Deliverer.Outcomes).CurrentValue);
    }

    [Fact]
    public async Task AFailedWatermarkRead_IsReadAgainOnEverySweep_AndTheTwoSkippedChecksFetchNothing()
    {
        /* #7295: a store that stays unreadable is asked again on every sweep, and blocking and deadlocks read nothing and page
           nothing meanwhile. The two loads of one seed count as one attempt, because the first one throws. */
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.DeadlockEnabled = true;
        h.StateStore.FailEdgeLoads = 100;
        var engine = h.Build();

        h.Adapter.Blocking.Add(BlockingRow(55));
        h.Adapter.Deadlocks.Add(DeadlockRow());
        await engine.EvaluateServerAsync(Harness.Snapshot());
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Equal(2, h.StateStore.EdgeLoadAttempts);
        Assert.Equal(0, h.Adapter.BlockingFetches + h.Adapter.DeadlockFetches);

        /* The positive control: the same two checks page once the store can be read, with no saved watermark to hold them. */
        h.StateStore.FailEdgeLoads = 0;
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Contains(h.Deliverer.Outcomes, o => o.MetricName == "Blocking Detected");
        Assert.Contains(h.Deliverer.Outcomes, o => o.MetricName == "Deadlocks Detected");
    }

    [Fact]
    public async Task AWatermarkReadThatKeepsFailing_SeedsEmptyOnTheThirdSweep_AndTheEventsPage_AndALaterWorkingStoreChangesNothing()
    {
        /* #7295 round 3: a state table that stays unreadable while the collected data is readable must not hold blocking and deadlocks
           back for as long as the failure lasts. The first two failed sweeps skip both checks. The third failed read seeds both
           watermarks empty (what every sweep did before #7295: at worst one duplicate page), and the checks run. */
        var h = new Harness();
        var log = new CapturingTestLogger();
        h.Logger = log;
        h.Settings.BlockingEnabled = true;
        h.Settings.DeadlockEnabled = true;
        h.StateStore.FailEdgeLoads = 100;
        var engine = h.Build();
        h.Adapter.Blocking.Add(BlockingRow(55));
        h.Adapter.Deadlocks.Add(DeadlockRow());

        for (var sweep = 1; sweep < SeedLoadCap.MaxFailedLoads; sweep++)
        {
            await engine.EvaluateServerAsync(Harness.Snapshot());
            Assert.Empty(h.Deliverer.Outcomes);
            Assert.Equal(sweep, h.StateStore.EdgeLoadAttempts);
            Assert.Empty(CapWarnings(log));
        }

        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(SeedLoadCap.MaxFailedLoads, h.StateStore.EdgeLoadAttempts);
        Assert.Contains(h.Deliverer.Outcomes, o => o.MetricName == "Blocking Detected");
        Assert.Contains(h.Deliverer.Outcomes, o => o.MetricName == "Deadlocks Detected");

        /* One warning, naming the step, the store and the server, and saying a duplicate page is possible. */
        var warning = Assert.Single(CapWarnings(log));
        Assert.Contains("blocking and deadlock count watermarks", warning, StringComparison.Ordinal);
        Assert.Contains(nameof(FakeStateStore), warning, StringComparison.Ordinal);
        Assert.Contains(Key, warning, StringComparison.Ordinal);
        Assert.Contains("sent once more", warning, StringComparison.Ordinal);

        /* The store works again, with a saved watermark that would have held the report. The step is done for the life of the process,
           the same as after a seed that worked: nothing is loaded again and nothing pages again. */
        var paged = h.Deliverer.Outcomes.Count;
        h.StateStore.FailEdgeLoads = 0;
        h.StateStore.EdgeWatermarks[(Key, AlertEngine.BlockingWatermarkMetric)] = 0;
        h.StateStore.EdgeWatermarks[(Key, AlertEngine.DeadlockWatermarkMetric)] = 0;
        h.Now = h.Now.AddMinutes(30);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(SeedLoadCap.MaxFailedLoads, h.StateStore.EdgeLoadAttempts);
        Assert.Equal(paged, h.Deliverer.Outcomes.Count);
        Assert.Single(CapWarnings(log));
    }

    /// <summary>The warning that says a seed step was given up on after its failed reads (#7295 round 3), apart from the alert lines logged at the same level.</summary>
    private static List<string> CapWarnings(CapturingTestLogger log) =>
        log.Lines.Where(l => l.StartsWith("Warning:", StringComparison.Ordinal) && l.Contains("sweeps in a row", StringComparison.Ordinal)).ToList();

    [Fact]
    public async Task AWatermarkReadThatFailsLessOftenThanTheCap_NeverSeedsEmpty()
    {
        /* #7295 round 3: the cap counts failed sweeps in a row for a step. Two failures and a working store seed the saved watermark,
           and the report it covers stays quiet. The positive control for the cap above: it does not fire early. */
        var h = new Harness();
        var log = new CapturingTestLogger();
        h.Logger = log;
        h.Settings.DeadlockEnabled = true;
        h.StateStore.EdgeWatermarks[(Key, AlertEngine.DeadlockWatermarkMetric)] = 1;
        h.StateStore.FailEdgeLoads = SeedLoadCap.MaxFailedLoads - 1;
        var engine = h.Build();
        h.Adapter.Deadlocks.Add(DeadlockRow());

        for (var sweep = 0; sweep < SeedLoadCap.MaxFailedLoads + 2; sweep++)
        {
            h.Now = h.Now.AddMinutes(6);
            await engine.EvaluateServerAsync(Harness.Snapshot());
        }

        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(CapWarnings(log));
    }

    [Fact]
    public async Task Deadlock_TotalOccurrences_AccumulateAcrossThrottledDeliveries()
    {
        /* #2216 end to end. Delivery one carries one deadlock; two more happen before the next eligible
           delivery. The window gauge reads 3 and the monotonic total reads 3 — the number a consumer that
           missed the middle of the incident needs, and the number the gauge alone cannot give it (a reading
           of 3 could equally mean "three new" or "one new, two aged out"). */
        var h = new Harness();
        h.Settings.DeadlockEnabled = true;
        var engine = h.Build();

        h.Adapter.Deadlocks.Add(DeadlockRow());
        await engine.EvaluateServerAsync(Harness.Snapshot());

        var first = Assert.Single(h.Deliverer.Outcomes);
        var firstIncident = Assert.Single(first.Context!.Incidents!);
        Assert.Equal(1, firstIncident.OccurrenceCount);
        Assert.Equal(1L, firstIncident.TotalOccurrences);
        Assert.Equal(h.Now, firstIncident.IncidentStartedUtc);

        /* Same fingerprint (identical graphs), so this is the same incident continuing. #7086: a count rise inside an
           open episode no longer pages, so the second delivery is the rise to the Critical rate (20 an hour), the
           one rise that still does. */
        for (var i = 0; i < 20; i++)
        {
            h.Adapter.Deadlocks.Add(DeadlockRow());
        }

        var openedAt = h.Now;
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        var second = h.Deliverer.Outcomes[1];
        var secondIncident = Assert.Single(second.Context!.Incidents!);
        Assert.Equal(21, secondIncident.OccurrenceCount);
        Assert.Equal(21L, secondIncident.TotalOccurrences);

        /* The start time did NOT move — that is how the consumer tells a continuation from a new incident
           that happens to read 3. */
        Assert.Equal(openedAt, secondIncident.IncidentStartedUtc);

        var persisted = h.StateStore.Occurrences[(Key, AlertEngine.DeadlockWatermarkMetric)];
        Assert.Equal(21L, persisted[secondIncident.DedupKey].TotalOccurrences);
    }

    [Fact]
    public async Task Deadlock_OccurrencesAreObservedOnSweepsThatDeliverNothing()
    {
        /* PR #2221's review: with the accumulation inside the Fire branch, no sweep between two deliveries
           observed anything, so an event the window retired during the cooldown cancelled an arrival and the
           arrival was never counted. The observation now runs on every sweep that fetched rows. */
        var h = new Harness();
        h.Settings.DeadlockEnabled = true;
        var engine = h.Build();

        h.Adapter.Deadlocks.Add(DeadlockRow());
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        /* Two more deadlocks INSIDE the cooldown — no delivery, but the count must still be observed. */
        h.Adapter.Deadlocks.Add(DeadlockRow());
        h.Adapter.Deadlocks.Add(DeadlockRow());
        h.Now = h.Now.AddMinutes(1);
        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Single(h.Deliverer.Outcomes);   /* the cooldown suppressed the delivery */

        var persisted = h.StateStore.Occurrences[(Key, AlertEngine.DeadlockWatermarkMetric)];
        Assert.Equal(3L, Assert.Single(persisted).Value.TotalOccurrences);
    }

    [Fact]
    public async Task Deadlock_OccurrenceStateSeededFromStore_ContinuesTheIncidentAcrossARestart()
    {
        /* The reason the counter is persisted at all: a total that reset on every service restart would be a
           second gauge wearing a total's name. A fresh engine (new in-memory state, as after a restart)
           seeded from the store must keep counting the incident it finds there. */
        var discovery = new Harness();
        discovery.Settings.DeadlockEnabled = true;
        discovery.Adapter.Deadlocks.Add(DeadlockRow());
        await discovery.Build().EvaluateServerAsync(Harness.Snapshot());
        var dedupKey = Assert.Single(Assert.Single(discovery.Deliverer.Outcomes).Context!.Incidents!).DedupKey;

        var restarted = new Harness();
        restarted.Settings.DeadlockEnabled = true;
        var openedAt = restarted.Now.AddMinutes(-20);
        restarted.StateStore.Occurrences[(Key, AlertEngine.DeadlockWatermarkMetric)] =
            new Dictionary<string, IncidentOccurrenceState>(StringComparer.Ordinal)
            {
                [dedupKey] = new(
                    TotalOccurrences: 9,
                    ObservedWindowCount: 2,
                    IncidentStartedUtc: openedAt,
                    LastObservedUtc: restarted.Now.AddMinutes(-5)),
            };

        restarted.Adapter.Deadlocks.Add(DeadlockRow());
        restarted.Adapter.Deadlocks.Add(DeadlockRow());
        restarted.Adapter.Deadlocks.Add(DeadlockRow());
        await restarted.Build().EvaluateServerAsync(Harness.Snapshot());

        var incident = Assert.Single(Assert.Single(restarted.Deliverer.Outcomes).Context!.Incidents!);

        /* 9 already counted, the window rose from 2 to 3, so one new occurrence: 10. */
        Assert.Equal(10L, incident.TotalOccurrences);
        Assert.Equal(openedAt, incident.IncidentStartedUtc);
    }

    [Fact]
    public async Task Deadlock_FallingEdge_ClearsTheOccurrenceState()
    {
        /* When the condition clears, the incident is over and its counters go with it — otherwise the next
           incident on the same fingerprint reads as a continuation of this one, reporting an undercount
           under a start time that points at an incident the user already saw resolve. */
        var h = new Harness();
        h.Settings.DeadlockEnabled = true;
        var engine = h.Build();

        h.Adapter.Deadlocks.Add(DeadlockRow());
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.NotEmpty(h.StateStore.Occurrences[(Key, AlertEngine.DeadlockWatermarkMetric)]);

        h.Adapter.Deadlocks.Clear();
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Contains(h.Resolutions, r => r.MetricName == "Deadlocks Detected");
        Assert.Empty(h.StateStore.Occurrences[(Key, AlertEngine.DeadlockWatermarkMetric)]);
    }

    [Fact]
    public async Task Blocking_TotalOccurrences_RideOnTheBlockingIncidentsToo()
    {
        /* Both count gates go through the same accumulator — the blocking half is not an afterthought, it is
           the other half of the reported feature. */
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        var engine = h.Build();

        h.Adapter.Blocking.Add(BlockingRow(55));
        await engine.EvaluateServerAsync(Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Blocking Detected");
        var incident = Assert.Single(fired.Context!.Incidents!);
        Assert.Equal(1L, incident.TotalOccurrences);
        Assert.Equal(h.Now, incident.IncidentStartedUtc);
        Assert.Contains((Key, AlertEngine.BlockingWatermarkMetric, 1), h.StateStore.SavedOccurrences);
    }

    [Fact]
    public async Task Deadlock_WhollyExcludedDatabaseGraphs_DontCount()
    {
        /* Lite AlertEngine.cs:198-205 + AlertContextBuilders.IsDeadlockExcluded — a deadlock
           whose processes ALL ran in excluded databases is dropped from the count. */
        var h = new Harness();
        h.Settings.DeadlockEnabled = true;
        h.Settings.ExcludedDatabasesList.Add("ExcludedDb");

        h.Adapter.Deadlocks.Add(DeadlockRow(database: "ExcludedDb"));
        await h.Build().EvaluateServerAsync(Harness.Snapshot());
        Assert.Empty(h.Deliverer.Outcomes);

        h.Adapter.Deadlocks.Add(DeadlockRow(database: "StackOverflow"));
        await h.Build().EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal("1", Assert.Single(h.Deliverer.Outcomes).CurrentValue);
    }

    [Fact]
    public async Task Deadlock_ClearBelowTheThreshold_DoesNotCountExcludedDatabases()
    {
        var h = new Harness();
        h.Settings.DeadlockEnabled = true;
        h.Settings.DeadlockCountThreshold = 3;
        h.Settings.ExcludedDatabasesList.Add("ExcludedDb");
        var engine = h.Build();

        h.Adapter.Deadlocks.AddRange([DeadlockRow(), DeadlockRow(), DeadlockRow()]);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        h.Adapter.Deadlocks.Clear();
        h.Adapter.Deadlocks.AddRange([DeadlockRow(), DeadlockRow("ExcludedDb")]);
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());

        var cleared = Assert.Single(h.Resolutions, r => r.MetricName == AlertEngine.DeadlockWatermarkMetric);
        Assert.Contains(" 1 ", cleared.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(" 2 ", cleared.Message, StringComparison.Ordinal);
    }

    /* ---------------- deadlocks: the #3653 (A8e) grade ---------------- */

    /// <summary>
    /// The grade is the band's, over the engine's own one-hour window, and the count knob is not consulted
    /// for it: with the knob at 1, one deadlock fires WARNING (before #3653 the same row rendered red by
    /// name), nineteen in the hour is still WARNING, and twenty — <c>DeadlockCriticalPerHourDefault</c>,
    /// the #3368 measured tier that sits inside the empty [16, 89] interval of 14,448 server-hours — is
    /// CRITICAL. The tier rides on the context (what the row persists) and the outcome (what Darling's
    /// deliverer folds), equal by construction.
    /// </summary>
    [Theory]
    [InlineData(1, AlertSeverityLevel.Warning)]
    [InlineData(19, AlertSeverityLevel.Warning)]
    [InlineData(20, AlertSeverityLevel.Critical)]
    [InlineData(100, AlertSeverityLevel.Critical)]
    public async Task Deadlock_GradesWarningByDefault_AndCriticalAtTheBandsMeasuredRateTier(int deadlocks, AlertSeverityLevel expected)
    {
        var h = new Harness();
        h.Settings.DeadlockEnabled = true;
        var engine = h.Build();

        for (var i = 0; i < deadlocks; i++)
        {
            h.Adapter.Deadlocks.Add(DeadlockRow());
        }

        await engine.EvaluateServerAsync(Harness.Snapshot());
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Deadlocks Detected", fired.MetricName);
        Assert.Equal(deadlocks.ToString(), fired.CurrentValue);
        Assert.Equal(expected, fired.Severity);
        Assert.NotNull(fired.Context);
        Assert.Equal(expected, fired.Context!.SeverityOverride);
        /* The fire's own facts are untouched by the grade: the count and the knob are what they were. */
        Assert.Equal(deadlocks, fired.NumericCurrentValue);
        Assert.Equal(1d, fired.NumericThresholdValue);
    }

    /// <summary>
    /// The store-tunable pair, not the shipped one: an operator who raised Darling's V120 Critical tier to
    /// 31/hr (the <c>update_alert_settings</c> fixture value) must see 25 deadlocks grade WARNING on the
    /// alert exactly as the fleet card bands that hour — the reason the pair is plumbed through the settings
    /// contract rather than read from <c>DeadlockRateThresholds.Default</c> inside the engine.
    /// </summary>
    [Fact]
    public async Task Deadlock_GradesOnTheOperatorsRateTiers_NotTheShippedPair()
    {
        var h = new Harness();
        h.Settings.DeadlockEnabled = true;
        h.Settings.DeadlockRateThresholds = new DeadlockRateThresholds(7.0, 31.0);
        var engine = h.Build();

        for (var i = 0; i < 25; i++)
        {
            h.Adapter.Deadlocks.Add(DeadlockRow());
        }

        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(AlertSeverityLevel.Warning, Assert.Single(h.Deliverer.Outcomes).Severity);

        /* Same hour, six more: at the raised tier. The watermark gate lets the larger count through once
           the cooldown elapses; the grade follows the new count. */
        for (var i = 0; i < 6; i++)
        {
            h.Adapter.Deadlocks.Add(DeadlockRow());
        }

        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Equal(AlertSeverityLevel.Critical, h.Deliverer.Outcomes[1].Severity);
        Assert.Equal(AlertSeverityLevel.Critical, h.Deliverer.Outcomes[1].Context!.SeverityOverride);
    }

    /// <summary>The pure grade, at the seams the engine test above cannot drive one row at a time: the
    /// clamp on the record means a default struct grades on the FLOOR (1/hr), not on zero.</summary>
    [Fact]
    public void GradeDeadlockFire_IsTheBandsClassifier_OverTheEnginesOneHourWindow()
    {
        Assert.Equal(AlertSeverityLevel.Warning, AlertEngine.GradeDeadlockFire(1, DeadlockRateThresholds.Default));
        Assert.Equal(AlertSeverityLevel.Warning, AlertEngine.GradeDeadlockFire(19, DeadlockRateThresholds.Default));
        Assert.Equal(AlertSeverityLevel.Critical, AlertEngine.GradeDeadlockFire(20, DeadlockRateThresholds.Default));
        Assert.Equal(
            (int)PerformanceMonitor.Common.ServerHealthThresholds.DeadlockCriticalPerHourDefault,
            20);
        /* A default (all-zero) struct clamps to the floor: one deadlock is then "at or above 1/hr", Critical.
           That is the record's documented reading of a knob parked at zero, not this grade's opinion. */
        Assert.Equal(AlertSeverityLevel.Critical, AlertEngine.GradeDeadlockFire(1, default));
        Assert.Equal(1, AlertEngine.RollingCountWindowHours);
    }

    /* ---------------- CPU: the #3653 (A8e) grade ---------------- */

    /// <summary>
    /// WARNING at the knob, CRITICAL at the CPU health band's Critical bar (95% of a fixed host — the ONE
    /// ladder the fleet card and the Performance Calendar band on, #3539 A2), so a 100% fire no longer wears
    /// the amber an 80% one does while the card beside it is red. The DetailText is byte-identical to the
    /// pre-#3653 block: the context carries the tier and nothing else.
    /// </summary>
    [Theory]
    [InlineData(80, AlertSeverityLevel.Warning)]
    [InlineData(94, AlertSeverityLevel.Warning)]
    [InlineData(95, AlertSeverityLevel.Critical)]
    [InlineData(100, AlertSeverityLevel.Critical)]
    public async Task Cpu_GradesWarningAtTheKnob_AndCriticalAtTheBandsCriticalBar(double totalCpu, AlertSeverityLevel expected)
    {
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        var engine = h.Build();

        await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: totalCpu, samples: AlertEngine.SqlCpuBreachSamples, from: Harness.SampleBase);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("High CPU", fired.MetricName);
        Assert.Equal(expected, fired.Severity);
        Assert.NotNull(fired.Context);
        Assert.Equal(expected, fired.Context!.SeverityOverride);
        Assert.Empty(fired.Context.Details);
        Assert.Null(fired.Context.Incidents);
        Assert.Equal($"  Total CPU: {totalCpu:F0}%\n  Threshold: 80%", fired.DetailText);

        Assert.Equal(expected, AlertEngine.GradeCpuFire(totalCpu));
        Assert.Equal(95d, PerformanceMonitor.Common.ServerHealthThresholds.CpuCriticalPercent);
    }

    /* ---------------- poison waits (#3539 A4: the accumulation shape) ---------------- */

    private static readonly DateTime PoisonCollected = new(2026, 9, 18, 12, 0, 0, DateTimeKind.Unspecified);

    private static PoisonWaitAccumulation Poison(
        long accumulatedMs, string waitType = "THREADPOOL", long waits = 1, long observed = 10, DateTime? collected = null)
        => new(waitType, accumulatedMs, waits, observed, collected ?? PoisonCollected);

    /// <summary>
    /// The storm the retired shape could not see, in the engine: 300,000 THREADPOOL waits of 2 ms each is
    /// 600 seconds of worker starvation inside ten minutes — one task continuously starved for the whole
    /// window — and the old avg-ms-per-wait bar (500) read it as 2 ms and slept. It fires Warning, with the
    /// PostgreSQL twin's exact numeric pair (accumulated ms against the breached bar in ms), the severity on
    /// BOTH the outcome and the context override, one detail item carrying the remedy, and no incidents (the
    /// metric-level cooldown shape IncidentDeliveryFilter documents for this metric).
    /// </summary>
    [Fact]
    public async Task PoisonWait_FiresOnAccumulatedStarvation_NotPerWaitAverage()
    {
        var h = new Harness();
        h.Settings.PoisonWaitEnabled = true;
        h.Settings.PoisonWaitThresholdMs = 500;
        var engine = h.Build();

        h.Adapter.PoisonWaits.Add(Poison(600_000, waits: 300_000));
        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Equal(PoisonWaitEvaluator.WindowMinutes, h.Adapter.PoisonWaitWindowMinutesAsked);
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Poison Wait", fired.MetricName);
        Assert.Equal("THREADPOOL (600s in 10m)", fired.CurrentValue);
        Assert.Equal("600s accumulated over 10m (an average of 1 task continuously waiting)", fired.ThresholdValue);
        Assert.Equal(600_000d, fired.NumericCurrentValue);
        Assert.Equal(600_000d, fired.NumericThresholdValue);
        Assert.Equal(AlertSeverityLevel.Warning, fired.Severity);
        Assert.Equal(
            "[THREADPOOL] 600s of wait accumulated in the last 10 minutes across 300,000 waits. On average 1.0 task continuously stuck",
            fired.ShortMessage);

        Assert.NotNull(fired.Context);
        Assert.Equal(AlertSeverityLevel.Warning, fired.Context!.SeverityOverride);
        Assert.Null(fired.Context.Incidents);
        var detail = Assert.Single(fired.Context.Details);
        Assert.Equal("THREADPOOL", detail.Heading);
        Assert.Contains(detail.Fields, f => f.Item1 == "Remedy" && f.Item2 == PoisonWaitEvaluator.SqlServerRemedyFor("THREADPOOL"));
        Assert.Contains(detail.Fields, f => f.Item1 == "Accumulated wait" && f.Item2 == "600 s over the last 10 min");
        Assert.NotNull(fired.DetailText);
        Assert.Contains("Remedy", fired.DetailText, StringComparison.Ordinal);
    }

    /// <summary>
    /// The false page the retired shape produced: ONE wait of 600 ms is 600 ms of accumulated wait — 0.001
    /// average tasks stuck — and the old bar (avg 600 &gt;= 500) paged CRITICAL on it. Silent now, and so is
    /// every shape the 43-server fleet measurement actually produced: the worst ten-minute bucket anywhere
    /// (5,795 ms of THREADPOOL), the 703-task 8.2 ms row (5,779 ms), and the daily compile burst just under
    /// the old bar (8 tasks, 3,154 ms at 394 ms average).
    /// </summary>
    [Theory]
    [InlineData(600, 1)]
    [InlineData(5_795, 703)]
    [InlineData(5_779, 703)]
    [InlineData(3_154, 8)]
    [InlineData(599_999, 100_000)]
    public async Task PoisonWait_OneSlowWait_AndEveryMeasuredFleetBucket_StaySilent(long accumulatedMs, long waits)
    {
        var h = new Harness();
        h.Settings.PoisonWaitEnabled = true;
        var engine = h.Build();

        h.Adapter.PoisonWaits.Add(Poison(accumulatedMs, waits: waits));
        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.Resolutions);
    }

    /// <summary>
    /// Graded, matching the PostgreSQL twin's boundaries exactly: Critical at ten tasks continuously stuck
    /// (6,000,000 ms), and the threshold text names the bar that was crossed rather than always the Warning
    /// one. The map arm for "Poison Wait" is CRITICAL for override-less renders (pre-#3539 history rows,
    /// which WERE presence-flat critical); a live Critical fire agrees with it, a live Warning fire overrides
    /// it through the context.
    /// </summary>
    [Fact]
    public async Task PoisonWait_GradesCritical_AtTenTasksContinuouslyStuck()
    {
        var h = new Harness();
        h.Settings.PoisonWaitEnabled = true;
        var engine = h.Build();

        h.Adapter.PoisonWaits.Add(Poison(6_000_000, waitType: "RESOURCE_SEMAPHORE", waits: 4_000));
        await engine.EvaluateServerAsync(Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(AlertSeverityLevel.Critical, fired.Severity);
        Assert.Equal(AlertSeverityLevel.Critical, fired.Context!.SeverityOverride);
        Assert.Equal("6,000s accumulated over 10m (an average of 10 tasks continuously waiting)", fired.ThresholdValue);
        Assert.Equal(6_000_000d, fired.NumericThresholdValue);
        Assert.Contains(fired.Context.Details.Single().Fields, f => f.Item1 == "Severity" && f.Item2 == "CRITICAL");
    }

    /// <summary>
    /// Per wait type, worst-first: a Critical RESOURCE_SEMAPHORE (10.0 avg tasks stuck) leads a Warning
    /// THREADPOOL (9.8 — just under the Critical bar), the mute key follows the worst type (Lite's documented
    /// limitation, unchanged), the alert's severity is the worst type's, and a third type under the Warning
    /// bar neither fires nor rides along — it is not in CurrentValue and has no detail item.
    /// </summary>
    [Fact]
    public async Task PoisonWait_JudgesEachWaitTypeIndependently_WorstFirst_MutesOnTheWorst()
    {
        var h = new Harness();
        h.Settings.PoisonWaitEnabled = true;
        AlertMuteContext? muteAsked = null;
        h.IsMuted = ctx => { muteAsked = ctx; return false; };
        var engine = h.Build();

        h.Adapter.PoisonWaits.Add(Poison(5_900_000, waitType: "THREADPOOL", waits: 1_000_000));          /* Warning */
        h.Adapter.PoisonWaits.Add(Poison(6_000_000, waitType: "RESOURCE_SEMAPHORE", waits: 100));         /* Critical */
        h.Adapter.PoisonWaits.Add(Poison(5_795, waitType: "RESOURCE_SEMAPHORE_QUERY_COMPILE", waits: 8)); /* under the bar */
        await engine.EvaluateServerAsync(Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("RESOURCE_SEMAPHORE (6,000s in 10m), THREADPOOL (5,900s in 10m)", fired.CurrentValue);
        Assert.Equal(AlertSeverityLevel.Critical, fired.Severity);
        Assert.Equal("RESOURCE_SEMAPHORE", muteAsked!.WaitType);
        Assert.Equal("Poison Wait", muteAsked.MetricName);
        Assert.Equal(2, fired.Context!.Details.Count);
        Assert.DoesNotContain("RESOURCE_SEMAPHORE_QUERY_COMPILE", fired.CurrentValue, StringComparison.Ordinal);
    }

    /// <summary>
    /// The clear arm needs an OBSERVATION. Active, then a sweep whose read returns a row under the bar
    /// (the window has aged the wait out — "observed and quiet") clears with the windowed message. But
    /// FIRST, a sweep whose read returns NO rows at all (the collector delivered nothing in ten minutes)
    /// neither clears nor fires: an absent measurement is not evidence of quiet (#3282's rule for CPU),
    /// where the retired shape announced "Poison Waits Cleared" on that same silence.
    /// </summary>
    [Fact]
    public async Task PoisonWait_HoldsOnAnEmptyRead_AndClearsOnlyOnAnObservedQuietWindow()
    {
        var h = new Harness();
        h.Settings.PoisonWaitEnabled = true;
        var engine = h.Build();

        h.Adapter.PoisonWaits.Add(Poison(900_000, waits: 30_000));
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        /* Collector silent: no wait_stats rows for any poison type inside the window. Hold. */
        h.Adapter.PoisonWaits.Clear();
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);
        Assert.Empty(h.Resolutions);

        /* Rows again, summing to zero across ten observed intervals — the window aged the storm out. A
           zero sum is what a genuinely idle window AND a window of the calculator's (0, 0) "unknowable"
           markers both read as; the sum treats them identically (nothing added either way), and the
           observation that lets the flag clear is the collector delivering rows, not the zero itself. */
        h.Adapter.PoisonWaits.Add(Poison(0, waits: 0, observed: 10, collected: PoisonCollected.AddMinutes(12)));
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);
        var resolution = Assert.Single(h.Resolutions);
        Assert.Equal("Poison Waits Cleared", resolution.Title);
        Assert.Equal("SRV-A: Poison wait accumulated over the last 10 minutes back below threshold", resolution.Message);

        /* Cleared is an edge: the next quiet sweep says nothing more. */
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Resolutions);
    }

    /// <summary>
    /// A sub-bar row that is not zero also clears — the measured fleet's own worst bucket (5,795 ms) is
    /// "quiet" by this alert's definition — and the retired knob plays no part in that judgement either:
    /// a threshold of 1 ms, which under the old shape made every row a poison wait, changes nothing.
    /// </summary>
    [Fact]
    public async Task PoisonWait_ClearsOnASubBarWindow_RegardlessOfTheRetiredKnob()
    {
        var h = new Harness();
        h.Settings.PoisonWaitEnabled = true;
        h.Settings.PoisonWaitThresholdMs = 1;
        var engine = h.Build();

        h.Adapter.PoisonWaits.Add(Poison(600_000, waits: 300_000));
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        h.Adapter.PoisonWaits.Clear();
        h.Adapter.PoisonWaits.Add(Poison(5_795, waits: 703, collected: PoisonCollected.AddMinutes(11)));
        h.Now = h.Now.AddMinutes(11);
        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Single(h.Deliverer.Outcomes);
        Assert.Single(h.Resolutions);
    }

    [Fact]
    public async Task PoisonWait_DoesNotRefire_OnTheSameCollectionTime_EvenAfterCooldownElapses()
    {
        /* #2704, unchanged in substance by the accumulation shape: the read adapter's window can hand
           back the SAME newest row across multiple sweeps when the collector's delivered cadence lags
           the alert cooldown — observed live as byte-identical "Poison Wait" alerts ~5-7 minutes apart
           on the same server. Cooldown elapsing is not proof a fresh observation exists; re-firing on an
           unrefreshed collection_time reports the same window twice. */
        var h = new Harness();
        h.Settings.PoisonWaitEnabled = true;
        var engine = h.Build();

        var firstCollection = new DateTime(2026, 8, 31, 6, 0, 0, DateTimeKind.Utc);
        h.Adapter.PoisonWaits.Add(Poison(700_000, waitType: "RESOURCE_SEMAPHORE_QUERY_COMPILE", waits: 134, collected: firstCollection));
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        /* Cooldown (5 min default) elapses, but the collector has not produced a new row yet —
           the adapter still hands back the identical newest collection_time. Must NOT re-fire. */
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        /* A genuinely new collection — even with the identical wait-type/value shape — is a fresh
           observation of the standing condition and must fire. */
        h.Now = h.Now.AddMinutes(6);
        h.Adapter.PoisonWaits.Clear();
        h.Adapter.PoisonWaits.Add(Poison(700_000, waitType: "RESOURCE_SEMAPHORE_QUERY_COMPILE", waits: 134, collected: firstCollection.AddMinutes(7)));
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    /// <summary>
    /// The freshness stamp is taken over the FIRING types only: a quiet type's newer row is not a new
    /// observation of the type that is over the bar, so it cannot unlock a re-fire on an unrefreshed sum.
    /// </summary>
    [Fact]
    public async Task PoisonWait_FreshnessFollowsTheFiringTypes_NotAQuietSibling()
    {
        var h = new Harness();
        h.Settings.PoisonWaitEnabled = true;
        var engine = h.Build();

        h.Adapter.PoisonWaits.Add(Poison(700_000, waitType: "THREADPOOL", collected: PoisonCollected));
        h.Adapter.PoisonWaits.Add(Poison(100, waitType: "RESOURCE_SEMAPHORE", collected: PoisonCollected));
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddMinutes(6);
        h.Adapter.PoisonWaits.Clear();
        h.Adapter.PoisonWaits.Add(Poison(700_000, waitType: "THREADPOOL", collected: PoisonCollected));
        h.Adapter.PoisonWaits.Add(Poison(100, waitType: "RESOURCE_SEMAPHORE", collected: PoisonCollected.AddMinutes(5)));
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);
    }

    /// <summary>
    /// Suppression (acknowledged / silenced server) evaluates but does not deliver, and it tracks the
    /// condition: the active flag still rises, so the later clear is still an edge; and a suppressed clear
    /// is silent too — exactly the shape every other family in this engine has.
    /// </summary>
    [Fact]
    public async Task PoisonWait_Suppressed_TracksTheConditionWithoutDelivering()
    {
        var h = new Harness();
        h.Settings.PoisonWaitEnabled = true;
        var engine = h.Build();

        h.Adapter.PoisonWaits.Add(Poison(700_000));
        await engine.EvaluateServerAsync(Harness.Snapshot(suppressed: true));
        Assert.Empty(h.Deliverer.Outcomes);

        h.Adapter.PoisonWaits.Clear();
        h.Adapter.PoisonWaits.Add(Poison(0, waits: 0, collected: PoisonCollected.AddMinutes(11)));
        await engine.EvaluateServerAsync(Harness.Snapshot(suppressed: true));
        Assert.Empty(h.Resolutions);

        /* Unsuppressed and still quiet: the flag already fell, so nothing is announced late. */
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Empty(h.Resolutions);
        Assert.Empty(h.Deliverer.Outcomes);
    }

    /* ---------------- long-running queries ---------------- */

    [Fact]
    public async Task LongRunningQuery_ForwardsEverySettingsKnobToTheAdapter_AndFires()
    {
        /* Lite AlertEngine.cs:346 — the read carries the threshold, cap, all five noise filters,
           and the excluded databases; :354 — minutes are integer division of seconds. */
        var h = new Harness();
        h.Settings.LongRunningQueryEnabled = true;
        h.Settings.ExcludedDatabasesList.Add("StageDb");

        h.Adapter.LongRunning.Add(new LongRunningQueryInfo
        {
            SessionId = 71,
            DatabaseName = "StackOverflow",
            QueryText = "SELECT COUNT(*) FROM Users",
            ElapsedSeconds = 2159, /* 35m 59s → "35m" via integer division */
            CpuTimeMs = 1000,
            QueryHash = "0x9AAF0129E4E9AD07"
        });
        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Long-Running Query", fired.MetricName);
        Assert.Equal("1 query, longest 35m", fired.CurrentValue);          /* :385 */
        Assert.Equal("30m", fired.ThresholdValue);
        Assert.Equal(35d, fired.NumericCurrentValue);                         /* :389 */

        var args = h.Adapter.LastLrqArgs!.Value;
        Assert.Equal(30, args.ThresholdMinutes);
        Assert.Equal(5, args.MaxResults);
        Assert.True(args.Diag && args.WaitFor && args.Backups && args.Misc && args.Cdc);
        Assert.Contains("StageDb", args.Excluded);
    }

    /* ---------------- long-running queries: the opt-out knob (#3653 A5, ruling Q5) ---------------- */

    private static LongRunningQueryInfo PermanentSession(int sessionId, string programName, string loginName, long elapsedSeconds = 100_000) => new()
    {
        SessionId = sessionId,
        DatabaseName = "StackOverflow",
        QueryText = "WAITFOR (RECEIVE TOP (1) * FROM dbo.WorkQueue), TIMEOUT 60000",
        ProgramName = programName,
        LoginName = loginName,
        ElapsedSeconds = elapsedSeconds,
        QueryHash = "0x" + sessionId.ToString("X16")
    };

    /// <summary>A named human's ad-hoc query — class 4 of the production read, the population the page is for.</summary>
    private static LongRunningQueryInfo HumanSession(int sessionId = 73, long elapsedSeconds = 2159) => new()
    {
        SessionId = sessionId, DatabaseName = "StackOverflow", QueryText = "SELECT COUNT(*) FROM Users",
        ProgramName = "Microsoft SQL Server Management Studio - Query", LoginName = "erik",
        ElapsedSeconds = elapsedSeconds, QueryHash = "0x9AAF0129E4E9AD07"
    };

    [Fact]
    public async Task LongRunningQuery_TheOptOutKnobTravelsIntoTheRead_Normalised()
    {
        /* THE Q5 RULING's mechanism: the two settings lists reach the READ, not a post-read filter, because the
           sessions they name are the longest-running on the server by construction and would fill the row cap
           (LongRunningQueryExclusions says why). Normalised on the way — trimmed, blanks dropped, case-insensitive
           dedupe — so a Settings-window string and an MCP array mean the same thing. */
        var h = new Harness();
        h.Settings.LongRunningQueryEnabled = true;
        h.Settings.LongRunningQueryExcludedProgramNamePrefixesList.AddRange(new[] { " HammerDB ", "hammerdb", "", "SQLAgent - TSQL JobStep" });
        h.Settings.LongRunningQueryExcludedLoginsList.AddRange(new[] { "svc_etl", " ", @"NT AUTHORITY\SYSTEM" });

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        var exclusions = h.Adapter.LastLrqExclusions;
        Assert.NotNull(exclusions);
        Assert.Equal(new[] { "HammerDB", "SQLAgent - TSQL JobStep" }, exclusions!.ProgramNamePrefixes);
        Assert.Equal(new[] { "svc_etl", @"NT AUTHORITY\SYSTEM" }, exclusions.Logins);
    }

    [Fact]
    public async Task LongRunningQuery_TheSeededDefaults_RemoveTheProductionReadsBackground_AndKeepTheHuman()
    {
        /* THE ADDENDUM's finding, as the engine sees it. The 7-day read of one large production store split the
           long-running population into four classes: SQL Agent job steps (program prefix), the two NT AUTHORITY
           service logins (multi-day CDC-shaped background), the application's admin login (NOT excluded — it carries
           the job wave but also real ad-hoc long-runners), and named humans (never excluded). With the SEEDED
           defaults and nothing else, the job step and the two service sessions are gone before the decision, the
           admin login's ad-hoc query and the human's are evaluated, and the card's split says which default did
           what — in SESSIONS, with the job step that ALSO runs as SYSTEM counted once, under the prefix. */
        var h = new Harness();
        h.Settings.LongRunningQueryEnabled = true;
        h.Settings.LongRunningQueryExcludedProgramNamePrefixesList.AddRange(LongRunningQueryExclusions.DefaultProgramNamePrefixes);
        h.Settings.LongRunningQueryExcludedLoginsList.AddRange(LongRunningQueryExclusions.DefaultLogins);

        /* Class 1: a job step under the admin login (the usual shape) and one under SYSTEM (matches both arms). */
        h.Adapter.LongRunning.Add(PermanentSession(61, "SQLAgent - TSQL JobStep (Job 0x1D6B0D2E7FB2A24C9B4E9A5E0B53F5C1 : Step 3)", "app_admin", elapsedSeconds: 3_600));
        h.Adapter.LongRunning.Add(PermanentSession(62, "sqlagent - tsql jobstep (Job 0x2A3B0D2E7FB2A24C9B4E9A5E0B53F5C1 : Step 1)", @"NT AUTHORITY\SYSTEM", elapsedSeconds: 2_400));
        /* Class 2: the multi-day background under the two service principals, generic driver program names. */
        h.Adapter.LongRunning.Add(PermanentSession(63, ".Net SqlClient Data Provider", @"nt authority\system", elapsedSeconds: 500_000));
        h.Adapter.LongRunning.Add(PermanentSession(64, "Replication Log Reader", @"NT AUTHORITY\NETWORK SERVICE", elapsedSeconds: 700_000));
        /* Class 3: the admin login's OWN ad-hoc query — evaluated, because blinding the login would hide this. */
        h.Adapter.LongRunning.Add(new LongRunningQueryInfo
        {
            SessionId = 65, DatabaseName = "StackOverflow", QueryText = "UPDATE Posts SET Score = Score + 1",
            ProgramName = "Microsoft SQL Server Management Studio - Query", LoginName = "app_admin",
            ElapsedSeconds = 4_000, QueryHash = "0x1111111111111111"
        });
        /* Class 4: the human. */
        h.Adapter.LongRunning.Add(HumanSession());

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Long-Running Query", fired.MetricName);
        Assert.Equal("2 queries, longest 66m", fired.CurrentValue);
        Assert.StartsWith("Session #65 running 66m", fired.ShortMessage, StringComparison.Ordinal);
        /* The excluded sessions are not on the card as SESSIONS (the knob item lists the prefix itself, by design). */
        Assert.DoesNotContain("Job 0x", fired.DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain("Replication Log Reader", fired.DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain("Session #61", fired.DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain("Session #63", fired.DetailText, StringComparison.Ordinal);

        var knobItem = fired.Context!.Details[^1];
        Assert.Equal("4 sessions over the threshold were excluded by the opt-out knob", knobItem.Heading);
        Assert.Equal("4", Assert.Single(knobItem.Fields, f => f.Label == AlertContextBuilders.LongRunningQueryExcludedCountLabel).Value);
        /* 61 and 62 by prefix (62 also matched SYSTEM — counted here, once); 63 and 64 by login. */
        Assert.Equal("2", Assert.Single(knobItem.Fields, f => f.Label == AlertContextBuilders.LongRunningQueryExcludedByProgramPrefixLabel).Value);
        Assert.Equal("2", Assert.Single(knobItem.Fields, f => f.Label == AlertContextBuilders.LongRunningQueryExcludedByLoginLabel).Value);
        Assert.Equal("SQLAgent - TSQL JobStep", Assert.Single(knobItem.Fields, f => f.Label == "Excluded Program Prefixes").Value);
        Assert.Equal(@"NT AUTHORITY\SYSTEM, NT AUTHORITY\NETWORK SERVICE", Assert.Single(knobItem.Fields, f => f.Label == "Excluded Logins").Value);
    }

    [Fact]
    public async Task LongRunningQuery_AnExcludedSessionIsNotEvaluated_AndTheCardCountsIt()
    {
        /* Measured on one production store class: 191 distinct sessions over the 30-minute bar in 7 days, the p90
           seen in 6,192 snapshots — permanent background requests no gate can separate from a runaway query. With
           the knob set, the permanent session is not read into the decision at all (not counted in "N queries",
           not the longest, not fingerprinted), and the card's knob item says how many the knob removed, by arm, so
           the operator can see it working. */
        var h = new Harness();
        h.Settings.LongRunningQueryEnabled = true;
        h.Settings.LongRunningQueryExcludedProgramNamePrefixesList.Add("QueueWorker");
        h.Settings.LongRunningQueryExcludedLoginsList.Add("svc_replication");

        h.Adapter.LongRunning.Add(PermanentSession(71, "QueueWorker v2.1 (pool 7)", "app_user", elapsedSeconds: 500_000));   /* prefix */
        h.Adapter.LongRunning.Add(PermanentSession(72, "Replication Reader", "SVC_Replication", elapsedSeconds: 400_000));  /* exact login, any case */
        h.Adapter.LongRunning.Add(HumanSession());

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Long-Running Query", fired.MetricName);
        /* One query, and the longest is the 35-minute one — the two permanent sessions never entered the count. */
        Assert.Equal("1 query, longest 35m", fired.CurrentValue);
        Assert.Equal(35d, fired.NumericCurrentValue);
        Assert.StartsWith("Session #73 running 35m", fired.ShortMessage, StringComparison.Ordinal);

        /* The knob's receipt: appended after the session items, never in front of them. */
        Assert.NotNull(fired.Context);
        var knobItem = fired.Context!.Details[^1];
        Assert.Equal("2 sessions over the threshold were excluded by the opt-out knob", knobItem.Heading);
        Assert.Equal("2", Assert.Single(knobItem.Fields, f => f.Label == AlertContextBuilders.LongRunningQueryExcludedCountLabel).Value);
        Assert.Equal("1", Assert.Single(knobItem.Fields, f => f.Label == AlertContextBuilders.LongRunningQueryExcludedByProgramPrefixLabel).Value);
        Assert.Equal("1", Assert.Single(knobItem.Fields, f => f.Label == AlertContextBuilders.LongRunningQueryExcludedByLoginLabel).Value);
        Assert.Equal("QueueWorker", Assert.Single(knobItem.Fields, f => f.Label == "Excluded Program Prefixes").Value);
        Assert.Equal("svc_replication", Assert.Single(knobItem.Fields, f => f.Label == "Excluded Logins").Value);
        Assert.Contains($"{AlertContextBuilders.LongRunningQueryExcludedCountLabel}: 2", fired.DetailText, StringComparison.Ordinal);
        Assert.Contains($"{AlertContextBuilders.LongRunningQueryExcludedByProgramPrefixLabel}: 1", fired.DetailText, StringComparison.Ordinal);
        Assert.Contains($"{AlertContextBuilders.LongRunningQueryExcludedByLoginLabel}: 1", fired.DetailText, StringComparison.Ordinal);

        /* NOT a mute: the excluded sessions were never fingerprinted, so no incident exists for them to hold open. */
        Assert.NotNull(fired.Context.Incidents);
        Assert.Single(fired.Context.Incidents!);
    }

    [Fact]
    public async Task LongRunningQuery_ALoginIsExactAndAProgramIsAPrefix_NeverTheOtherWayRound()
    {
        /* The two arms have two rules and the card must not blur them: a login entry does not match a longer
           login (svc must not swallow svc_owner), and a program entry matches anything that starts with it.
           A "*" typed by an operator who expects the retired wildcard grammar is a literal character that
           matches nothing real — the entry is listed on the card so the misspelling is visible. */
        var h = new Harness();
        h.Settings.LongRunningQueryEnabled = true;
        h.Settings.LongRunningQueryExcludedProgramNamePrefixesList.Add("SQLAgent - TSQL JobStep*");   /* literal *, matches nothing below */
        h.Settings.LongRunningQueryExcludedLoginsList.Add("svc");

        h.Adapter.LongRunning.Add(PermanentSession(81, "SQLAgent - TSQL JobStep (Job 0x01 : Step 1)", "svc_owner", elapsedSeconds: 9_000));
        h.Adapter.LongRunning.Add(HumanSession());

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("2 queries, longest 150m", fired.CurrentValue);
        var knobItem = fired.Context!.Details[^1];
        Assert.Equal("0", Assert.Single(knobItem.Fields, f => f.Label == AlertContextBuilders.LongRunningQueryExcludedCountLabel).Value);
        Assert.Equal("SQLAgent - TSQL JobStep*", Assert.Single(knobItem.Fields, f => f.Label == "Excluded Program Prefixes").Value);
    }

    [Fact]
    public async Task LongRunningQuery_WhenEveryCandidateIsExcluded_NothingFires_AndAnOpenIncidentResolves()
    {
        /* The knob applied to a standing alert: the operator excludes the program that was paging them, the
           next evaluation sees no sessions, and the incident RESOLVES — an excluded session is not a silenced
           one, it is gone from the alert's world, and a resolve is the honest edge for that. */
        var h = new Harness();
        h.Settings.LongRunningQueryEnabled = true;
        h.Adapter.LongRunning.Add(PermanentSession(71, "QueueWorker", "app_user"));
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        h.Settings.LongRunningQueryExcludedProgramNamePrefixesList.Add("queue");
        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Long-Running Queries Cleared", Assert.Single(h.Resolutions).Title);
    }

    /// <summary>
    /// #13779: an open alert clears only once a later capture read the query's database, or with the reason when its last capture is 30 minutes
    /// old. One snapshot runs a minute, and each part of <paramref name="billing"/> and <paramref name="crm"/> is that database's result for so
    /// many minutes: L a long query, q quiet, x not read, d no longer listed, - no run at all. Each run ends 40 seconds after its capture.
    /// </summary>
    [Theory]
    [InlineData("L5 q15", "q20", 14, "No queries over threshold")]                       /* A run with no request stores no row, so the last capture is read for 10 minutes. */
    [InlineData("L5 x40", "q45", 34, "did not read Billing for 30 minutes")]
    [InlineData("L5 -40", "q5 -40", 34, "no fresh active query snapshots for 30 minutes")]
    [InlineData("L5 q1 -40", "q6 -40", 14, "No queries over threshold")]                  /* One run after the query's own is enough. */
    [InlineData("q1 -19 q1 -19 L1 -7 q1 -30", "q1 -19 q1 -19 q1 -7 q1 -30", 50, "No queries over threshold")] /* Few runs, uneven gaps. */
    [InlineData("L5 -15 q5", "q5 -15 q5", 20, "No queries over threshold")]
    [InlineData("L5 x20 q5", "q30", 25, "No queries over threshold")]
    [InlineData("L5 x15 L5", "q25", null, null)]                                         /* The query was still running. */
    [InlineData("L5 x40", "L15 q30", 34, "did not read Billing for 30 minutes")]          /* Crm was read and is quiet. */
    [InlineData("L5 x40", "L15 x30", 44, "did not read Billing, Crm for 30 minutes")]     /* One after the other. */
    [InlineData("L5 x15 q25", "L15 x30", 44, "did not read Crm for 30 minutes")]
    [InlineData("L5 x15 q25", "L15 x20 q10", 35, "No queries over threshold")]
    [InlineData("L5 x40", "q20 L20 q5", 40, "did not read Billing for 30 minutes")]       /* Crm kept the alert open past Billing's limit. */
    [InlineData("L5 x15 d5", "q25", 20, "No queries over threshold")]
    [InlineData("L5 x5 -35", "q10 -35", 34, "did not read Billing for 30 minutes")]
    public async Task LongRunningQuery_AnOpenAlert_ClearsOnlyOnAReadOfTheQuerysDatabase(string billing, string crm, int? clearsAt, string? text)
    {
        static string Minutes(string parts) => string.Concat(parts.Split(' ').Select(p =>
            new string(p[0], int.Parse(p[1..], System.Globalization.CultureInfo.InvariantCulture))));
        var results = new Dictionary<string, string>(StringComparer.Ordinal) { ["Billing"] = Minutes(billing), ["Crm"] = Minutes(crm) };

        const int server = 1;
        var h = new Harness();
        h.Settings.LongRunningQueryEnabled = true;
        /* Longer than any case here: a repeat that is due can clear the alert earlier. */
        h.Settings.CooldownMinutes = 120;
        var engine = h.Build();
        var reach = new PerformanceMonitor.Collectors.SnapshotPassReach();
        var start = h.Now;
        var runEnds = new List<DateTime>();
        var stored = new List<LongRunningQueryInfo>();
        int? cleared = null;
        for (var minute = 0; minute < results["Billing"].Length; minute++)
        {
            var run = start.AddMinutes(minute);
            h.Now = run.AddSeconds(45);
            if (results["Billing"][minute] != '-')
            {
                runEnds.Insert(0, run.AddSeconds(40));
                var rows = results.Where(r => r.Value[minute] == 'L').Select(r => new LongRunningQueryInfo
                {
                    SessionId = 71, DatabaseName = r.Key, QueryText = "EXEC dbo.usp_Calc", QueryHash = "0xAA", ElapsedSeconds = 3_600, NewestSampleUtc = run
                }).ToList();
                stored.AddRange(rows);
                reach.PassEnded(server, results.Where(r => r.Value[minute] != 'd').Select(r => r.Key).ToList(),
                    results.Where(r => r.Value[minute] is 'L' or 'q').Select(r => r.Key).ToList(), run, storedRows: rows.Count > 0);
            }

            /* As the adapters read: each database's known last capture while the newest capture is partial, else the newest capture with rows. */
            var known = reach.WhenNewestIsPartial(server)?.ByDatabase();
            var newest = stored.Count == 0 ? null : stored.Max(s => s.NewestSampleUtc);
            var last = stored.Where(s => known is null
                ? s.NewestSampleUtc == newest
                : known.TryGetValue(s.DatabaseName, out var capture) && capture == s.NewestSampleUtc).ToList();
            h.Adapter.LongRunning.Clear();
            h.Adapter.LongRunning.AddRange(last.Where(s => s.NewestSampleUtc >= h.Now.AddMinutes(-10)));
            h.Adapter.LongRunningLastCaptures = new LongRunningQueryLastCaptures(runEnds.ToList(), known is not null, last);

            var before = h.Adapter.LongRunningLastCaptureReads;
            await engine.EvaluateServerAsync(Harness.Snapshot());
            if (h.Resolutions.Count > 0)
            {
                cleared = minute;
                break;
            }

            /* The second read is for an open alert with no row. */
            Assert.Equal(before + (h.Adapter.LongRunning.Count == 0 && h.Deliverer.Outcomes.Count > 0 ? 1 : 0), h.Adapter.LongRunningLastCaptureReads);
        }

        Assert.Equal(clearsAt, cleared);
        if (text is not null)
        {
            var resolution = Assert.Single(h.Resolutions);
            Assert.Equal("Long-Running Queries Cleared", resolution.Title);
            Assert.Contains(text, resolution.Message, StringComparison.Ordinal);
            Assert.Equal(text != "No queries over threshold", resolution.NotRechecked);
        }

        /* Closed: a further empty read asks nothing and says nothing. */
        if (cleared is not null)
        {
            var reads = h.Adapter.LongRunningLastCaptureReads;
            await engine.EvaluateServerAsync(Harness.Snapshot());
            Assert.Equal(reads, h.Adapter.LongRunningLastCaptureReads);
            Assert.Single(h.Resolutions);
        }
    }

    /// <summary>#13779: the second read of an open alert fails. The alert stays open, the failure counts once, and the next check that reads clears it.</summary>
    [Fact]
    public async Task LongRunningQuery_AFailedReadOfTheLastCaptures_LeavesTheAlertOpen()
    {
        var counter = new AlertReadFailureCounter();
        var h = new Harness { ReadFailures = counter };
        h.Settings.LongRunningQueryEnabled = true;
        h.Adapter.LongRunning.Add(HumanSession());
        var engine = h.Build();
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        h.Adapter.LongRunning.Clear();
        h.Adapter.ThrowOnLongRunningLastCaptures = true;
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Empty(h.Resolutions);
        Assert.Equal(1, counter.ReadFor(Key).ServerReadFailures);

        h.Adapter.ThrowOnLongRunningLastCaptures = false;
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Resolutions);
        Assert.Equal(1, counter.ReadFor(Key).ServerReadFailures);
    }

    [Fact]
    public async Task LongRunningQuery_AnEmptyKnob_LeavesTheCardWithoutTheKnobItem()
    {
        /* An operator who cleared BOTH seeded lists has said "evaluate everything"; an "Excluded Count: 0" line
           on their every card would be a line about nothing, so the item exists only when the knob is set — the
           pre-#3653 card, byte for byte. (The engine does not re-seed an emptied list: present-and-empty is a
           decision, and the seeding is the hosts' job on an ABSENT key.) */
        var h = new Harness();
        h.Settings.LongRunningQueryEnabled = true;
        h.Adapter.LongRunning.Add(PermanentSession(71, "QueueWorker", "app_user"));

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.True(h.Adapter.LastLrqExclusions!.IsEmpty);
        Assert.DoesNotContain(fired.Context!.Details, d => d.Fields.Any(f => f.Label == AlertContextBuilders.LongRunningQueryExcludedCountLabel));
    }

    [Fact]
    public async Task LongRunningQuery_AKnobThatRemovedNothing_StillSaysSo()
    {
        /* A set knob that matched no session this evaluation reports 0 on every line — the receipt is the point,
           and "0" is a receipt too (it is also how an operator learns an entry is misspelled). */
        var h = new Harness();
        h.Settings.LongRunningQueryEnabled = true;
        h.Settings.LongRunningQueryExcludedProgramNamePrefixesList.Add("NotRunningToday");
        h.Adapter.LongRunning.Add(PermanentSession(71, "QueueWorker", "app_user"));

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes);
        var knobItem = fired.Context!.Details[^1];
        Assert.Equal("0 sessions over the threshold were excluded by the opt-out knob", knobItem.Heading);
        Assert.Equal("0", Assert.Single(knobItem.Fields, f => f.Label == AlertContextBuilders.LongRunningQueryExcludedCountLabel).Value);
        Assert.Equal("0", Assert.Single(knobItem.Fields, f => f.Label == AlertContextBuilders.LongRunningQueryExcludedByProgramPrefixLabel).Value);
        Assert.Equal("0", Assert.Single(knobItem.Fields, f => f.Label == AlertContextBuilders.LongRunningQueryExcludedByLoginLabel).Value);
        Assert.DoesNotContain(knobItem.Fields, f => f.Label == "Excluded Logins");
    }

    /* ---------------- long-running queries: excludedDatabases ahead of the cap (#3742) ---------------- */

    /// <summary>A session in the reporting database an operator has excluded — the ETL that always runs long.</summary>
    private static LongRunningQueryInfo ReportingEtlSession(int sessionId, long elapsedSeconds) => new()
    {
        SessionId = sessionId, DatabaseName = "ReportingDb", QueryText = "INSERT INTO dbo.FactSales SELECT …",
        ProgramName = ".Net SqlClient Data Provider", LoginName = "svc_etl",
        ElapsedSeconds = elapsedSeconds, QueryHash = "0x" + sessionId.ToString("X16")
    };

    [Fact]
    public async Task LongRunningQuery_ExcludedDatabasesAreRemovedAheadOfTheCap_AndTheCardSaysHowMany()
    {
        /* THE #3742 LIE, as the engine sees it: an operator excludes a reporting database because its ETL always
           runs long; on a server where that ETL holds the SIX longest sessions and the cap is five, the old
           post-read filter returned an EMPTY page — five excluded rows read, five dropped — and the alert was off
           for every other database without a word. With the list applied in the read, the human's query is on
           the page, the fire says "1 query", and the card's new item says six sessions were in excluded
           databases — so a short page is a page an operator can read. */
        var h = new Harness();
        h.Settings.LongRunningQueryEnabled = true;
        h.Settings.LongRunningQueryMaxResults = 5;
        h.Settings.ExcludedDatabasesList.Add("reportingdb");   /* the setting's spelling need not match the row's */

        for (var i = 0; i < 6; i++)
        {
            h.Adapter.LongRunning.Add(ReportingEtlSession(90 + i, elapsedSeconds: 100_000 - i));
        }
        h.Adapter.LongRunning.Add(HumanSession());

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Long-Running Query", fired.MetricName);
        Assert.Equal("1 query, longest 35m", fired.CurrentValue);
        Assert.StartsWith("Session #73 running 35m", fired.ShortMessage, StringComparison.Ordinal);
        /* None of the six ETL sessions is on the card as a session — not their text, not their ids. */
        Assert.DoesNotContain("FactSales", fired.DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain("Session #90", fired.DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain("Session #95", fired.DetailText, StringComparison.Ordinal);

        /* The list's receipt: its own item, appended last; the knob is empty here so there is no knob item to sit
           between the sessions and it. */
        var databaseItem = fired.Context!.Details[^1];
        Assert.Equal("6 sessions over the threshold were in excluded databases", databaseItem.Heading);
        Assert.Equal("6", Assert.Single(databaseItem.Fields, f => f.Label == AlertContextBuilders.LongRunningQueryExcludedByDatabaseLabel).Value);
        Assert.Equal("reportingdb", Assert.Single(databaseItem.Fields, f => f.Label == "Excluded Databases").Value);
        Assert.Contains($"{AlertContextBuilders.LongRunningQueryExcludedByDatabaseLabel}: 6", fired.DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain(fired.Context.Details, d => d.Fields.Any(f => f.Label == AlertContextBuilders.LongRunningQueryExcludedCountLabel));

        /* The list still travels to the read as the argument it always was — that is where it is applied now. */
        Assert.Equal(new[] { "reportingdb" }, h.Adapter.LastLrqArgs!.Value.Excluded);
        /* And the excluded sessions were never fingerprinted: one incident, the human's. */
        Assert.Single(fired.Context.Incidents!);
    }

    [Fact]
    public async Task LongRunningQuery_TheKnobAndTheDatabaseListCompose_ASessionBothRemoveCountsOnceUnderTheKnob()
    {
        /* The three arms are three predicates on one candidate set, and the counts must still sum to the sessions
           removed. The rule, pinned: a session the KNOB would have removed anyway is the knob's, whichever database
           it ran in — the database arm is LAST (taken AND NOT either knob arm), because the knob is the more specific
           instrument and lists its entries on the card, while the database list is the blunt shared one. So a job
           step running in the excluded reporting database is "Excluded By Program Prefix: 1", not a database
           exclusion; the two ETL sessions the knob does not name are the database list's. */
        var h = new Harness();
        h.Settings.LongRunningQueryEnabled = true;
        h.Settings.LongRunningQueryExcludedProgramNamePrefixesList.AddRange(LongRunningQueryExclusions.DefaultProgramNamePrefixes);
        h.Settings.LongRunningQueryExcludedLoginsList.AddRange(LongRunningQueryExclusions.DefaultLogins);
        h.Settings.ExcludedDatabasesList.Add("ReportingDb");

        /* A job step IN the excluded database — both the prefix arm and the database arm match. */
        h.Adapter.LongRunning.Add(new LongRunningQueryInfo
        {
            SessionId = 61, DatabaseName = "ReportingDb", QueryText = "EXEC dbo.NightlyRebuild",
            ProgramName = "SQLAgent - TSQL JobStep (Job 0x1D6B0D2E7FB2A24C9B4E9A5E0B53F5C1 : Step 3)", LoginName = "app_admin",
            ElapsedSeconds = 90_000, QueryHash = "0x6161616161616161"
        });
        /* The multi-day background under SYSTEM, in the excluded database too — login arm and database arm. */
        h.Adapter.LongRunning.Add(new LongRunningQueryInfo
        {
            SessionId = 62, DatabaseName = "reportingdb", QueryText = "sp_replcmds",
            ProgramName = ".Net SqlClient Data Provider", LoginName = @"NT AUTHORITY\SYSTEM",
            ElapsedSeconds = 80_000, QueryHash = "0x6262626262626262"
        });
        /* Two ETL sessions the knob does not name: the database list's alone. */
        h.Adapter.LongRunning.Add(ReportingEtlSession(63, elapsedSeconds: 70_000));
        h.Adapter.LongRunning.Add(ReportingEtlSession(64, elapsedSeconds: 60_000));
        /* A job step in a database the operator cares about: the knob's, and not the database list's. */
        h.Adapter.LongRunning.Add(PermanentSession(65, "SQLAgent - TSQL JobStep (Job 0x2A3B0D2E7FB2A24C9B4E9A5E0B53F5C1 : Step 1)", "app_admin", elapsedSeconds: 50_000));
        /* And the human, whose page this is. */
        h.Adapter.LongRunning.Add(HumanSession());

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("1 query, longest 35m", fired.CurrentValue);

        /* Knob item first (61 and 65 by prefix; 62 by login), database item last (63 and 64) — 2 + 1 + 2 = 5, the
           five sessions the page does not show, each counted exactly once. */
        var knobItem = fired.Context!.Details[^2];
        Assert.Equal("3 sessions over the threshold were excluded by the opt-out knob", knobItem.Heading);
        Assert.Equal("2", Assert.Single(knobItem.Fields, f => f.Label == AlertContextBuilders.LongRunningQueryExcludedByProgramPrefixLabel).Value);
        Assert.Equal("1", Assert.Single(knobItem.Fields, f => f.Label == AlertContextBuilders.LongRunningQueryExcludedByLoginLabel).Value);
        var databaseItem = fired.Context.Details[^1];
        Assert.Equal("2 sessions over the threshold were in excluded databases", databaseItem.Heading);
        Assert.Equal("2", Assert.Single(databaseItem.Fields, f => f.Label == AlertContextBuilders.LongRunningQueryExcludedByDatabaseLabel).Value);
        Assert.Equal("ReportingDb", Assert.Single(databaseItem.Fields, f => f.Label == "Excluded Databases").Value);
    }

    [Fact]
    public async Task LongRunningQuery_AnEmptyDatabaseList_LeavesTheCardWithoutTheDatabaseItem()
    {
        /* excludedDatabases is empty by default on both SKUs, so a fresh install's card must be byte-identical to
           the pre-#3742 card: no item, no "Excluded By Database: 0" line about a list nobody set. */
        var h = new Harness();
        h.Settings.LongRunningQueryEnabled = true;
        h.Adapter.LongRunning.Add(HumanSession());

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Empty(h.Adapter.LastLrqArgs!.Value.Excluded);
        Assert.DoesNotContain(fired.Context!.Details, d => d.Fields.Any(f => f.Label == AlertContextBuilders.LongRunningQueryExcludedByDatabaseLabel));
        Assert.DoesNotContain("Excluded By Database", fired.DetailText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task LongRunningQuery_ADatabaseListThatRemovedNothing_StillSaysSo()
    {
        /* A set list that matched no over-threshold session this evaluation reports 0 — the same rule as the knob's
           item: a setting whose only effect is an absence needs a line that says the absence was nothing, and "0" is
           also how an operator learns a database name is misspelled. */
        var h = new Harness();
        h.Settings.LongRunningQueryEnabled = true;
        h.Settings.ExcludedDatabasesList.Add("NotThisOne");
        h.Adapter.LongRunning.Add(HumanSession());

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes);
        var databaseItem = fired.Context!.Details[^1];
        Assert.Equal("0 sessions over the threshold were in excluded databases", databaseItem.Heading);
        Assert.Equal("0", Assert.Single(databaseItem.Fields, f => f.Label == AlertContextBuilders.LongRunningQueryExcludedByDatabaseLabel).Value);
        Assert.Equal("NotThisOne", Assert.Single(databaseItem.Fields, f => f.Label == "Excluded Databases").Value);
    }

    [Fact]
    public async Task Cpu_TheMaintenanceProbe_IgnoresTheLongRunningQueryOptOutKnob()
    {
        /* The knob is the LONG-RUNNING alert's: a backup run by an excluded service login is still the thing
           burning this server's CPU, so the High CPU card's maintenance probe reads with the knob OFF — the same
           reasoning that has it read with every noise filter off. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        h.Settings.LongRunningQueryExcludedProgramNamePrefixesList.Add("RdsAdminService");
        h.Adapter.LongRunning.Add(BackupSession());
        var engine = h.Build();

        await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 95, samples: AlertEngine.SqlCpuBreachSamples, from: Harness.SampleBase);

        Assert.Single(h.Deliverer.Outcomes);
        Assert.True(h.Adapter.LastLrqExclusions!.IsEmpty);
        Assert.Contains("BACKUP DATABASE", Assert.Single(h.Deliverer.Outcomes).DetailText, StringComparison.Ordinal);
    }

    /* ---------------- the sibling card annotations: #3495 (High CPU names active maintenance)
       and #3497 (Long-Running Query names the Agent job). One contract, spelled once: ANNOTATION,
       NEVER SUPPRESSION — the tiers stay, every card still fires, the annotation states what IS and
       never a verdict, and every degrade arm costs the annotation rather than the page. ---------------- */

    /// <summary>msdb job_id AB6D9F63-3B01-4E15-9F34-B0A0F0B355A2, step 3, in SQL Agent's own spelling
    /// (the byte-order pin lives in <see cref="AgentJobStepQueryTests"/>).</summary>
    private const string AgentProgramName = "SQLAgent - TSQL JobStep (Job 0x639F6DAB013B154E9F34B0A0F0B355A2 : Step 3)";
    private static readonly AgentJobStepKey AgentKey = new(Guid.Parse("AB6D9F63-3B01-4E15-9F34-B0A0F0B355A2"), 3);

    private static LongRunningQueryInfo BackupSession(int sessionId = 120, string db = "StackOverflow") => new()
    {
        SessionId = sessionId,
        DatabaseName = db,
        QueryText = "BACKUP DATABASE [StackOverflow] TO VIRTUAL_DEVICE = 'x' WITH COMPRESSION",
        ProgramName = "RdsAdminService",
        ElapsedSeconds = 1034, /* 17m 14s */
        WaitType = "ASYNC_IO_COMPLETION"
    };

    [Fact]
    public async Task Cpu_FiringDuringActiveMaintenance_NamesTheBackupOnTheCard()
    {
        /* #3495's acceptance shape, through the engine: a CPU page that fires while a backup session is
           active names it — program, elapsed, wait, straight off the session row — because everything on
           this line was knowable at fire time from the same active-session surface the operator read by
           hand. The LRQ ALERT stays disabled here on purpose: the annotation is the CPU card's own read,
           not a rider on the long-running-query check (whose excludeBackups opt-out exists precisely to
           keep this session OFF that alert). */
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        h.Settings.ExcludedDatabasesList.Add("StageDb");
        h.Adapter.LongRunning.Add(BackupSession());
        var engine = h.Build();

        await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 95, samples: AlertEngine.SqlCpuBreachSamples, from: Harness.SampleBase);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("High CPU", fired.MetricName);
        Assert.Equal(
            "  Total CPU: 95%\n  Threshold: 80%\n  Active maintenance: BACKUP DATABASE (RdsAdminService), 17m 14s elapsed, ASYNC_IO_COMPLETION",
            fired.DetailText);

        /* The probe reads the RAW snapshot: threshold 0 (every running session), the bounded row budget,
           all five noise opt-outs OFF (excludeBackups would remove exactly what this line names), and an
           EMPTY exclusion list even though the settings carry one — an excluded database's backup still
           burns this server's CPU. The LRQ check is disabled, so the recorded args are the probe's own. */
        var args = h.Adapter.LastLrqArgs!.Value;
        Assert.Equal(0, args.ThresholdMinutes);
        Assert.Equal(AlertEngine.ActiveMaintenanceProbeMaxRows, args.MaxResults);
        Assert.False(args.Diag || args.WaitFor || args.Backups || args.Misc || args.Cdc);
        Assert.Empty(args.Excluded);
    }

    [Fact]
    public async Task Cpu_NoMaintenanceSession_TheCardIsByteIdenticalToToday()
    {
        /* THE REGRESSION PIN: absent any maintenance shape, the annotation contributes zero bytes — the
           exact pre-#3495 detail text, not a blank line, not an empty marker. An ordinary busy session in
           the snapshot is not maintenance and must not be named as such. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        h.Adapter.LongRunning.Add(new LongRunningQueryInfo
        {
            SessionId = 71,
            DatabaseName = "StackOverflow",
            QueryText = "SELECT u.Reputation FROM dbo.Users AS u WHERE u.Id = 1",
            ProgramName = "HammerDB",
            ElapsedSeconds = 5400,
            WaitType = "CXPACKET"
        });
        var engine = h.Build();

        await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 95, samples: AlertEngine.SqlCpuBreachSamples, from: Harness.SampleBase);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("  Total CPU: 95%\n  Threshold: 80%", fired.DetailText);
    }

    [Fact]
    public async Task Cpu_MaintenanceProbeFailure_CostsTheAnnotation_NeverThePage()
    {
        /* The degrade arm: the probe sits INSIDE the fire branch, after the condition was decided, so a
           faulted read leaves a byte-identical pre-#3495 card and the page delivers. Counted on #3013's
           surface — it is a store read the alert pass swallowed — under its own read name, so an operator
           can tell an annotation gone blind from a condition gone blind. */
        var counter = new AlertReadFailureCounter(() => new DateTime(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc));
        var h = new Harness { ReadFailures = counter };
        h.Settings.CpuEnabled = true;
        h.Adapter.ThrowOnLongRunningRead = true;
        var engine = h.Build();

        await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 95, samples: AlertEngine.SqlCpuBreachSamples, from: Harness.SampleBase);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("High CPU", fired.MetricName);
        Assert.Equal("  Total CPU: 95%\n  Threshold: 80%", fired.DetailText);

        var reading = counter.ReadFor(Key);
        Assert.Equal(1, reading.ServerReadFailures);
        Assert.Equal("CPU maintenance annotation", reading.LastFailureRead);
    }

    [Fact]
    public async Task Cpu_ConcurrentMaintenanceSessions_OneLineEach_CappedWithAStatedOmission()
    {
        /* Multiple concurrent maintenance sessions get one line each in the read's own order (elapsed
           DESC — the longest-running, likeliest pin leads), bounded by the shared display budget with the
           omission STATED — the #3494 discipline, never a silent cut. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        for (int i = 0; i < 5; i++)
        {
            var s = BackupSession(sessionId: 120 + i, db: $"db{i}");
            s.ElapsedSeconds = 600 - (i * 60);
            h.Adapter.LongRunning.Add(s);
        }
        var engine = h.Build();

        await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 95, samples: AlertEngine.SqlCpuBreachSamples, from: Harness.SampleBase);

        var detail = Assert.Single(h.Deliverer.Outcomes).DetailText!;
        Assert.Equal(AlertContextBuilders.ActiveMaintenanceMaxLines,
            detail.Split('\n').Count(line => line.Contains("Active maintenance: BACKUP DATABASE", StringComparison.Ordinal)));
        Assert.EndsWith("Active maintenance: 2 more maintenance sessions not shown", detail, StringComparison.Ordinal);
        Assert.Contains("10m 0s elapsed", detail, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Lrq_AgentJobStepSession_NamesTheJobAndStepOnTheCard()
    {
        /* #3497's acceptance shape, through the engine: a card whose session is an Agent job step names
           the job and step, resolved through the host seam in one call carrying the parsed key. */
        var h = new Harness();
        h.Settings.LongRunningQueryEnabled = true;
        h.AgentJobNames = new Dictionary<AgentJobStepKey, AgentJobStepNames>
        {
            [AgentKey] = new("nightly index maintenance", "Reorganize fragmented indexes")
        };
        h.Adapter.LongRunning.Add(new LongRunningQueryInfo
        {
            SessionId = 71,
            DatabaseName = "StackOverflow",
            QueryText = "ALTER INDEX [IX_Users_Rep] ON [dbo].[Users] REORGANIZE",
            ProgramName = AgentProgramName,
            ElapsedSeconds = 2159,
            QueryHash = "0x9AAF0129E4E9AD07"
        });

        await h.Build(withAgentJobResolver: true).EvaluateServerAsync(Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Long-Running Query", fired.MetricName);
        Assert.Contains(
            "  Running under Agent job: nightly index maintenance, step 3 (Reorganize fragmented indexes)",
            fired.DetailText!, StringComparison.Ordinal);
        var asked = Assert.Single(h.AgentJobResolverCalls);
        Assert.Equal(AgentKey, Assert.Single(asked));
    }

    [Fact]
    public async Task Lrq_ResolverFailure_DegradesToTheUnresolvedForm_AndTheCardStillDelivers()
    {
        /* A resolver that THROWS (transport fault, host bug — the hosts' own permission arms degrade to
           an empty map before throwing can happen) still states the Agent-job fact the parse alone
           establishes, in the unresolved form carrying the raw job-id marker — the hex an operator can
           match against the Program field by eye. The card delivers either way. */
        var h = new Harness();
        h.Settings.LongRunningQueryEnabled = true;
        h.AgentJobResolverThrows = true;
        h.Adapter.LongRunning.Add(new LongRunningQueryInfo
        {
            SessionId = 71,
            DatabaseName = "StackOverflow",
            QueryText = "ALTER INDEX [IX_Users_Rep] ON [dbo].[Users] REORGANIZE",
            ProgramName = AgentProgramName,
            ElapsedSeconds = 2159,
            QueryHash = "0x9AAF0129E4E9AD07"
        });

        await h.Build(withAgentJobResolver: true).EvaluateServerAsync(Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Contains(
            "  Running under Agent job: (name unresolved) Job 0x639F6DAB013B154E9F34B0A0F0B355A2, step 3",
            fired.DetailText!, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Lrq_NoResolverWired_TheCardIsByteIdenticalToToday()
    {
        /* THE REGRESSION PIN for hosts (and tests) that wire no resolver: null means "no resolution was
           attempted", and an Agent session's card renders exactly the pre-#3497 shape — raw Program
           field, no annotation, no unresolved marker claiming a lookup that never ran. */
        var h = new Harness();
        h.Settings.LongRunningQueryEnabled = true;
        h.Adapter.LongRunning.Add(new LongRunningQueryInfo
        {
            SessionId = 71,
            DatabaseName = "StackOverflow",
            QueryText = "ALTER INDEX [IX_Users_Rep] ON [dbo].[Users] REORGANIZE",
            ProgramName = AgentProgramName,
            ElapsedSeconds = 2159,
            QueryHash = "0x9AAF0129E4E9AD07"
        });

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.DoesNotContain("Running under Agent job", fired.DetailText!, StringComparison.Ordinal);
        Assert.Contains($"  Program: {AgentProgramName}", fired.DetailText!, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Lrq_NonAgentSessions_NeverInvokeTheResolver_AndRenderByteIdentically()
    {
        /* The other half of the regression pin: with the resolver WIRED, an application connection's
           card is untouched and no msdb round trip happens at all — the annotation keys off the parse,
           and the parse refuses everything but the machine-emitted job-step form. */
        var h = new Harness();
        h.Settings.LongRunningQueryEnabled = true;
        h.Adapter.LongRunning.Add(new LongRunningQueryInfo
        {
            SessionId = 71,
            DatabaseName = "StackOverflow",
            QueryText = "SELECT COUNT_BIG(*) FROM dbo.Users AS u",
            ProgramName = "HammerDB",
            ElapsedSeconds = 2159,
            QueryHash = "0x9AAF0129E4E9AD07"
        });

        await h.Build(withAgentJobResolver: true).EvaluateServerAsync(Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.DoesNotContain("Running under Agent job", fired.DetailText!, StringComparison.Ordinal);
        Assert.Empty(h.AgentJobResolverCalls);
    }

    [Fact]
    public async Task Lrq_ResolverIsAskedOnlyForTheShownSessions_Deduped()
    {
        /* One msdb round trip per delivered card, scoped to what the card will SHOW: the display cap
           bounds the parse, and two sessions of the same (job, step) cost one key. The fourth session —
           past the cap — is never asked about, so a name is never fetched for a session nobody sees. */
        var h = new Harness();
        h.Settings.LongRunningQueryEnabled = true;
        var jobB = "SQLAgent - TSQL JobStep (Job 0x00112233445566778899AABBCCDDEEFF : Step 2)";
        var jobC = "SQLAgent - TSQL JobStep (Job 0xFFEEDDCCBBAA99887766554433221100 : Step 9)";
        LongRunningQueryInfo Row(int sessionId, long elapsed, string program) => new()
        {
            SessionId = sessionId,
            DatabaseName = "StackOverflow",
            QueryText = "ALTER INDEX [IX] ON [dbo].[Users] REORGANIZE",
            ProgramName = program,
            ElapsedSeconds = elapsed,
            QueryHash = "0x9AAF0129E4E9AD07"
        };
        h.Adapter.LongRunning.Add(Row(71, 4000, AgentProgramName));
        h.Adapter.LongRunning.Add(Row(72, 3900, AgentProgramName));
        h.Adapter.LongRunning.Add(Row(73, 3800, jobB));
        h.Adapter.LongRunning.Add(Row(74, 3700, jobC));

        await h.Build(withAgentJobResolver: true).EvaluateServerAsync(Harness.Snapshot());

        var asked = Assert.Single(h.AgentJobResolverCalls);
        Assert.Equal(2, asked.Count);
        Assert.Equal(AgentKey, asked[0]);
        Assert.True(AgentJobStepQuery.TryParseProgramName(jobB, out var jobBKey));
        Assert.Equal(jobBKey, asked[1]);
    }

    [Fact]
    public async Task Lrq_TheAnnotationIsFingerprintInert_ARefireFoldsIntoTheSameIncident()
    {
        /* The blast-radius verdict, pinned through the engine: the #1140 fingerprint hashes (server,
           type, query_hash) and the annotation is a rendered FIELD, so a card that re-fires with a
           different elapsed and a DIFFERENT annotation state (resolved, then unresolvable) carries the
           SAME DedupKey — dedup, per-fingerprint delivery cooldowns and PagerDuty correlation all key on
           it, and none of them may see a new incident because a job name resolved. */
        var h = new Harness();
        h.Settings.LongRunningQueryEnabled = true;
        h.AgentJobNames = new Dictionary<AgentJobStepKey, AgentJobStepNames>
        {
            [AgentKey] = new("nightly index maintenance", "Reorganize fragmented indexes")
        };
        h.Adapter.LongRunning.Add(new LongRunningQueryInfo
        {
            SessionId = 71,
            DatabaseName = "StackOverflow",
            QueryText = "ALTER INDEX [IX_Users_Rep] ON [dbo].[Users] REORGANIZE",
            ProgramName = AgentProgramName,
            ElapsedSeconds = 2159,
            QueryHash = "0x9AAF0129E4E9AD07"
        });
        var engine = h.Build(withAgentJobResolver: true);

        await engine.EvaluateServerAsync(Harness.Snapshot());

        /* Past the cooldown, longer elapsed, and the resolver now answers nothing — msdb rights revoked
           between fires, say. Same statement, same hash, same incident. */
        h.Now = h.Now.AddMinutes(6);
        h.AgentJobNames = new Dictionary<AgentJobStepKey, AgentJobStepNames>();
        h.Adapter.LongRunning[0].ElapsedSeconds = 5400;
        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        var first = Assert.Single(h.Deliverer.Outcomes[0].Context!.Incidents!);
        var second = Assert.Single(h.Deliverer.Outcomes[1].Context!.Incidents!);
        Assert.Equal(first.DedupKey, second.DedupKey);
        Assert.Contains("(name unresolved)", h.Deliverer.Outcomes[1].DetailText!, StringComparison.Ordinal);
    }

    /* ---------------- tempdb: the #3653 (A5) persistence gate ---------------- */

    /// <summary>
    /// Drives <paramref name="samples"/> consecutive sweeps, each handing the engine a tempdb row with the
    /// given shape and a DISTINCT, increasing <c>collection_time</c> — one gate observation per call, which
    /// is what the gate counts. Returns the instant of the last row so a caller can keep the sequence going;
    /// the CPU twin is <see cref="DriveCpuAsync"/>. <paramref name="maxSizeMb"/> defaults to 0, the
    /// "ceiling never measured" spelling every pre-#2515 fixture relies on.
    /// </summary>
    private static async Task<DateTime> DriveTempDbAsync(
        AlertEngine engine, Harness h, double reservedMb, double unallocatedMb, int samples,
        DateTime from, double maxSizeMb = 0, bool suppressed = false)
    {
        var at = from;
        for (var i = 0; i < samples; i++)
        {
            at = at.AddMinutes(1);
            h.Adapter.TempDb = new TempDbSpaceInfo
            {
                TotalReservedMb = reservedMb, UnallocatedMb = unallocatedMb, MaxSizeMb = maxSizeMb, CollectionTimeUtc = at
            };
            await engine.EvaluateServerAsync(Harness.Snapshot(suppressed: suppressed));
        }

        return at;
    }

    [Fact]
    public async Task TempDb_FiresAtThreshold_AndResolutionCarriesTheCurrentPercent()
    {
        /* Lite AlertEngine.cs:420-465, now behind the gate (#3653 A5): the threshold compare, the delivered
           shape and the resolve strings are UNCHANGED — only the number of collected samples it takes to get
           to the fire. */
        var h = new Harness();
        h.Settings.TempDbSpaceEnabled = true;
        var engine = h.Build();

        /* #2515: 1000 MB total and NO MaxSizeMb, which is deliberate and stays that way. The fixture predates
           the ceiling, so it describes a tempdb whose cap was never measured — and that is exactly the case
           where the denominator remains the allocation. It does NOT imply a 1000 MB cap; if it did, this pin
           would have to move, and the fact that it does not is the guarantee that no existing on-prem or RDS
           target with an unlimited (or uncollected) tempdb sees its number change. The capped case gets its
           own test below rather than being folded in here. */
        var at = await DriveTempDbAsync(engine, h, reservedMb: 800, unallocatedMb: 200, samples: AlertEngine.TempDbSpaceBreachSamples, from: Harness.SampleBase); /* 80% reserved */
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("tempdb Space", fired.MetricName);
        Assert.Equal("80% reserved (800 MB)", fired.CurrentValue);                /* :446 */
        Assert.Equal(80d, fired.NumericCurrentValue!.Value, precision: 3);    /* :450 */

        await DriveTempDbAsync(engine, h, reservedMb: 200, unallocatedMb: 800, samples: AlertEngine.TempDbSpaceClearSamples, from: at); /* 20% reserved */
        var resolution = Assert.Single(h.Resolutions);
        Assert.Equal("tempdb Space Resolved", resolution.Title);              /* :463 */
        Assert.Equal("SRV-A: tempdb reserved space back to 20%", resolution.Message);  /* :461,:464 */
        Assert.Equal("tempdb Space", resolution.MetricName);
    }

    [Fact]
    public async Task TempDb_OneOrTwoBreachingSamples_DoNotFire_TheThirdFiresExactlyOnce()
    {
        /* THE #3653 (A5) defect, stated as a pin: a single collected sample over the bar used to be an incident,
           and on the measured store class that was 22 pages in 14 days about runs of 1-4 samples. This is the
           assertion that reddens if TempDbSpaceBreachSamples goes back to 1 — and the K-1 arm is what catches
           a K that quietly became 2. */
        var h = new Harness();
        h.Settings.TempDbSpaceEnabled = true;
        var engine = h.Build();

        var at = await DriveTempDbAsync(engine, h, reservedMb: 900, unallocatedMb: 100, samples: AlertEngine.TempDbSpaceBreachSamples - 1, from: Harness.SampleBase);
        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.Resolutions);

        at = await DriveTempDbAsync(engine, h, reservedMb: 900, unallocatedMb: 100, samples: 1, from: at);
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("tempdb Space", fired.MetricName);
        Assert.Equal("90% reserved (900 MB)", fired.CurrentValue);
        Assert.False(fired.Muted);

        /* Same standing breach one minute later: inside the 5-minute cooldown — no repeat (:423). */
        h.Now = h.Now.AddMinutes(1);
        at = await DriveTempDbAsync(engine, h, reservedMb: 900, unallocatedMb: 100, samples: 1, from: at);
        Assert.Single(h.Deliverer.Outcomes);

        /* After the cooldown elapses the STANDING breach re-fires as the reminder it always was. The gate
           changed what counts as an incident, deliberately not how often a standing one repeats — the same
           line the CPU gate drew. */
        h.Now = h.Now.AddMinutes(5);
        await DriveTempDbAsync(engine, h, reservedMb: 900, unallocatedMb: 100, samples: 1, from: at);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task TempDb_AStreakBrokenByOneClearSample_NeverFires_UntilThreeRunConsecutively()
    {
        /* Breach, clear, breach, breach: three breaching samples in all and never three in a ROW, so nothing
           fires — the reset is what makes "sustained" mean sustained rather than "often", and it is the shape
           the measured 1-4 sample flaps take when two of them land close together. */
        var h = new Harness();
        h.Settings.TempDbSpaceEnabled = true;
        var engine = h.Build();

        var at = await DriveTempDbAsync(engine, h, reservedMb: 900, unallocatedMb: 100, samples: 1, from: Harness.SampleBase);
        at = await DriveTempDbAsync(engine, h, reservedMb: 100, unallocatedMb: 900, samples: 1, from: at);
        at = await DriveTempDbAsync(engine, h, reservedMb: 900, unallocatedMb: 100, samples: 2, from: at);
        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.Resolutions);

        /* And the counter was RESET by the clear, not merely left one short: the third consecutive breach
           after it — the fourth breaching sample overall — is the one that fires. */
        await DriveTempDbAsync(engine, h, reservedMb: 900, unallocatedMb: 100, samples: 1, from: at);
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task TempDb_RepeatedCollectionTime_DoesNotAdvanceTheStreak()
    {
        /* The reason the gate counts COLLECTIONS and not sweeps, and the pin that matters most on this arm:
           the sweep is 30 s and tempdb_stats lands a row about once a minute, so the sweep re-reads the same
           row roughly every other pass. Here the SAME collection_time is offered TempDbSpaceBreachSamples x 3
           times: one observation, no fire. Without the freshness check this test fires — and the measured
           1-4 sample flaps come straight back, one row re-counted three times inside 90 seconds. */
        var h = new Harness();
        h.Settings.TempDbSpaceEnabled = true;
        var engine = h.Build();

        var stuck = Harness.SampleBase.AddMinutes(1);
        for (var i = 0; i < AlertEngine.TempDbSpaceBreachSamples * 3; i++)
        {
            h.Adapter.TempDb = new TempDbSpaceInfo { TotalReservedMb = 950, UnallocatedMb = 50, CollectionTimeUtc = stuck };
            await engine.EvaluateServerAsync(Harness.Snapshot());
        }

        Assert.Empty(h.Deliverer.Outcomes);

        /* Two genuinely new collections on top of that one observation reach the bar. */
        await DriveTempDbAsync(engine, h, reservedMb: 950, unallocatedMb: 50, samples: AlertEngine.TempDbSpaceBreachSamples - 1, from: stuck);
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task TempDb_NoCollectionTime_CountsEverySweep()
    {
        /* The documented DEGRADATION for a producer that supplies no collection instant (see
           TempDbSpaceInfo.CollectionTimeUtc): persistence is then per-sweep rather than per-collection —
           weaker, but the alert still fires, because silence is the one failure a monitoring product cannot
           tell apart from health. Pinned so the fallback is a decision rather than an accident, and because
           it is the path every pre-#3653 fixture in this file and in Lite.Tests rides. */
        var h = new Harness();
        h.Settings.TempDbSpaceEnabled = true;
        var engine = h.Build();

        h.Adapter.TempDb = new TempDbSpaceInfo { TotalReservedMb = 950, UnallocatedMb = 50 };
        for (var i = 0; i < AlertEngine.TempDbSpaceBreachSamples - 1; i++)
        {
            await engine.EvaluateServerAsync(Harness.Snapshot());
        }

        Assert.Empty(h.Deliverer.Outcomes);

        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task TempDb_AMissingRowFreezesTheGate_AndNeverAnnouncesARecovery()
    {
        /* A tempdb_stats row that stops arriving is not a recovery. The pre-gate arm fell through to its
           resolve branch on a null read and sent "tempdb reserved space back to N/A" — a recovery message
           about a measurement nobody took. The streak is frozen instead, in both directions: the open
           incident is neither resolved nor re-announced, and the row that eventually arrives continues
           where the last real one left off. */
        var h = new Harness();
        h.Settings.TempDbSpaceEnabled = true;
        var engine = h.Build();

        var at = await DriveTempDbAsync(engine, h, reservedMb: 900, unallocatedMb: 100, samples: AlertEngine.TempDbSpaceBreachSamples, from: Harness.SampleBase);
        Assert.Single(h.Deliverer.Outcomes);

        h.Adapter.TempDb = null;
        for (var i = 0; i < 5; i++)
        {
            await engine.EvaluateServerAsync(Harness.Snapshot());
        }

        Assert.Empty(h.Resolutions);
        Assert.Single(h.Deliverer.Outcomes);

        /* The frozen state is the OPEN incident: one real clear row resolves it, with the measured number. */
        await DriveTempDbAsync(engine, h, reservedMb: 100, unallocatedMb: 900, samples: AlertEngine.TempDbSpaceClearSamples, from: at);
        Assert.Equal("SRV-A: tempdb reserved space back to 10%", Assert.Single(h.Resolutions).Message);
    }

    [Fact]
    public async Task TempDb_PersistsTheStreakUnderItsOwnMetric_AndResumesAcrossARestart()
    {
        /* The persisted record lives under the tempdb metric name in the SAME (server, metric) table the CPU
           gate uses — which is why no migration rung was needed — and a partly-built streak survives a
           restart, so a real event that spans a service restart is not delayed by K samples. */
        var h = new Harness();
        h.Settings.TempDbSpaceEnabled = true;

        var at = await DriveTempDbAsync(h.Build(), h, reservedMb: 900, unallocatedMb: 100, samples: AlertEngine.TempDbSpaceBreachSamples - 1, from: Harness.SampleBase);
        Assert.Empty(h.Deliverer.Outcomes);

        var persisted = Assert.Single(h.StateStore.Persistence);
        Assert.Equal(Key, persisted.Key.Key);
        Assert.Equal(AlertEngine.TempDbSpacePersistenceMetric, persisted.Key.Metric);
        Assert.Equal(AlertEngine.TempDbSpaceBreachSamples - 1, persisted.Value.State.ConsecutiveBreaches);
        Assert.False(persisted.Value.State.Firing);
        Assert.Equal(at, persisted.Value.LastObservedSampleUtc);

        /* A brand-new engine over the same state store IS the restart; the very next collection completes
           the streak. */
        await DriveTempDbAsync(h.Build(), h, reservedMb: 900, unallocatedMb: 100, samples: 1, from: at);
        Assert.Single(h.Deliverer.Outcomes);
        Assert.True(Assert.Single(h.StateStore.Persistence).Value.State.Firing);
    }

    [Fact]
    public async Task TempDb_ARestartDoesNotReAnnounceAnAlreadyOpenIncident()
    {
        /* The reason the in-memory _activeTempDbSpaceAlert flag had to go: it forgot the open incident on
           every restart, so the first post-restart sweep over a standing 90% tempdb delivered the same page
           again. The persisted Firing bit tells the restarted engine the incident is open, and the seed stamps
           the cooldown clock so the standing-condition reminder waits its full cooldown rather than firing
           on the first sweep — the same two-part guard the CPU gate's seed carries, for the same reason. */
        var h = new Harness();
        h.Settings.TempDbSpaceEnabled = true;

        var at = await DriveTempDbAsync(h.Build(), h, reservedMb: 900, unallocatedMb: 100, samples: AlertEngine.TempDbSpaceBreachSamples, from: Harness.SampleBase);
        Assert.Single(h.Deliverer.Outcomes);
        Assert.True(Assert.Single(h.StateStore.Persistence).Value.State.Firing);

        var restarted = h.Build();
        at = await DriveTempDbAsync(restarted, h, reservedMb: 900, unallocatedMb: 100, samples: 1, from: at);
        Assert.Single(h.Deliverer.Outcomes);

        /* The stamped clock is a COOLDOWN, not a silence: once it elapses the reminder is delivered as usual. */
        h.Now = h.Now.AddMinutes(6);
        at = await DriveTempDbAsync(restarted, h, reservedMb: 900, unallocatedMb: 100, samples: 1, from: at);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);

        /* And it resolves normally rather than being orphaned. */
        await DriveTempDbAsync(restarted, h, reservedMb: 100, unallocatedMb: 900, samples: AlertEngine.TempDbSpaceClearSamples, from: at);
        Assert.Single(h.Resolutions);
        Assert.False(Assert.Single(h.StateStore.Persistence).Value.State.Firing);
    }

    [Fact]
    public async Task TempDb_TheGateAdvancesUnderSuppression_SoOneUnsuppressedSampleDelivers()
    {
        /* Suppression is evaluate-but-don't-deliver, and that holds for the GATE and not just the send: a
           suppressed streak counts, so un-acknowledging a server reports the condition it is actually in
           rather than starting a fresh K-sample wait. The CPU twin states why this pin lives here rather
           than in Lite.Tests. */
        var h = new Harness();
        h.Settings.TempDbSpaceEnabled = true;
        var engine = h.Build();

        var at = await DriveTempDbAsync(engine, h, reservedMb: 900, unallocatedMb: 100, samples: AlertEngine.TempDbSpaceBreachSamples, from: Harness.SampleBase, suppressed: true);
        Assert.Empty(h.Deliverer.Outcomes);

        await DriveTempDbAsync(engine, h, reservedMb: 900, unallocatedMb: 100, samples: 1, from: at);
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task TempDb_APersistenceSaveFailure_StillFires_AndIsNotCountedAsASwallowedRead()
    {
        /* The CPU pin's two claims, held on the second arm through the ONE shared save path: the gate decides
           from its in-memory record, so a store that cannot be written costs the streak across a restart
           and never an alert; and the failure is a WRITE, not on #3013's read counter. */
        var counter = new AlertReadFailureCounter(() => new DateTime(2026, 9, 5, 8, 0, 0, DateTimeKind.Utc));
        var store = new ThrowingPersistenceSaveStore();
        var h = new Harness { ReadFailures = counter };
        h.Settings.TempDbSpaceEnabled = true;

        var engine = new AlertEngine(
            h.Settings, h.Adapter, store, h.Deliverer, _ => false,
            resolutionCallback: (r, _) => { h.Resolutions.Add(r); return Task.CompletedTask; },
            utcNow: () => h.Now, readFailures: counter);

        var at = await DriveTempDbAsync(engine, h, reservedMb: 900, unallocatedMb: 100, samples: AlertEngine.TempDbSpaceBreachSamples, from: Harness.SampleBase);

        Assert.True(store.SaveAttempts > 0, "the engine must have tried to persist, or this pin proves nothing");
        Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(0, counter.ReadFor(Key).ServerReadFailures);
        Assert.Equal(0, counter.ReadFor(Key).InstanceReadFailures);

        await DriveTempDbAsync(engine, h, reservedMb: 100, unallocatedMb: 900, samples: AlertEngine.TempDbSpaceClearSamples, from: at);
        Assert.Single(h.Resolutions);
    }

    [Fact]
    public void TempDbGateDefaults_AreDerivedFromTheMeasuredFlap()
    {
        /* The numbers are a real decision, so they are pinned rather than left to drift silently. Three
           breaching COLLECTIONS: measured on one production store class (43 servers, 14 days), one server
           fired 22 times and every run was 1-4 samples over at most 206 s; K = 3 keeps 2 of 22. ONE clear:
           the pre-gate resolve behaviour, kept because the measurement covered breach runs and said nothing
           about mid-incident dips — the CPU gate's 2 rests on a dip it measured, and this arm has no such
           measurement to cite. */
        Assert.Equal(3, AlertEngine.TempDbSpaceBreachSamples);
        Assert.Equal(1, AlertEngine.TempDbSpaceClearSamples);
        Assert.True(AlertEngine.TempDbSpaceClearSamples < AlertEngine.TempDbSpaceBreachSamples);

        /* The persisted subject is the metric an operator already knows — the mute context's, the history
           row's and the resolve's spelling — not a second spelling of it. */
        Assert.Equal("tempdb Space", AlertEngine.TempDbSpacePersistenceMetric);
        Assert.NotEqual(AlertEngine.CpuPersistenceMetric, AlertEngine.TempDbSpacePersistenceMetric);
    }

    /// <summary>
    /// #2515, through the ENGINE rather than the arithmetic: the Azure shape from the issue must not fire, and
    /// the same allocation without a ceiling must. Same 59.75 MB of reserved tempdb in both, same 80% default —
    /// the only difference is whether the collector could see how far the files are allowed to grow.
    ///
    /// <para>This is the assertion the whole change exists for. <see cref="TempDbCeilingStoreTests"/> proves
    /// the arithmetic and the store round-trip; this proves the alert engine's decision follows it, which is
    /// what actually pages someone.</para>
    /// </summary>
    [Fact]
    public async Task TempDb_TheAzureCeiling_SuppressesTheAlert_ThatTheAllocationWouldFire()
    {
        var h = new Harness();
        h.Settings.TempDbSpaceEnabled = true;
        Assert.Equal(80, h.Settings.TempDbSpaceThresholdPercent);
        var engine = h.Build();

        /* GP_S_Gen5_2 with one ~57 MB #temp table: 62.44 MB allocated, 65,536 MB of headroom behind it. Held
           for a full gate's worth of collections (#3653 A5), so the silence below is the ceiling's and not the
           persistence gate's. The collection instant threads FORWARD into the second arm because both share
           one engine and one record: a re-used instant is a sample the gate has already counted. */
        var at = await DriveTempDbAsync(engine, h, reservedMb: 59.75, unallocatedMb: 2.69, samples: AlertEngine.TempDbSpaceBreachSamples, from: Harness.SampleBase, maxSizeMb: 65_536);
        Assert.Empty(h.Deliverer.Outcomes);

        /* The identical snapshot with the ceiling unmeasured is the pre-#2515 reading, and it pages. */
        await DriveTempDbAsync(engine, h, reservedMb: 59.75, unallocatedMb: 2.69, samples: AlertEngine.TempDbSpaceBreachSamples, from: at);
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("tempdb Space", fired.MetricName);
        Assert.Equal("96% reserved (60 MB)", fired.CurrentValue);
    }

    /// <summary>
    /// #3653 (A8e): the fire carries an EXPLICIT Warning tier — on the context the row persists and on the
    /// outcome — and never Critical, at 80% or at 100% of the ceiling. The product has no measured "tempdb
    /// nearly full" bar to cite (the fire site lists the candidates it declined), so the only honest grade is
    /// the one the operator configured; what changes is that the row now SAYS Warning instead of leaving
    /// the by-name map to imply it.
    /// </summary>
    [Theory]
    [InlineData(800d, 200d, -1d)]      /* 80%, unlimited files */
    [InlineData(1000d, 0d, -1d)]       /* 100%, unlimited files */
    [InlineData(1000d, 0d, 1000d)]     /* 100% of a measured ceiling */
    public async Task TempDb_FiresAnExplicitWarning_AndNeverGradesCritical(double reservedMb, double unallocatedMb, double maxSizeMb)
    {
        var h = new Harness();
        h.Settings.TempDbSpaceEnabled = true;
        var engine = h.Build();

        /* Driven through the #3653 (A5) gate: the grade is a property of the fire, and the fire takes
           TempDbSpaceBreachSamples collections to earn. */
        await DriveTempDbAsync(engine, h, reservedMb, unallocatedMb, samples: AlertEngine.TempDbSpaceBreachSamples, from: Harness.SampleBase, maxSizeMb: maxSizeMb);
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("tempdb Space", fired.MetricName);
        Assert.Equal(AlertSeverityLevel.Warning, fired.Severity);
        Assert.NotNull(fired.Context);
        Assert.Equal(AlertSeverityLevel.Warning, fired.Context!.SeverityOverride);
        /* The card is the same card: the grade did not displace the detail item the builder renders. */
        Assert.StartsWith("tempdb: ", Assert.Single(fired.Context.Details).Heading, StringComparison.Ordinal);
    }

    /* ---------------- low disk ---------------- */

    [Fact]
    public async Task LowDisk_GradesCriticallyLowBreaches_AndAStandingBreachDoesNotRefire()
    {
        /* Lite AlertEngine.cs:487-536 — #1136 severity grading + the #754 worsening gate. */
        var h = new Harness();
        h.Settings.LowDiskEnabled = true;
        var engine = h.Build();

        /* 8% free / 8 GB on a 100 GB volume: breached (<10%) but NOT critically low
           (> 3% and > 2 GB) → no severity override. */
        h.Adapter.Volumes.Add(new VolumeFreeSpaceInfo { MountPoint = "D:\\", TotalMb = 102400, FreeMb = 8192 });
        await engine.EvaluateServerAsync(Harness.Snapshot());
        var warning = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Volume Free Space", warning.MetricName);
        Assert.Null(warning.Severity);
        Assert.Equal("10% / 5 GB", warning.ThresholdValue);                   /* :529 FormatLowDiskThreshold */

        /* The SAME standing level does not re-fire after the cooldown (#754 gate, :495-497). */
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        /* Worsening to critically low (1% ≈ 1 GB free) re-fires, graded CRITICAL (:519-522). */
        h.Adapter.Volumes[0].FreeMb = 1024;
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Equal(AlertSeverityLevel.Critical, h.Deliverer.Outcomes[1].Severity);
        Assert.Equal(AlertSeverityLevel.Critical, h.Deliverer.Outcomes[1].Context!.SeverityOverride);

        /* Recovery clears the worsening watermark and announces (:538-548)... */
        h.Adapter.Volumes.Clear();
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal("Volume Free Space Resolved", Assert.Single(h.Resolutions).Title);

        /* ...so a fresh breach at the ORIGINAL level alerts again (fresh = always notifies). */
        h.Adapter.Volumes.Add(new VolumeFreeSpaceInfo { MountPoint = "D:\\", TotalMb = 102400, FreeMb = 8192 });
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(3, h.Deliverer.Outcomes.Count);
    }

    /* ---------------- database file growth (#2349; #3539 A8c: the rise is MB per HOUR) ---------------- */

    internal static DatabaseFileGrowthInfo GrowingFile(double growthMb, double windowMinutes) => new()
    {
        DatabaseName = "tempdb", FileName = "tempdev", PhysicalName = @"D:\data\tempdev.mdf", FileTypeDesc = "ROWS",
        TotalSizeMb = 90_000, GrowthMb = growthMb, GrowthWindowMinutes = windowMinutes,
        VolumeMountPoint = @"D:\", VolumeTotalMb = 4_000_000, VolumeFreeMb = 3_000_000,
    };

    /// <summary>
    /// Through the ENGINE: the same growth rate pages on a five-minute lookback and on a one-day lookback, and
    /// the threshold line on what fired names the rate, the window it was averaged over, and the megabytes
    /// that rate amounts to inside the window — in the unit phrase both Settings windows use. The lookback the
    /// engine hands the read is the configured one, so the store read and the bar cannot disagree about the
    /// window.
    /// </summary>
    [Theory]
    [InlineData(5, 853.34, "rise ≥ 10240 MB/hr averaged over 5 min (≥ 853 MB in the window) or file ≥ 60% of volume")]
    [InlineData(1440, 245_760, "rise ≥ 10240 MB/hr averaged over 1440 min (≥ 245760 MB in the window) or file ≥ 60% of volume")]
    public async Task FileGrowth_TheRiseIsPerHour_SoTheSameRatePagesOnAnyLookback_AndTheThresholdSaysSo(
        int lookbackMinutes, double growthMb, string expectedThreshold)
    {
        var h = new Harness();
        h.Settings.FileGrowthEnabled = true;
        h.Settings.FileGrowthLookbackMinutes = lookbackMinutes;
        Assert.Equal(10_240, h.Settings.FileGrowthRiseMb);
        var engine = h.Build();

        h.Adapter.Files.Add(GrowingFile(growthMb, lookbackMinutes));
        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Equal(lookbackMinutes, h.Adapter.FileGrowthLookbackAsked);
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Database File Growth", fired.MetricName);
        Assert.Equal(expectedThreshold, fired.ThresholdValue);
        Assert.Contains(AlertContextBuilders.FileGrowthRiseUnit, fired.ThresholdValue, StringComparison.Ordinal);
    }

    /// <summary>#13788: hourly sizes on a five-minute lookback are held to an hour's bar, and the threshold line names that hour.</summary>
    [Fact]
    public async Task FileGrowth_SizesFurtherApartThanTheLookback_TheThresholdNamesTheMeasuredTimesBar()
    {
        var h = new Harness();
        h.Settings.FileGrowthEnabled = true;
        h.Settings.FileGrowthLookbackMinutes = 5;
        h.Adapter.Files.Add(GrowingFile(20_480, windowMinutes: 60));
        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Contains("60 min", fired.ThresholdValue, StringComparison.Ordinal);
        Assert.Contains("10240 MB in", fired.ThresholdValue, StringComparison.Ordinal);
    }

    /// <summary>#13788: when the sizes of the file's database stop coming, the one resolution names that database and the minutes
    /// without a size. When the database is still read, the file recovered or is gone and the resolution says neither.</summary>
    [Theory]
    [InlineData(null, true)]
    [InlineData("Sales", true)]
    [InlineData("tempdb", false)]
    public async Task FileGrowth_TheResolution_SaysWhenTheFileCouldNotBeReChecked(string? databaseStillRead, bool unread)
    {
        var h = new Harness();
        h.Settings.FileGrowthEnabled = true;
        h.Adapter.Files.Add(GrowingFile(20_480, windowMinutes: 60));
        var engine = h.Build();
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        h.Adapter.Files.Clear();
        if (databaseStillRead is not null)
        {
            var other = GrowingFile(0, windowMinutes: 60);
            other.DatabaseName = databaseStillRead;
            other.FileName = "other_file";
            h.Adapter.Files.Add(other);
        }

        for (var pass = 0; pass < 2; pass++)
        {
            h.Now = h.Now.AddMinutes(6);
            await engine.EvaluateServerAsync(Harness.Snapshot());
        }

        var resolution = Assert.Single(h.Resolutions);
        Assert.Equal("Database File Growth Resolved", resolution.Title);
        Assert.Equal(unread, resolution.Message.Contains("tempdb", StringComparison.Ordinal));
        Assert.Equal(unread, resolution.Message.Contains("90 minutes", StringComparison.Ordinal));
    }

    /// <summary>An Azure SQL Database file has no volume: the fired headline says so, instead of a made-up
    /// "0% of" an empty mount point.</summary>
    [Fact]
    public async Task FileGrowth_AFileWithAnUnknownVolume_FiresWithoutAMadeUpPercentOfNothing()
    {
        var h = new Harness();
        h.Settings.FileGrowthEnabled = true;
        var engine = h.Build();
        var f = GrowingFile(20_480, 60);
        f.VolumeMountPoint = null;
        f.VolumeTotalMb = null;
        f.VolumeFreeMb = null;
        h.Adapter.Files.Add(f);
        await engine.EvaluateServerAsync(Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Contains("volume unknown", fired.ShortMessage, StringComparison.Ordinal);
        Assert.DoesNotContain("0% of", fired.ShortMessage, StringComparison.Ordinal);
        Assert.DoesNotContain("of )", fired.ShortMessage, StringComparison.Ordinal);
    }

    /// <summary>
    /// The other half of the same property: a rate a tenth under the bar is silent on both lookbacks — including
    /// the day-long one, where the per-window reading paged on 12 GB in a day because 12,288 is more than 10,240.
    /// </summary>
    [Theory]
    [InlineData(5, 768)]
    [InlineData(1440, 12_288)]
    public async Task FileGrowth_ARateUnderTheBar_IsSilentOnAnyLookback(int lookbackMinutes, double growthMb)
    {
        var h = new Harness();
        h.Settings.FileGrowthEnabled = true;
        h.Settings.FileGrowthLookbackMinutes = lookbackMinutes;
        var engine = h.Build();

        h.Adapter.Files.Add(GrowingFile(growthMb, lookbackMinutes));
        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Empty(h.Deliverer.Outcomes);
    }

    /* ---------------- #3636: the rise arm fires once per hourly observation, not once per cooldown ---------------- */

    /// <summary>Two consecutive hourly collections of <c>database_size_stats</c>, so the pins below replay the
    /// shape the issue describes rather than an invented one: a rise observed at the top of the hour, twelve
    /// five-minute cooldowns of re-reads against the same two rows, the next collection an hour later.</summary>
    internal static readonly DateTime HourlyCollection0 = new(2026, 9, 18, 6, 0, 0, DateTimeKind.Utc);
    internal static readonly DateTime HourlyCollection1 = HourlyCollection0.AddHours(1);

    /// <summary>A rise-only file (2% of a 4 TB volume — the level gate cannot see it) stamped with the collection
    /// that produced it. 20 GB in the 60-minute window is twice the default 10,240 MB/hr bar.</summary>
    internal static DatabaseFileGrowthInfo RiseOnlyFile(DateTime? observedAt, double growthMb = 20_480, string fileName = "tempdev")
    {
        var f = GrowingFile(growthMb, windowMinutes: 60);
        f.FileName = fileName;
        f.ObservedAtUtc = observedAt;
        return f;
    }

    /// <summary>A level-only file: 80% of a small volume and not growing at all. The standing-level shape that
    /// re-fires on the cooldown by design.</summary>
    internal static DatabaseFileGrowthInfo LevelOnlyFile(DateTime? observedAt) => new()
    {
        DatabaseName = "Sales", FileName = "Sales_log", PhysicalName = @"L:\log\Sales_log.ldf", FileTypeDesc = "LOG",
        TotalSizeMb = 400_000, GrowthMb = 0, GrowthWindowMinutes = 60,
        VolumeMountPoint = @"L:\", VolumeTotalMb = 500_000, VolumeFreeMb = 90_000, ObservedAtUtc = observedAt,
    };

    [Fact]
    public async Task FileGrowth_SameHourlyObservationAcrossTwelveCooldowns_FiresOnce_ThenResolvesOnTheNextCollection()
    {
        /* #3636's shape: the collector landed a 20 GB rise at 06:00 and nothing else until 07:00. Between those
           two collections the adapter returned the SAME row (newest = 06:00, baseline = the window's far edge)
           on every ~30 s pass, and the pre-#3636 engine fired on every cooldown expiry — up to twelve cards for
           one growth event. The cooldown elapsing is not proof a new observation exists. */
        var h = new Harness();
        h.Settings.FileGrowthEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Now = HourlyCollection0.AddSeconds(40);
        h.Adapter.Files.Add(RiseOnlyFile(HourlyCollection0));
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());
        var first = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Database File Growth", first.MetricName);

        /* Eleven more passes, each past the cooldown, none a new observation — the twelve-card loop. */
        for (var pass = 1; pass <= 11; pass++)
        {
            h.Now = HourlyCollection0.AddMinutes(pass * 5).AddSeconds(40);
            await engine.EvaluateServerAsync(Harness.Snapshot());
        }

        Assert.Single(h.Deliverer.Outcomes);
        /* And the read still happened on every pass — the guard is on the FIRE, never on the fetch, so the
           recovery arm keeps seeing fresh evidence. */
        Assert.Equal(12, h.Adapter.FileGrowthFetches);

        /* 07:00: the next collection. The file did not grow in the new window; the read returns it under the
           bar, and the recovery is announced exactly as before #3636. */
        h.Adapter.Files.Clear();
        h.Adapter.Files.Add(RiseOnlyFile(HourlyCollection1, growthMb: 0));
        h.Now = HourlyCollection1.AddSeconds(40);
        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Single(h.Deliverer.Outcomes);
        var resolution = Assert.Single(h.Resolutions, r => r.MetricName == "Database File Growth");
        Assert.Contains("no file is growing past the threshold", resolution.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task FileGrowth_NewerObservationWithARise_FiresAgain_CarryingItsOwnNumbers()
    {
        /* A file that keeps growing across successive hourly collections is still a standing condition: each
           collection is a NEW observation with a new rise, and it re-fires — the guard removes repeats of one
           observation, not the second card for a second hour of growth. The card carries the new observation's
           growth, not the first one's. */
        var h = new Harness();
        h.Settings.FileGrowthEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Now = HourlyCollection0.AddSeconds(40);
        h.Adapter.Files.Add(RiseOnlyFile(HourlyCollection0, growthMb: 20_480));
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);
        Assert.Contains("grew 20.0 GB in 60 min", h.Deliverer.Outcomes[0].ShortMessage, StringComparison.Ordinal);

        /* The next collection: another 30 GB in the new window. Same file key, newer stamp. */
        h.Adapter.Files.Clear();
        h.Adapter.Files.Add(RiseOnlyFile(HourlyCollection1, growthMb: 30_720));
        h.Now = HourlyCollection1.AddSeconds(40);
        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Contains("grew 30.0 GB in 60 min", h.Deliverer.Outcomes[1].ShortMessage, StringComparison.Ordinal);

        /* And that observation, re-read past another cooldown, is one card too. */
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Empty(h.Resolutions);
    }

    [Fact]
    public async Task FileGrowth_NewerObservationWithoutARise_DoesNotFire_AndResolves()
    {
        /* The third arm: a newer observation in which the file did NOT grow past the bar is not news for the
           rise gate — it is the falling edge. No second card; the recovery is announced. */
        var h = new Harness();
        h.Settings.FileGrowthEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Now = HourlyCollection0.AddSeconds(40);
        h.Adapter.Files.Add(RiseOnlyFile(HourlyCollection0));
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        h.Adapter.Files.Clear();
        h.Adapter.Files.Add(RiseOnlyFile(HourlyCollection1, growthMb: 512)); /* a twentieth of the bar */
        h.Now = HourlyCollection1.AddSeconds(40);
        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Single(h.Deliverer.Outcomes);
        Assert.Single(h.Resolutions, r => r.MetricName == "Database File Growth");
    }

    [Fact]
    public async Task FileGrowth_TheLevelArm_StillRefiresEveryCooldown_OnTheSameObservation()
    {
        /* The guard is on the RISE gate only. A file at 80% of its volume is at 80% on every pass whether or
           not a new collection has landed — a standing level, re-fired on the cooldown by design (#2349), and
           #3636 leaves that alone. Same stamp on every read; it fires on every cooldown regardless. */
        var h = new Harness();
        h.Settings.FileGrowthEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Now = HourlyCollection0.AddSeconds(40);
        h.Adapter.Files.Add(LevelOnlyFile(HourlyCollection0));
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Equal(3, h.Deliverer.Outcomes.Count);

        /* And a rise-only file riding on the same server's card does not silence the level file: the card is
           per server, one file with news is enough, and the level file is always news. */
        h.Adapter.Files.Add(RiseOnlyFile(HourlyCollection0));
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(5, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task FileGrowth_NewObservationInsideTheCooldown_FiresOnceTheCooldownElapses()
    {
        /* The memory is 'last ALERTED observation', not 'last SEEN' (the #3579 lesson): a collection that lands
           while the cooldown from the previous card is still running has not been reported, so when the
           cooldown elapses and the row is still that observation, it fires. Folding the two into one 'last
           seen' stamp would record it as seen on the quiet pass and then never fire it. The hourly collector
           makes this rare; a shortened cadence or a manual collection makes it real. */
        var h = new Harness();
        h.Settings.FileGrowthEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Now = HourlyCollection0.AddSeconds(40);
        h.Adapter.Files.Add(RiseOnlyFile(HourlyCollection0));
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        var quickCollection = HourlyCollection0.AddMinutes(2);
        h.Adapter.Files.Clear();
        h.Adapter.Files.Add(RiseOnlyFile(quickCollection, growthMb: 25_600));
        h.Now = quickCollection.AddSeconds(40);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes); /* cooldown holds it — rate limiting is still the cooldown's job */

        h.Now = HourlyCollection0.AddMinutes(5).AddSeconds(50);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);

        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task FileGrowth_MutedFire_StampsTheObservation_SoUnmutingDoesNotReplayIt()
    {
        /* A muted fire is still a fire: delivered flagged Muted, it stamps the cooldown, and since #3636 it
           stamps the observation. A mute rule lifted mid-hour must not turn the same 06:00 rise into a fresh
           card — the operator muted the server's file growth, not the engine's memory of it. */
        var h = new Harness();
        h.Settings.FileGrowthEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Muted = true;
        h.Now = HourlyCollection0.AddSeconds(40);
        h.Adapter.Files.Add(RiseOnlyFile(HourlyCollection0));
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());
        var muted = Assert.Single(h.Deliverer.Outcomes);
        Assert.True(muted.Muted);

        h.Muted = false;
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task FileGrowth_RecoveryForgetsTheObservation_SoANewEpisodeFires()
    {
        /* The falling edge clears the memory with the server (the #2166 lesson, at file grain): a file that
           recovers and later grows again is a new episode and its first rise fires, whatever the stamp. */
        var h = new Harness();
        h.Settings.FileGrowthEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Now = HourlyCollection0.AddSeconds(40);
        h.Adapter.Files.Add(RiseOnlyFile(HourlyCollection0));
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        h.Adapter.Files.Clear();
        h.Now = HourlyCollection1.AddSeconds(40);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Resolutions, r => r.MetricName == "Database File Growth");

        var laterCollection = HourlyCollection1.AddHours(3);
        h.Adapter.Files.Add(RiseOnlyFile(laterCollection));
        h.Now = laterCollection.AddSeconds(40);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task FileGrowth_AFileThatLeavesTheBreachedSet_LosesItsMemory_WhileAnotherKeepsTheCardActive()
    {
        /* The memory is per FILE, pruned as files leave the breached set, not per server. tempdev fires at
           06:00; at 07:00 tempdev is quiet and templog has the rise — templog has never fired, so the card goes
           (no recovery: the server still has a breaching file). At 08:00 tempdev is back with a fresh stamp
           and templog is quiet: tempdev's 06:00 memory went with it when it left, and it fires as a new
           episode would anyway — asserted through the card's headline naming the file. */
        var h = new Harness();
        h.Settings.FileGrowthEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Now = HourlyCollection0.AddSeconds(40);
        h.Adapter.Files.Add(RiseOnlyFile(HourlyCollection0, fileName: "tempdev"));
        h.Adapter.Files.Add(RiseOnlyFile(HourlyCollection0, growthMb: 0, fileName: "templog"));
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);
        Assert.StartsWith("tempdb.tempdev", h.Deliverer.Outcomes[0].ShortMessage, StringComparison.Ordinal);

        h.Adapter.Files.Clear();
        h.Adapter.Files.Add(RiseOnlyFile(HourlyCollection1, growthMb: 0, fileName: "tempdev"));
        h.Adapter.Files.Add(RiseOnlyFile(HourlyCollection1, fileName: "templog"));
        h.Now = HourlyCollection1.AddSeconds(40);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.StartsWith("tempdb.templog", h.Deliverer.Outcomes[1].ShortMessage, StringComparison.Ordinal);
        Assert.Empty(h.Resolutions);

        /* Same 07:00 observation re-read past the cooldown: templog was reported; nothing new. */
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task FileGrowth_StamplessRow_KeepsThePre3636CooldownRepeat()
    {
        /* The stated fallback for an adapter that supplies no observation stamp (the shipped two always do):
           a null never matches a remembered stamp, so every read counts as new and the cooldown alone
           rate-limits it — the pre-#3636 behaviour, degraded towards repetition rather than silence, the same
           direction IAlertStateStore's no-op fallbacks degrade. Pinned so the fallback is a decision and not
           an accident of null comparison. */
        var h = new Harness();
        h.Settings.FileGrowthEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Now = HourlyCollection0.AddSeconds(40);
        h.Adapter.Files.Add(RiseOnlyFile(observedAt: null));
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    /* ---------------- persistent version store (#1984) ---------------- */

    [Fact]
    public async Task PvsPressure_FiresOnWorstDatabase_StandingBreachStaysQuiet_WorseningRefires()
    {
        var h = new Harness();
        h.Settings.PvsEnabled = true;
        var engine = h.Build();

        /* Two ADR databases over the 40% trigger; the worst (highest %) names the alert. */
        h.Adapter.PvsDatabases.Add(new PvsPressureInfo { DatabaseName = "shop", PvsSizeMb = 6144, DatabaseDataSizeMb = 10240 });
        h.Adapter.PvsDatabases.Add(new PvsPressureInfo { DatabaseName = "ledger", PvsSizeMb = 2048, DatabaseDataSizeMb = 4096 });
        await engine.EvaluateServerAsync(Harness.Snapshot());
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Version Store (PVS)", fired.MetricName);
        Assert.Equal("shop PVS 60% of database (6.0 GB)", fired.CurrentValue);
        Assert.Equal("40% of database and ≥ 1 GB", fired.ThresholdValue);
        Assert.Equal(60d, fired.NumericCurrentValue!.Value, precision: 3);
        Assert.Equal(40d, fired.NumericThresholdValue);
        /* No severity tier: MS documents no "critical" PVS level, and inventing one is the folklore
           the collector deliberately avoided. */
        Assert.Null(fired.Severity);
        /* Both breaching databases ride in the context, worst first (the incident renderer appends
           its own dedup items after them, so the pin is on the headings, not the count). */
        Assert.StartsWith("shop", fired.Context!.Details[0].Heading, StringComparison.Ordinal);
        Assert.Contains(fired.Context.Details, d => d.Heading.StartsWith("ledger", StringComparison.Ordinal));

        /* The SAME standing level does not re-fire after the cooldown — a large PVS stays allocated
           even after its cause clears (measured on a live rig), so without the PvsAlertGate a
           recovered incident would re-notify every cooldown for hours. */
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        /* Rising past the 5-point worsening margin re-fires. */
        h.Adapter.PvsDatabases[0].PvsSizeMb = 7168; /* 70% */
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);

        /* Recovery announces and clears the worsening watermark... */
        h.Adapter.PvsDatabases.Clear();
        await engine.EvaluateServerAsync(Harness.Snapshot());
        var resolution = Assert.Single(h.Resolutions);
        Assert.Equal("Version Store (PVS) Resolved", resolution.Title);
        Assert.Equal("SRV-A: All version stores back below threshold", resolution.Message);

        /* ...so a fresh breach at the ORIGINAL level alerts again (fresh = always notifies). */
        h.Adapter.PvsDatabases.Add(new PvsPressureInfo { DatabaseName = "shop", PvsSizeMb = 6144, DatabaseDataSizeMb = 10240 });
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(3, h.Deliverer.Outcomes.Count);
    }

    private static PvsPressureInfo PvsRow(string database, double pvsMb, DateTime sampled) => new()
    {
        DatabaseName = database, PvsSizeMb = pvsMb, DatabaseDataSizeMb = 10_240, NewestSampleUtc = sampled
    };

    /// <summary>#13785: a database that the newest collection has no row for is below the threshold only when a run read it since.</summary>
    [Theory]
    [InlineData("no later run", true)]
    [InlineData("a later run missed the database", true)]
    [InlineData("a later run read the database", false)]
    [InlineData("a later run missed the database, and the threshold is raised", false)]
    public async Task PvsPressure_ClearsOnlyAfterItsDatabaseWasReadAgain(string then, bool waits)
    {
        var h = new Harness();
        h.Settings.PvsEnabled = true;
        var firstRun = h.Now.AddMinutes(-5);
        h.Adapter.PvsDatabases.Add(PvsRow("shop", 6144, firstRun));
        var engine = h.Build();
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddMinutes(60);
        var newestRun = then == "no later run" ? firstRun : h.Now.AddMinutes(-5);
        var shopRead = then == "a later run read the database" ? newestRun : firstRun;
        h.Adapter.CollectorReadsOf = c => new CollectorReads(c, newestRun, 60, new Dictionary<string, DateTime?> { ["shop"] = shopRead, ["ledger"] = newestRun });
        h.Adapter.PvsDatabases.Clear();
        h.Adapter.PvsDatabases.Add(PvsRow("ledger", 100, newestRun));
        if (then.EndsWith("raised", StringComparison.Ordinal))
        {
            h.Settings.PvsThresholdPercent = 80;
        }

        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(waits ? 0 : 1, h.Resolutions.Count);

        for (var check = 0; check < 2; check++)
        {
            h.Now = h.Now.AddMinutes(121);
            await engine.EvaluateServerAsync(Harness.Snapshot());
        }

        var resolution = Assert.Single(h.Resolutions);
        Assert.Equal(waits, !resolution.Message.Contains("below threshold", StringComparison.Ordinal));
        Assert.Single(h.Deliverer.Outcomes);
    }

    /// <summary>#13785: a database that a run missed while another one breaches, and pages, comes back at the level that was told: no page.</summary>
    [Fact]
    public async Task PvsPressure_ADatabaseThatARunMissed_DoesNotPageAgainAtTheSameLevel()
    {
        var h = new Harness();
        h.Settings.PvsEnabled = true;
        var firstRun = h.Now.AddMinutes(-5);
        h.Adapter.PvsDatabases.Add(PvsRow("shop", 6144, firstRun));
        h.Adapter.PvsDatabases.Add(PvsRow("ledger", 5120, firstRun));
        var engine = h.Build();
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddMinutes(60);
        var secondRun = h.Now.AddMinutes(-5);
        h.Adapter.CollectorReadsOf = c => new CollectorReads(c, secondRun, 60, new Dictionary<string, DateTime?> { ["shop"] = firstRun, ["ledger"] = secondRun });
        h.Adapter.PvsDatabases.Clear();
        h.Adapter.PvsDatabases.Add(PvsRow("ledger", 7168, secondRun));
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);

        h.Now = h.Now.AddMinutes(60);
        h.Adapter.PvsDatabases.Add(PvsRow("shop", 6144, h.Now.AddMinutes(-5)));
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Empty(h.Resolutions);
    }

    [Fact]
    public async Task PvsPressure_FloorKeepsSmallDatabasesQuiet_AndZeroFloorRemovesIt()
    {
        /* 70% of a tiny database is megabytes, and nobody should be paged for megabytes: the GB
           floor is an AND qualifier, unlike the low-disk pair's either-breach-fires OR. */
        var h = new Harness();
        h.Settings.PvsEnabled = true;
        var engine = h.Build();

        h.Adapter.PvsDatabases.Add(new PvsPressureInfo { DatabaseName = "tiny", PvsSizeMb = 512, DatabaseDataSizeMb = 732 });
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Empty(h.Deliverer.Outcomes);
        /* Never-active means no resolution chatter either. */
        Assert.Empty(h.Resolutions);

        /* 0 removes the floor: percent alone decides. */
        h.Settings.PvsFloorGb = 0;
        await engine.EvaluateServerAsync(Harness.Snapshot());
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("40% of database", fired.ThresholdValue);
    }

    [Fact]
    public async Task PvsPressure_DisabledOrZeroPercent_DoesNotEvaluate()
    {
        var h = new Harness();
        var engine = h.Build();
        h.Adapter.PvsDatabases.Add(new PvsPressureInfo { DatabaseName = "shop", PvsSizeMb = 6144, DatabaseDataSizeMb = 10240 });

        /* Disabled: the breaching row proves nothing was evaluated. */
        h.Settings.PvsEnabled = false;
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Empty(h.Deliverer.Outcomes);

        /* Percent 0 disables outright — it is the alert's ONLY trigger, so there is no second
           dimension to fall back on (unlike low-disk). */
        h.Settings.PvsEnabled = true;
        h.Settings.PvsThresholdPercent = 0;
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Empty(h.Deliverer.Outcomes);
    }

    /* ---------------- anomalous jobs ---------------- */

    [Fact]
    public async Task AnomalousJob_CooldownIsKeyedPerJobRun()
    {
        /* Lite AlertEngine.cs:575-614 — the cooldown key is {server}:{jobId}:{startTime:O}, so a
           NEW run of the same job alerts without waiting out the old run's cooldown. */
        var h = new Harness();
        h.Settings.LongRunningJobEnabled = true;
        var engine = h.Build();

        var start = new DateTime(2026, 7, 1, 11, 0, 0);
        h.Adapter.AnomalousJobs.Add(new AnomalousJobInfo
        {
            JobName = "Nightly ETL", JobId = "job-1", StartTime = start,
            CurrentDurationSeconds = 3600, AvgDurationSeconds = 900, PercentOfAverage = 400
        });
        await engine.EvaluateServerAsync(Harness.Snapshot());
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Long-Running Job", fired.MetricName);
        Assert.Equal("1 job exceeding 3x average", fired.CurrentValue);    /* :606 */
        Assert.Equal(400d, fired.NumericCurrentValue);                        /* :610 */
        Assert.Equal(300d, fired.NumericThresholdValue);                      /* :611 multiplier*100 */

        /* Same run, cooldown not yet elapsed → quiet (:581). */
        h.Now = h.Now.AddMinutes(1);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        /* A NEW run (different start time) of the same job fires immediately (:579 key). */
        h.Adapter.AnomalousJobs[0].StartTime = start.AddHours(2);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task AnomalousJob_StaleSnapshotIsNoEvidence_NeitherFiresNorResolves()
    {
        /* #1812: a stale latest snapshot re-fired the same historical run every cooldown — the per-run
           cooldown key deliberately expires each pass, so the stale rows re-armed it forever. And an
           empty-on-stale read would have fabricated "jobs cleared" out of a collector that merely
           stopped reporting. Stale = NO evidence: skip both branches, leave the active state alone;
           fresh evidence resumes real evaluation. */
        var h = new Harness();
        h.Settings.LongRunningJobEnabled = true;
        var engine = h.Build();

        h.Adapter.AnomalousJobs.Add(new AnomalousJobInfo
        {
            JobName = "Nightly ETL", JobId = "job-1", StartTime = new DateTime(2026, 7, 1, 11, 0, 0),
            CurrentDurationSeconds = 3600, AvgDurationSeconds = 900, PercentOfAverage = 400
        });
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);            /* the live fire — arms the active flag */

        /* The collector dies; the snapshot goes stale while its rows still "match". Two cooldowns
           elapse — the old behavior re-fired at each. */
        h.Adapter.SnapshotIsStale = true;
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);            /* no re-fire on stale evidence */
        Assert.Empty(h.Resolutions);                    /* and no fabricated "jobs cleared" */

        /* Fresh evidence returns with the jobs genuinely gone → the REAL resolution fires. */
        h.Adapter.SnapshotIsStale = false;
        h.Adapter.AnomalousJobs.Clear();
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal("Long-Running Jobs Cleared", Assert.Single(h.Resolutions).Title);
    }

    [Fact]
    public async Task AnomalousJob_TwoJobsReadInThePlural()
    {
        /* #6703: "2 jobs exceeding", where one job reads "1 job exceeding". */
        var h = new Harness();
        h.Settings.LongRunningJobEnabled = true;
        var start = new DateTime(2026, 7, 1, 11, 0, 0);
        h.Adapter.AnomalousJobs.Add(new AnomalousJobInfo
        {
            JobName = "Nightly ETL", JobId = "job-1", StartTime = start,
            CurrentDurationSeconds = 3600, AvgDurationSeconds = 900, PercentOfAverage = 400
        });
        h.Adapter.AnomalousJobs.Add(new AnomalousJobInfo
        {
            JobName = "Index Rebuild", JobId = "job-2", StartTime = start,
            CurrentDurationSeconds = 3600, AvgDurationSeconds = 900, PercentOfAverage = 400
        });

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        Assert.Equal("2 jobs exceeding 3x average", Assert.Single(h.Deliverer.Outcomes).CurrentValue);
    }

    [Fact]
    public async Task AnomalousJob_AJobOverTheAbsoluteLimitOnly_FiresWithTheLimitHeadlineAndValues()
    {
        /* #10165: a job that is always long never reaches the multiple of its own average, so the limit is the bar for it. The read is asked
           for the limit, and a job it returns that crossed the limit and not the multiple is stated in minutes against the limit. */
        var h = new Harness();
        h.Settings.LongRunningJobEnabled = true;
        h.Settings.LongRunningJobMaxMinutes = 120;
        h.Adapter.AnomalousJobs.Add(new AnomalousJobInfo
        {
            JobName = "Weekly Maintenance", JobId = "job-1", StartTime = new DateTime(2026, 7, 1, 11, 0, 0),
            CurrentDurationSeconds = 7800, AvgDurationSeconds = 6000, PercentOfAverage = 130
        });

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        Assert.Equal(120, h.Adapter.LastAnomalousJobsMaxMinutes);
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("1 job exceeding 3x average or 120m", fired.CurrentValue);
        Assert.Equal("3x historical avg or 120m", fired.ThresholdValue);
        Assert.Equal(130d, fired.NumericCurrentValue);
        Assert.Equal(120d, fired.NumericThresholdValue);
        Assert.Equal("Weekly Maintenance running 130m (limit 120m, 130% of avg)", fired.ShortMessage);
    }

    [Fact]
    public async Task AnomalousJob_AJobOverTheMultiple_KeepsTheRatioValues_WhateverTheLimit()
    {
        /* #10165: with the limit off the fire is the one the multiple always gave, headline and values. With the limit on, a job that also crossed
           the multiple still reads as a ratio fire, and only the headline names the limit. */
        var off = new Harness();
        off.Settings.LongRunningJobEnabled = true;
        var both = new Harness();
        both.Settings.LongRunningJobEnabled = true;
        both.Settings.LongRunningJobMaxMinutes = 30;
        foreach (var h in new[] { off, both })
        {
            h.Adapter.AnomalousJobs.Add(new AnomalousJobInfo
            {
                JobName = "Nightly ETL", JobId = "job-1", StartTime = new DateTime(2026, 7, 1, 11, 0, 0),
                CurrentDurationSeconds = 3600, AvgDurationSeconds = 900, PercentOfAverage = 400
            });
            await h.Build().EvaluateServerAsync(Harness.Snapshot());
        }

        Assert.Equal(0, off.Adapter.LastAnomalousJobsMaxMinutes);
        var withoutLimit = Assert.Single(off.Deliverer.Outcomes);
        Assert.Equal("1 job exceeding 3x average", withoutLimit.CurrentValue);
        Assert.Equal("3x historical avg", withoutLimit.ThresholdValue);

        var withLimit = Assert.Single(both.Deliverer.Outcomes);
        Assert.Equal("1 job exceeding 3x average or 30m", withLimit.CurrentValue);
        Assert.Equal(400d, withLimit.NumericCurrentValue);
        Assert.Equal(300d, withLimit.NumericThresholdValue);
        Assert.Equal(withoutLimit.ShortMessage, withLimit.ShortMessage);
    }

    [Fact]
    public async Task AnomalousJob_MutingTheWorstJob_DoesNotHideTheNextOne()
    {
        /* #10165: the mute was judged on the worst job only, so muting one job hid every other job on the server. The first job that is not muted
           is the fire's worst, and when every job is muted the first job stands and the fire is muted as before. */
        var start = new DateTime(2026, 7, 1, 11, 0, 0);
        AnomalousJobInfo Job(string name, string id, decimal percent) => new()
        {
            JobName = name, JobId = id, StartTime = start, CurrentDurationSeconds = 3600, AvgDurationSeconds = 900, PercentOfAverage = percent
        };

        var h = new Harness();
        h.Settings.LongRunningJobEnabled = true;
        h.Adapter.AnomalousJobs.Add(Job("Index Rebuild", "job-a", 900));
        h.Adapter.AnomalousJobs.Add(Job("Nightly ETL", "job-b", 400));
        h.IsMuted = ctx => ctx.JobName == "Index Rebuild";

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.False(fired.Muted);
        Assert.Equal(400d, fired.NumericCurrentValue);
        Assert.StartsWith("Nightly ETL at 400%", fired.ShortMessage);

        var allMuted = new Harness();
        allMuted.Settings.LongRunningJobEnabled = true;
        allMuted.Adapter.AnomalousJobs.Add(Job("Index Rebuild", "job-a", 900));
        allMuted.Adapter.AnomalousJobs.Add(Job("Nightly ETL", "job-b", 400));
        allMuted.IsMuted = _ => true;

        await allMuted.Build().EvaluateServerAsync(Harness.Snapshot());

        var dropped = Assert.Single(allMuted.Deliverer.Outcomes);
        Assert.True(dropped.Muted);
        Assert.StartsWith("Index Rebuild at 900%", dropped.ShortMessage);
    }

    [Fact]
    public async Task AnomalousJob_MutedJobsAheadOfTheChosenWorst_AreNotRenderedOrCounted()
    {
        /* #11170: the walk named the first unmuted job in the toast, but the detail, the incidents and the headline count were built from the whole
           list, whose first three jobs are muted. Three muted multiplier jobs rank above one unmuted limit-only job (its percent is small), and the
           fire is about the unmuted job alone. */
        var start = new DateTime(2026, 7, 1, 11, 0, 0);
        AnomalousJobInfo Job(string name, string id, decimal percent, long current) => new()
        {
            JobName = name, JobId = id, StartTime = start, CurrentDurationSeconds = current, AvgDurationSeconds = 6000, PercentOfAverage = percent
        };

        var h = new Harness();
        h.Settings.LongRunningJobEnabled = true;
        h.Settings.LongRunningJobMaxMinutes = 120;
        h.Adapter.AnomalousJobs.Add(Job("Muted A", "job-a", 900, 54000));
        h.Adapter.AnomalousJobs.Add(Job("Muted B", "job-b", 800, 48000));
        h.Adapter.AnomalousJobs.Add(Job("Muted C", "job-c", 700, 42000));
        h.Adapter.AnomalousJobs.Add(Job("Weekly Maintenance", "job-d", 130, 7800));
        h.IsMuted = ctx => ctx.JobName != "Weekly Maintenance";

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.False(fired.Muted);
        Assert.StartsWith("Weekly Maintenance running 130m", fired.ShortMessage);
        Assert.Equal("1 job exceeding 3x average or 120m", fired.CurrentValue);
        Assert.Equal("Weekly Maintenance", fired.Context!.Details[0].Heading);
        Assert.DoesNotContain(fired.Context.Details, d => d.Heading.StartsWith("Muted", StringComparison.Ordinal));
        Assert.DoesNotContain("Muted", fired.DetailText);
    }

    [Fact]
    public async Task AnomalousJob_ALimitOnlyJobWithNoPercent_FiresWithoutAnEmptyPercentClause()
    {
        /* #11170: a job whose successful runs average under a second has an average of 0 and a NULL percent. It is read on the limit arm and
           its message states the minutes and the limit, with no "% of avg" clause. */
        var h = new Harness();
        h.Settings.LongRunningJobEnabled = true;
        h.Settings.LongRunningJobMaxMinutes = 60;
        h.Adapter.AnomalousJobs.Add(new AnomalousJobInfo
        {
            JobName = "Heartbeat", JobId = "job-1", StartTime = new DateTime(2026, 7, 1, 11, 0, 0),
            CurrentDurationSeconds = 3900, AvgDurationSeconds = 0, PercentOfAverage = null
        });

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Heartbeat running 65m (limit 60m)", fired.ShortMessage);
        Assert.Equal(65d, fired.NumericCurrentValue);
        Assert.Equal(60d, fired.NumericThresholdValue);
    }

    /* ---------------- owed clears ---------------- */

    [Fact]
    public async Task OwedClears_AFailedReadOnTheFirstCheck_IsTriedAgain_AndTheClearGoesOutBeforeANewAlertOfItsKind()
    {
        var h = new Harness();
        var ended = h.Now.AddMinutes(-10);
        var owed = new AlertResolution(Key, "SQL01", "Long-Running Job", "Long-Running Jobs Cleared", "SQL01: no job runs long") { EndedUtc = ended };
        h.StateStore.Occurrences[(Key, AlertEngine.OwedClearsMetric)] = new Dictionary<string, IncidentOccurrenceState>(StringComparer.Ordinal)
        {
            [System.Text.Json.JsonSerializer.Serialize(owed)] = new IncidentOccurrenceState(1, 1, ended, ended),
        };
        h.StateStore.FailOwedClearsLoads = 1;
        h.Settings.LongRunningJobEnabled = true;
        h.Adapter.AnomalousJobs.Add(new AnomalousJobInfo
        {
            JobName = "Nightly ETL", JobId = "job-2", StartTime = h.Now.AddHours(-1),
            CurrentDurationSeconds = 3600, AvgDurationSeconds = 900, PercentOfAverage = 400
        });
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Empty(h.Resolutions);
        Assert.Empty(h.Deliverer.Outcomes);

        h.Now = h.Now.AddMinutes(1);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        var sent = Assert.Single(h.Resolutions);
        Assert.Equal("Long-Running Job", sent.MetricName);
        Assert.Equal(ended, sent.EndedUtc);
        Assert.Equal("Long-Running Job", Assert.Single(h.Deliverer.Outcomes).MetricName);
    }

    /* ---------------- failed jobs ---------------- */

    [Fact]
    public async Task FailedJobs_AFailedWatermarkReadOnTheFirstSweep_SkipsTheCheck_AndTheNextSweepSeedsFromTheSavedWatermark()
    {
        /* #7295: the saved watermark covers the failure in the window. A store that cannot be read used to look like a store with no row:
           the watermark stayed empty and a failure a page had already carried was paged again. The failed read now leaves the check
           unseeded and skipped (it fetches nothing and saves nothing), and the next sweep reads the saved watermark. */
        var h = new Harness();
        h.Settings.FailedJobEnabled = true;
        var failure = new DateTime(2026, 7, 1, 6, 55, 0);
        h.StateStore.FailedJobWatermarks[Key] = failure;
        h.StateStore.FailFailedJobLoads = 1;
        var engine = h.Build(withFailedJobsFetcher: true);
        h.FailedJobs.Add(new FailedJobInfo { JobName = "Backup.Full", JobId = "j1", RunDateTime = failure, StepId = 2, StepName = "Backup", Message = "disk full" });

        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Equal(0, h.FailedJobFetches);
        Assert.Empty(h.StateStore.SavedFailedJob);

        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Equal(1, h.FailedJobFetches);

        /* The positive control: a failure newer than the saved watermark pages. */
        h.FailedJobs.Insert(0, new FailedJobInfo { JobName = "Index.Rebuild", JobId = "j2", RunDateTime = failure.AddMinutes(30) });
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal("Failed Agent Job", Assert.Single(h.Deliverer.Outcomes).MetricName);
    }

    [Fact]
    public async Task FailedJobs_AWatermarkReadThatKeepsFailing_SeedsEmptyOnTheThirdSweep_AndTheFailurePages()
    {
        /* #7295 round 3: the failed-job watermark table stays unreadable. Two sweeps skip the check (nothing is fetched), the third
           failed read seeds an empty watermark and the failure pages. At worst that is a failure a page already carried before the
           restart, paged once more. */
        var h = new Harness();
        h.Settings.FailedJobEnabled = true;
        var failure = new DateTime(2026, 7, 1, 6, 55, 0);
        h.StateStore.FailedJobWatermarks[Key] = failure;
        h.StateStore.FailFailedJobLoads = 1000;
        var engine = h.Build(withFailedJobsFetcher: true);
        h.FailedJobs.Add(new FailedJobInfo { JobName = "Backup.Full", JobId = "j1", RunDateTime = failure, StepId = 2, StepName = "Backup", Message = "disk full" });

        for (var sweep = 1; sweep < SeedLoadCap.MaxFailedLoads; sweep++)
        {
            h.Now = h.Now.AddMinutes(6);
            await engine.EvaluateServerAsync(Harness.Snapshot());
            Assert.Empty(h.Deliverer.Outcomes);
            Assert.Equal(0, h.FailedJobFetches);
        }

        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(1, h.FailedJobFetches);
        Assert.Equal("Failed Agent Job", Assert.Single(h.Deliverer.Outcomes).MetricName);
    }

    /// <summary>
    /// #14340: a failure in the repeated hour ends "before" the reported one on the server's clock and has a higher history row id. An
    /// undelivered report puts back the time and the id, so the retry still sees it. A delivered one is saved and never repeats.
    /// </summary>
    [Fact]
    public async Task FailedJobs_FailureInTheRepeatedHour_IsReportedOnce_AndSurvivesAFailedDelivery()
    {
        var h = new Harness { Now = new DateTime(2026, 11, 1, 6, 15, 0, DateTimeKind.Utc) };
        h.Settings.FailedJobEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.StateStore.FailedJobWatermarks[Key] = new DateTime(2026, 11, 1, 1, 50, 0);
        h.StateStore.FailedJobInstanceIds[Key] = 10;
        h.FailedJobs.Add(new FailedJobInfo { JobName = "First.Pass", JobId = "j1", RunDateTime = new DateTime(2026, 11, 1, 1, 50, 0), InstanceId = 10, UtcOffsetMinutes = -300 });
        h.FailedJobs.Add(new FailedJobInfo { JobName = "Second.Pass", JobId = "j2", RunDateTime = new DateTime(2026, 11, 1, 1, 10, 0), InstanceId = 11, UtcOffsetMinutes = -300 });
        var engine = h.Build(withFailedJobsFetcher: true);

        h.Deliverer.Report = _ => FailedByWebhook();
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(1, Assert.Single(h.Deliverer.Outcomes).NumericCurrentValue);
        Assert.Contains("Second.Pass", h.Deliverer.Outcomes[0].CurrentValue, StringComparison.Ordinal);
        Assert.Equal(10, h.StateStore.FailedJobInstanceIds[Key]);

        h.Deliverer.Report = null;
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Contains("Second.Pass", h.Deliverer.Outcomes[1].CurrentValue, StringComparison.Ordinal);
        Assert.Equal(11, h.StateStore.FailedJobInstanceIds[Key]);

        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        await h.Build(withFailedJobsFetcher: true).EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    /// <summary>A failure dated months ahead, from a server clock that was wrong or a history written by hand, is reported once and hides no later one.</summary>
    [Fact]
    public async Task FailedJobs_AFailureDatedInTheFuture_IsReportedOnce_AndHidesNoLaterFailure()
    {
        var h = new Harness();
        h.Settings.FailedJobEnabled = true;
        h.Settings.CooldownMinutes = 5;
        var ahead = new DateTime(2027, 5, 1, 1, 30, 0);
        h.StateStore.FailedJobWatermarks[Key] = ahead;
        h.FailedJobs.Add(new FailedJobInfo { JobName = "Dated.Ahead", JobId = "j1", RunDateTime = ahead, InstanceId = 5, UtcOffsetMinutes = -300 });
        var engine = h.Build(withFailedJobsFetcher: true);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Contains("Dated.Ahead", Assert.Single(h.Deliverer.Outcomes).CurrentValue, StringComparison.Ordinal);

        h.Now = h.Now.AddMinutes(20);
        h.FailedJobs.Add(new FailedJobInfo { JobName = "Real.Failure", JobId = "j2", RunDateTime = h.Now.AddMinutes(-302), InstanceId = 6, UtcOffsetMinutes = -300 });
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.StartsWith("1 job failure:", h.Deliverer.Outcomes[1].ShortMessage, StringComparison.Ordinal);
        Assert.Contains("Real.Failure", h.Deliverer.Outcomes[1].CurrentValue, StringComparison.Ordinal);

        h.Now = h.Now.AddMinutes(20);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        await h.Build(withFailedJobsFetcher: true).EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    /// <summary>Two failures written 90 minutes ahead by a fast clock: reported once, also as their dates come near and pass.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task FailedJobs_FailuresOfAFastClock_AreReportedOnce_AlsoWhenTheirDatesPass(bool restart)
    {
        var h = new Harness();
        h.Settings.FailedJobEnabled = true;
        h.Settings.CooldownMinutes = 5;
        foreach (var id in new[] { 5, 6 })
            h.FailedJobs.Add(new FailedJobInfo { JobName = $"Fast.Clock{id}", JobId = $"j{id}", RunDateTime = h.Now.AddMinutes(-300 + 85 + id), InstanceId = id, UtcOffsetMinutes = -300 });
        var engine = h.Build(withFailedJobsFetcher: true);
        for (var minute = 0; minute <= 120; minute += 10)
        {
            if (restart) engine = h.Build(withFailedJobsFetcher: true);
            await engine.EvaluateServerAsync(Harness.Snapshot());
            h.Now = h.Now.AddMinutes(10);
        }

        Assert.StartsWith("2 job failures:", Assert.Single(h.Deliverer.Outcomes).ShortMessage, StringComparison.Ordinal);

        h.FailedJobs.Add(new FailedJobInfo { JobName = "Real.Failure", JobId = "j7", RunDateTime = h.Now.AddMinutes(-301), InstanceId = 7, UtcOffsetMinutes = -300 });
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Contains("Real.Failure", h.Deliverer.Outcomes[^1].CurrentValue, StringComparison.Ordinal);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    /// <summary>#14340: which failure counts as new against a saved end of 01:50. Minutes are relative to that end.</summary>
    [Theory]
    [InlineData(10, 11, -40, true)]    /* the repeated hour */
    [InlineData(10, 10, 0, false)]     /* the reported row */
    [InlineData(10, 9, -5, false)]     /* an older row */
    [InlineData(10, 11, -60, true)]
    [InlineData(10, 11, -61, false)]   /* another server's old failure after a failover */
    [InlineData(1000, 3, 10, true)]    /* row ids started again */
    [InlineData(0, 11, -40, false)]    /* no id saved: the time alone decides */
    [InlineData(0, 11, 1, true)]
    [InlineData(10, 0, -40, false)]    /* no id read */
    public void FailedJobWatermark_IsNew(int savedId, int rowId, int minutes, bool expected)
    {
        var saved = new FailedJobWatermark(new DateTime(2026, 11, 1, 1, 50, 0), savedId);
        var job = new FailedJobInfo { RunDateTime = saved.FailureEnd.AddMinutes(minutes), InstanceId = rowId };

        Assert.Equal(expected, saved.IsNew(job, saved.FailureEnd));
        /* Whatever was read is reported or already known, so the next pass finds none of it new. */
        Assert.False(FailedJobWatermark.After(saved, [job], saved.FailureEnd).IsNew(job, saved.FailureEnd));
    }

    [Fact]
    public async Task FailedJobs_WatermarkDedups_AndPersistsTheServerLocalRunTime()
    {
        /* Lite AlertEngine.cs:663-709 — only a strictly newer failure re-fires; the persisted
           watermark is the newest failure's SERVER-LOCAL run time, saved on-change only (:682). */
        var h = new Harness();
        h.Settings.FailedJobEnabled = true;
        var engine = h.Build(withFailedJobsFetcher: true);

        var firstFailure = new DateTime(2026, 7, 1, 6, 55, 0); /* server-local, Kind-Unspecified */
        h.FailedJobs.Add(new FailedJobInfo { JobName = "Backup.Full", JobId = "j1", RunDateTime = firstFailure, StepId = 2, StepName = "Backup", Message = "disk full" });

        await engine.EvaluateServerAsync(Harness.Snapshot());
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Failed Agent Job", fired.MetricName);
        Assert.Equal("1 job failure in last 60m: Backup.Full", fired.CurrentValue); /* :701 */
        Assert.Equal((Key, firstFailure), Assert.Single(h.StateStore.SavedFailedJob));

        /* The same failure lingering in the lookback window never re-fires (:667). */
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        /* A strictly newer failure fires again and advances the watermark. */
        h.FailedJobs.Insert(0, new FailedJobInfo { JobName = "Index.Rebuild", JobId = "j2", RunDateTime = firstFailure.AddMinutes(30) });
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Equal(firstFailure.AddMinutes(30), h.StateStore.FailedJobWatermarks[Key]);
        /* #10162: the repeat lists only the failure past the watermark, so it reads "1 job failure" although both are in the window. */
        Assert.StartsWith("1 job failure in last 61m: Index.Rebuild", h.Deliverer.Outcomes[1].CurrentValue, StringComparison.Ordinal);
        Assert.StartsWith("1 job failure:", h.Deliverer.Outcomes[1].ShortMessage, StringComparison.Ordinal);
    }

    /// <summary>
    /// #3421: the engine hands the builder the window it actually read, so the body states the span it
    /// reports rather than leaving a reader to infer it from a repeat. A wiring pin: the builder's own
    /// tests prove the item's shape, and nothing else would notice the two arguments being dropped.
    /// <para>The body is deliberately NOT narrowed to "new since the last alert" — see
    /// <see cref="AlertContextBuilders.BuildFailedJobContext"/> for why the watermark cannot tell an
    /// already-reported failure from one that appeared late with an older run start.</para>
    /// </summary>
    [Fact]
    public async Task FailedJobs_BodyStatesTheWindowTheEngineRead()
    {
        var h = new Harness();
        h.Settings.FailedJobEnabled = true;
        h.Settings.FailedJobLookbackMinutes = 45;
        var engine = h.Build(withFailedJobsFetcher: true);

        var firedAt = h.Now;
        h.FailedJobs.Add(new FailedJobInfo
        {
            JobName = "Backup.Full", JobId = "j1",
            RunDateTime = firedAt.AddMinutes(-10), UtcOffsetMinutes = 0
        });

        await engine.EvaluateServerAsync(Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.NotNull(fired.DetailText);
        Assert.Contains(AlertContextBuilders.FailureWindowHeading, fired.DetailText!, StringComparison.Ordinal);
        Assert.Contains(
            $"{AlertContextBuilders.FailureWindowToLabel}: {AlertTimestamp.Utc(firedAt)}",
            fired.DetailText!, StringComparison.Ordinal);
        /* The CONFIGURED length, not a constant: a hardcoded 60 would pass at the shipped default. */
        Assert.Contains(
            $"{AlertContextBuilders.FailureWindowFromLabel}: {AlertTimestamp.Utc(firedAt.AddMinutes(-45))}",
            fired.DetailText!, StringComparison.Ordinal);
    }

    /// <summary>A failed run on a server whose clock is UTC: it started at <paramref name="start"/> and ran <paramref name="minutes"/>.</summary>
    private static FailedJobInfo Run(string job, DateTime start, double minutes) => new()
    {
        JobName = job, JobId = job, RunDateTime = start, UtcOffsetMinutes = 0, RunDurationSeconds = (int)(minutes * 60)
    };

    private static DateTime Utc(int hour, int minute, int second = 0) => new(2026, 7, 1, hour, minute, second, DateTimeKind.Utc);

    /// <summary>
    /// #10162: the watermark is when the run FAILED, so a run that started before an already-reported failure and failed after it
    /// is new. By start it ranks older (11:00 against 11:20) and was never reported, and the alert body lists only it.
    /// </summary>
    [Fact]
    public async Task FailedJobs_ALongRunThatFailsAfterAReportedShortFailure_Alerts_AndTheBodyListsOnlyIt()
    {
        var h = new Harness();
        h.Settings.FailedJobEnabled = true;
        h.FailedJobsHonourWindow = true;
        var engine = h.Build(withFailedJobsFetcher: true);

        h.Now = Utc(11, 30);
        h.FailedJobs.Add(Run("ShortJob", Utc(11, 20), 5));          /* ends 11:25 */
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(Utc(11, 25), h.StateStore.FailedJobWatermarks[Key]);

        h.FailedJobs.Add(Run("LongJob", Utc(11, 0), 50));           /* started first, ends 11:50 */
        h.Now = Utc(11, 55);
        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        var second = h.Deliverer.Outcomes[1];
        Assert.StartsWith("1 job failure in last 61m: LongJob", second.CurrentValue, StringComparison.Ordinal);
        Assert.Contains("LongJob", second.DetailText!, StringComparison.Ordinal);
        Assert.DoesNotContain("ShortJob", second.DetailText!, StringComparison.Ordinal);
        Assert.Equal(Utc(11, 50), h.StateStore.FailedJobWatermarks[Key]);
    }

    /// <summary>
    /// #10162: a run that began before the lookback and failed inside it alerts, and the saved watermark is the failure
    /// instant (start plus duration), not the start. The window itself is applied by the query, which no suite can run.
    /// </summary>
    [Fact]
    public async Task FailedJobs_ARunStartedBeforeTheLookback_AlertsOnFailure_AndSavesTheFailureInstant()
    {
        var h = new Harness();
        h.Settings.FailedJobEnabled = true;
        h.FailedJobsHonourWindow = true;
        var engine = h.Build(withFailedJobsFetcher: true);

        h.Now = Utc(12, 0);
        h.FailedJobs.Add(Run("Backup.Full", Utc(10, 50), 30));      /* 70 minutes old at its start, ends 11:20 */
        await engine.EvaluateServerAsync(Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.StartsWith("1 job failure in last 60m: Backup.Full", fired.CurrentValue, StringComparison.Ordinal);
        Assert.Equal(Utc(11, 20), h.StateStore.FailedJobWatermarks[Key]);
    }

    /// <summary>
    /// #10162 effect 2: with the cooldown equal to the lookback, a failure that ends while the cooldown is holding the alert is
    /// still in the read window when the cooldown ends, and is then reported alone. The fetcher answers by the window it is
    /// asked for, so an engine that asks for only the lookback never sees it.
    /// </summary>
    [Fact]
    public async Task FailedJobs_AFailureThatEndsDuringTheCooldown_IsReportedWhenTheCooldownEnds()
    {
        var h = new Harness();
        h.Settings.FailedJobEnabled = true;
        h.Settings.FailedJobLookbackMinutes = 60;
        h.Settings.CooldownMinutes = 60;
        h.FailedJobsHonourWindow = true;
        var engine = h.Build(withFailedJobsFetcher: true);

        h.Now = Utc(12, 0);
        h.FailedJobs.Add(Run("FirstJob", Utc(11, 50), 5));          /* ends 11:55 */
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        h.FailedJobs.Add(Run("MidJob", Utc(11, 10), 50.5));         /* ends 12:00:30, inside the cooldown */
        h.Now = Utc(12, 30);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        /* The first sweep after the cooldown: the failure ended 60 minutes and 10 seconds ago. */
        h.Now = Utc(13, 0, 40);
        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        var second = h.Deliverer.Outcomes[1];
        Assert.StartsWith("1 job failure in last 61m: MidJob", second.CurrentValue, StringComparison.Ordinal);
        Assert.DoesNotContain("FirstJob", second.DetailText!, StringComparison.Ordinal);
    }

    /// <summary>
    /// #10162: with no saved watermark the body lists the whole lookback, however many failures that holds. The engine reads a
    /// little wider than the lookback to cover the cooldown, and a failure in that margin is not part of a first report.
    /// </summary>
    [Fact]
    public async Task FailedJobs_AFirstRun_ListsTheWholeLookback_AndNothingOlder()
    {
        var h = new Harness();
        h.Settings.FailedJobEnabled = true;
        h.FailedJobsHonourWindow = true;
        var engine = h.Build(withFailedJobsFetcher: true);

        h.Now = Utc(12, 0);
        h.FailedJobs.Add(Run("RecentJob", Utc(11, 55), 2));         /* ends 11:57 */
        h.FailedJobs.Add(Run("EarlierJob", Utc(11, 5), 10));        /* ends 11:15, well inside the lookback */
        h.FailedJobs.Add(Run("EdgeJob", Utc(10, 50), 9.5));         /* ends 10:59:30, past the lookback but inside the read window */
        await engine.EvaluateServerAsync(Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(61, Assert.Single(h.FailedJobWindows));
        Assert.StartsWith("2 job failures in last 60m", fired.CurrentValue, StringComparison.Ordinal);
        Assert.Contains("RecentJob", fired.DetailText!, StringComparison.Ordinal);
        Assert.Contains("EarlierJob", fired.DetailText!, StringComparison.Ordinal);
        Assert.DoesNotContain("EdgeJob", fired.DetailText!, StringComparison.Ordinal);
    }

    [Fact]
    public async Task FailedJobs_GatedOnOnlineAndNotAzure_AndSuppressionHoldsTheWatermark()
    {
        /* Lite AlertEngine.cs:649-653 (online + non-Azure gates; the msdb probe deliberately
           did not transplant — Phase-5 review F11) and :669-682 (suppression sits before the
           watermark advance, so a suppressed failure is reported later, not swallowed). */
        var h = new Harness();
        h.Settings.FailedJobEnabled = true;
        var engine = h.Build(withFailedJobsFetcher: true);
        h.FailedJobs.Add(new FailedJobInfo { JobName = "Backup.Full", JobId = "j1", RunDateTime = new DateTime(2026, 7, 1, 6, 55, 0) });

        await engine.EvaluateServerAsync(Harness.Snapshot(isAzureSqlDb: true));
        Assert.Equal(0, h.FailedJobFetches);

        await engine.EvaluateServerAsync(Harness.Snapshot(isOnline: false));
        Assert.Equal(0, h.FailedJobFetches);

        await engine.EvaluateServerAsync(Harness.Snapshot(suppressed: true));
        Assert.Equal(1, h.FailedJobFetches);
        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.StateStore.SavedFailedJob);

        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);
        Assert.Single(h.StateStore.SavedFailedJob);
    }

    /* ---------------- #3013: swallowed condition reads reach a counter ---------------- */

    [Fact]
    public async Task EverySwallowedConditionRead_LandsOnTheCounter_UnderTheServerItBelongsTo()
    {
        /* #3013's whole defect is that these skips reached no surface. The log-and-skip posture itself is
           correct and is pinned by AdapterFailure_SkipsThatCheck_WithoutDisturbingItsState below; what this
           pin adds is that the skip is now COUNTED, per server, with the failing read named.

           Three checks enabled rather than all of them, because the exact total over an all-enabled sweep
           depends on gates this pin is not about (Azure-ness, the wait-seconds opt-in, whether a fetcher was
           supplied). Three is enough to prove the count is per-read and not per-pass. */
        var counter = new AlertReadFailureCounter(() => new DateTime(2026, 9, 5, 8, 0, 0, DateTimeKind.Utc));
        var h = new Harness { ReadFailures = counter };
        h.Settings.BlockingEnabled = true;
        h.Settings.DeadlockEnabled = true;
        h.Settings.DatabaseStateEnabled = true;
        h.Settings.ForcePlanFailureEnabled = true;

        var engine = new AlertEngine(
            h.Settings, new ThrowingAdapter(), h.StateStore, h.Deliverer, _ => false,
            utcNow: () => h.Now, readFailures: counter);

        await engine.EvaluateServerAsync(Harness.Snapshot());

        var reading = counter.ReadFor(Key);

        /* Blocking, deadlocks, database state and forced plans all threw. The watermark seed reads the same
           throwing adapter and is counted too, which is deliberate: a failed seed means the edge triggers
           start from nothing for that server, which is exactly the kind of silent degradation #3013 is
           about. Bounded rather than exact so the pin does not have to be rewritten every time a check is
           added, with the LOWER bound the part that carries the claim. */
        Assert.True(
            reading.ServerReadFailures >= 4,
            $"expected at least the four enabled condition reads to be counted, got {reading.ServerReadFailures}");

        /* The denominator, and the reason this is not just a count: one pass. */
        Assert.Equal(1, reading.ServerAlertPasses);

        /* Nothing leaked to another server or to the fleet bucket: the instance total is this server's. */
        Assert.Equal(reading.ServerReadFailures, reading.InstanceReadFailures);
        Assert.Equal(0, counter.ReadFor("999").ServerReadFailures);

        /* The currency stamp and the named read — the two things a bare count cannot say. */
        Assert.Equal(new DateTime(2026, 9, 5, 8, 0, 0, DateTimeKind.Utc), reading.LastFailureAtUtc);
        Assert.False(string.IsNullOrWhiteSpace(reading.LastFailureRead));

        /* The finding names the read rather than restating the number. */
        var finding = AlertReadFailureCounter.FormatFinding(reading);
        Assert.NotNull(finding);
        Assert.Contains(reading.LastFailureRead!, finding, StringComparison.Ordinal);

        /* And every one of those swallowed reads recorded how long it ran. Not a value here — the reads
           fault immediately against a throwing adapter, so the assertion is only that the measurement
           EXISTS; the falsifier below is what shows it is a measurement. */
        Assert.NotNull(reading.LastFailureElapsedMs);
    }

    /// <summary>
    /// #3099: the elapsed the counter receives is a measurement OF THE READ, not a value in the slot.
    ///
    /// <para><b>Why a source scan is not enough, and this is the discriminating falsifier.</b>
    /// <c>AlertReadFailureSurfaceTests</c> proves from source that every counted site starts a
    /// <see cref="System.Diagnostics.Stopwatch"/> before its <c>try</c> and hands
    /// <c>ElapsedMilliseconds</c> to the counter and its log line. It cannot prove the number that arrives
    /// came from that clock — a site could measure and then record something else, and every structural
    /// check would still pass. So this drives the REAL engine over a read that takes a known minimum time
    /// and asserts the recorded figure reflects it.</para>
    ///
    /// <para>Asserted as a FLOOR with a tolerance, never a ceiling: a timing test with an upper bound is a
    /// flake on a loaded runner, and the failure mode this guards is a constant — almost certainly zero —
    /// so the floor is the whole claim. And the count is asserted at one, so the elapsed cannot belong to
    /// some other check that failed later in the pass.</para>
    /// </summary>
    [Fact]
    public async Task TheRecordedElapsed_MeasuresTheReadRatherThanBeingAConstant()
    {
        const int delayMs = 120;

        /* Only the forced-plan check is enabled, so exactly one read happens and exactly one fails —
           which is what makes the single elapsed unambiguously that read's. */
        var adapter = new ThrowingAdapter { ForcePlanDelay = TimeSpan.FromMilliseconds(delayMs) };
        var counter = new AlertReadFailureCounter();
        var h = new Harness { ReadFailures = counter };
        h.Settings.ForcePlanFailureEnabled = true;

        var engine = new AlertEngine(
            h.Settings, adapter, h.StateStore, h.Deliverer, _ => false,
            utcNow: () => h.Now, readFailures: counter);

        await engine.EvaluateServerAsync(Harness.Snapshot());

        var reading = counter.ReadFor(Key);

        Assert.Equal(1, reading.ServerReadFailures);
        Assert.Equal("forced-plan failures", reading.LastFailureRead);
        Assert.NotNull(reading.LastFailureElapsedMs);

        /* A generous tolerance under the delay, because Task.Delay may fire slightly early on a coarse
           timer and this test must not be the flaky one. Even so it is two orders of magnitude above the
           zero a constant would report. */
        Assert.True(
            reading.LastFailureElapsedMs >= delayMs - 30,
            $"a read that took at least {delayMs} ms recorded {reading.LastFailureElapsedMs} ms, which is "
            + "what a constant in the slot would look like");
    }

    [Fact]
    public async Task AHealthyPass_CountsItselfAndLeavesTheFailureCountAtZero()
    {
        /* The control, and the half that decides whether the counter can be read as reassurance: a pass over
           an adapter that answers normally must move the DENOMINATOR and nothing else. Without this, a
           counter wired to increment on every pass would look identical to a working one on the test above.

           The control also has to exercise the case worth worrying about — a pass that actually RAN its
           checks — so the same four checks are enabled here as in the failing pin, against the harness's
           own answering adapter rather than the throwing one. */
        var counter = new AlertReadFailureCounter();
        var h = new Harness { ReadFailures = counter };
        h.Settings.BlockingEnabled = true;
        h.Settings.DeadlockEnabled = true;
        h.Settings.DatabaseStateEnabled = true;
        h.Settings.ForcePlanFailureEnabled = true;
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());
        await engine.EvaluateServerAsync(Harness.Snapshot());

        var reading = counter.ReadFor(Key);
        Assert.Equal(2, reading.ServerAlertPasses);
        Assert.Equal(0, reading.ServerReadFailures);
        Assert.Equal(0, reading.InstanceReadFailures);
        Assert.Null(reading.LastFailureAtUtc);
        Assert.Null(reading.LastFailureRead);
        Assert.Null(reading.LastFailureElapsedMs);

        /* A clean reading carries no sentence at all, rather than a sentence saying it is clean — the
           #3017 discipline: a finding that always renders trains a reader to skip it. */
        Assert.Null(AlertReadFailureCounter.FormatFinding(reading));

        /* And the checks really did run against the adapter, so the zero above is a zero from a pass that
           looked rather than one that was gated off. */
        Assert.True(h.Adapter.ForcePlanFetches > 0, "the control pass performed no reads, so its zero proves nothing");
    }

    [Fact]
    public async Task TheMasterSwitchOffPass_IsNotInTheDenominator()
    {
        /* A pass that never looked at the store must not dilute the denominator — otherwise a fleet with
           alerts switched off accumulates passes forever and three failures over "50,000 passes" reads as
           negligible when the real denominator is three. */
        var counter = new AlertReadFailureCounter();
        var h = new Harness { ReadFailures = counter };
        h.Settings.AlertsEnabled = false;
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Equal(0, counter.ReadFor(Key).ServerAlertPasses);
    }

    /* ---------------- engine hygiene ---------------- */

    [Fact]
    public async Task AdapterFailure_SkipsThatCheck_WithoutDisturbingItsState()
    {
        /* Class-remarks adaptation (2): a failed blocking fetch must not run the gate against a
           fabricated zero count (which would reset the watermark and later re-fire). */
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        var engine = h.Build();

        h.Adapter.Blocking.Add(BlockingRow(55));
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);
        h.StateStore.SavedEdge.Clear();

        var throwingAdapter = new ThrowingAdapter();
        var engine2 = new AlertEngine(h.Settings, throwingAdapter, h.StateStore, h.Deliverer, _ => false, utcNow: () => h.Now);
        await engine2.EvaluateServerAsync(Harness.Snapshot());

        /* No watermark churn, no resolution, no delivery from the failed sweep. */
        Assert.Empty(h.StateStore.SavedEdge);
        Assert.Single(h.Deliverer.Outcomes);
    }

    private sealed class ThrowingAdapter : IAlertReadAdapter
    {
        public Task<List<BlockedProcessAlertRow>> GetRecentBlockedProcessReportsAsync(string serverKey, int hoursBack, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("store down");
        public IReadOnlyList<CollectorReads> GetCollectorReads(string serverKey, IReadOnlyList<string> collectors) =>
            throw new InvalidOperationException("store down");
        public Task<CurrentBlockingWaitResult?> GetCurrentBlockingWaitAsync(string serverKey, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("store down");
        public Task<List<DeadlockAlertRow>> GetRecentDeadlocksAsync(string serverKey, int hoursBack, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("store down");
        public Task<List<PoisonWaitAccumulation>> GetPoisonWaitAccumulationAsync(string serverKey, int windowMinutes, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("store down");
        public Task<AttentionWindow> GetAttentionWindowAsync(string serverKey, int lookbackMinutes, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("store down");
        public Task<AttentionBaseline?> GetAttentionBaselineAsync(string serverKey, DateTime nowUtc, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("store down");
        
        public Task<IReadOnlyList<RunnableQueueSample>> GetRunnableQueueSamplesAsync(string serverKey, int lookbackMinutes, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("store down");
        public Task<LongRunningQueryReadResult> GetLongRunningQueriesAsync(string serverKey, int thresholdMinutes, int maxResults, bool excludeSpServerDiagnostics, bool excludeWaitFor, bool excludeBackups, bool excludeMiscWaits, bool excludeCdc, IReadOnlyList<string> excludedDatabases, LongRunningQueryExclusions exclusions, bool orderByCpu = false, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("store down");
        public Task<LongRunningQueryLastCaptures> GetLongRunningQueryLastCapturesAsync(
            string serverKey, DateTime openSince, DateTime now, int thresholdMinutes,
            bool excludeSpServerDiagnostics, bool excludeWaitFor, bool excludeBackups, bool excludeMiscWaits, bool excludeCdc,
            IReadOnlyList<string> excludedDatabases, LongRunningQueryExclusions exclusions, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("store down");
        public Task<List<VolumeFreeSpaceInfo>> GetVolumeFreeSpaceAsync(string serverKey, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("store down");

        /* #2349: empty on purpose. These tests exercise other alerts, and a fabricated file would
           make the file-growth gate fire inside an unrelated scenario. */
        public Task<List<DatabaseFileGrowthInfo>> GetDatabaseFileGrowthAsync(
            string serverKey, int lookbackMinutes, CancellationToken cancellationToken = default) =>
            Task.FromResult(new List<DatabaseFileGrowthInfo>());
        public Task<TempDbSpaceInfo?> GetTempDbSpaceAsync(string serverKey, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("store down");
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
            throw new InvalidOperationException("store down");
        public Task<AnomalousJobsResult> GetAnomalousJobsAsync(string serverKey, int multiplier, int maxMinutes = 0, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("store down");
        public Task<List<DatabaseStateInfo>?> GetDatabaseStatesAsync(string serverKey, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("store down");

        /// <summary>
        /// How long this ONE read spends before it faults. Exists so a test can prove the elapsed reaching
        /// the counter is a measurement of the read rather than a value in the slot: a source scan can show
        /// a clock is started before the try and read in the catch, and cannot show that the number the
        /// counter receives came from it.
        /// </summary>
        public TimeSpan ForcePlanDelay { get; set; } = TimeSpan.Zero;

        public async Task<List<ForcePlanFailureInfo>> GetForcePlanFailuresAsync(string serverKey, CancellationToken cancellationToken = default)
        {
            if (ForcePlanDelay > TimeSpan.Zero)
            {
                await Task.Delay(ForcePlanDelay, cancellationToken);
            }

            throw new InvalidOperationException("store down");
        }
    }

    [Fact]
    public async Task StatePerServer_IsIndependent()
    {
        /* All engine state dictionaries key on serverKey — one server's cooldown or watermark
           never gates another's (Lite: per-key dicts, MainWindow.xaml.cs:56-104). */
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        var engine = h.Build();

        /* #3282: CpuBreachSamples distinct samples per server, since High CPU no longer fires on one. */
        for (var i = 1; i <= AlertEngine.SqlCpuBreachSamples; i++)
        {
            var at = Harness.SampleBase.AddMinutes(i);
            await engine.EvaluateServerAsync(new AlertServerSnapshot("101", "SRV-A", true, 70, 90, false, false, at));
            await engine.EvaluateServerAsync(new AlertServerSnapshot("202", "SRV-B", true, 70, 90, false, false, at));
        }

        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Equal(new[] { "101", "202" }, h.Deliverer.Outcomes.Select(o => o.ServerKey).ToArray());
    }

    /* ---------------- severe errors (#8890) ---------------- */

    private static SevereErrorEventInfo SevereError(Harness h, int number = 824, int severity = 24, int eventAgeMinutes = 6, int collectedAgeMinutes = 4,
        string database = "Sales", string message = "SQL Server detected a logical consistency-based I/O error") =>
        new(h.Now.AddMinutes(-eventAgeMinutes), number, severity, 2, message, database, h.Now.AddMinutes(-collectedAgeMinutes));

    [Fact]
    public async Task SevereError_SwitchedOff_DoesNotRead()
    {
        var h = new Harness();
        h.Adapter.SevereErrors.Add(SevereError(h));

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        Assert.Equal(0, h.Adapter.SevereErrorReads);
        Assert.DoesNotContain(h.Deliverer.Outcomes, o => o.MetricName == AlertEngine.SevereErrorMetric);
    }

    [Fact]
    public async Task SevereError_Error824_FiresCritical_OnceForTheSameEvent()
    {
        var h = new Harness();
        h.Settings.SevereErrorEnabled = true;
        h.Adapter.SevereErrors.Add(SevereError(h));
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());
        await engine.EvaluateServerAsync(Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == AlertEngine.SevereErrorMetric);
        Assert.Equal(AlertSeverityLevel.Critical, fired.Severity);
        Assert.Contains("824", fired.CurrentValue, StringComparison.Ordinal);
        Assert.Contains("Sales", fired.DetailText, StringComparison.Ordinal);
        Assert.Contains("logical consistency", fired.DetailText, StringComparison.Ordinal);
        Assert.Equal(h.Now.AddMinutes(-AlertEngine.SevereErrorLookbackMinutes), h.Adapter.LastSevereErrorSince);
    }

    /// <summary>#13544: two error numbers in one check are two alerts, so each has its own cooldown and PagerDuty key.</summary>
    [Fact]
    public async Task SevereError_TwoNumbersInOneCheck_CarryTheirOwnKeys()
    {
        var h = new Harness();
        h.Settings.SevereErrorEnabled = true;
        h.Adapter.SevereErrors.Add(SevereError(h, number: 824));
        h.Adapter.SevereErrors.Add(SevereError(h, number: 9001));

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        var keys = h.Deliverer.Outcomes.Select(o => WebhookAlertService.DerivePagerDutyDedupKey(o.ServerKey, o.MetricName, o.Context)).ToList();
        Assert.Equal(2, keys.Count);
        Assert.Equal(2, keys.Distinct().Count());
    }

    [Fact]
    public async Task SevereError_Severity20_FiresWarning()
    {
        var h = new Harness();
        h.Settings.SevereErrorEnabled = true;
        h.Adapter.SevereErrors.Add(SevereError(h, number: 17066, severity: 20, database: ""));

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == AlertEngine.SevereErrorMetric);
        Assert.Equal(AlertSeverityLevel.Warning, fired.Severity);
    }

    [Fact]
    public async Task SevereError_ABurstOfOneNumber_IsOneMessageWithTheCount()
    {
        var h = new Harness();
        h.Settings.SevereErrorEnabled = true;
        h.Adapter.SevereErrors.Add(SevereError(h, eventAgeMinutes: 8));
        h.Adapter.SevereErrors.Add(SevereError(h, eventAgeMinutes: 7));
        h.Adapter.SevereErrors.Add(SevereError(h, eventAgeMinutes: 6));
        h.Adapter.SevereErrors.Add(SevereError(h, number: 823, eventAgeMinutes: 6));

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        var fired = h.Deliverer.Outcomes.Where(o => o.MetricName == AlertEngine.SevereErrorMetric).ToList();
        Assert.Equal(2, fired.Count);
        var burst = Assert.Single(fired, o => o.CurrentValue.Contains("824", StringComparison.Ordinal));
        Assert.Equal(3d, burst.NumericCurrentValue);
    }

    [Fact]
    public async Task SevereError_ANewErrorOfTheSameNumber_InsideTheCooldown_IsNotSentAgain_ButAfterItIs()
    {
        var h = new Harness();
        h.Settings.SevereErrorEnabled = true;
        h.Settings.CooldownMinutes = 15;
        h.Adapter.SevereErrors.Add(SevereError(h));
        var engine = h.Build();
        await engine.EvaluateServerAsync(Harness.Snapshot());

        h.Now = h.Now.AddMinutes(5);
        h.Adapter.SevereErrors.Add(SevereError(h, eventAgeMinutes: 2, collectedAgeMinutes: 1));
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == AlertEngine.SevereErrorMetric);

        h.Now = h.Now.AddMinutes(15);
        h.Adapter.SevereErrors.Add(SevereError(h, eventAgeMinutes: 2, collectedAgeMinutes: 1, database: "Billing"));
        await engine.EvaluateServerAsync(Harness.Snapshot());
        var fired = h.Deliverer.Outcomes.Where(o => o.MetricName == AlertEngine.SevereErrorMetric).ToList();
        Assert.Equal(2, fired.Count);

        /* The second message carries the error held inside the cooldown too, and both databases. */
        Assert.Equal(2d, fired[1].NumericCurrentValue);
        Assert.Contains("Sales, Billing", fired[1].DetailText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task SevereError_AnErrorHeldInTheCooldown_GoesOutWhenItEnds_WithNoNewerError()
    {
        var h = new Harness();
        h.Settings.SevereErrorEnabled = true;
        h.Settings.CooldownMinutes = 15;
        h.Adapter.SevereErrors.Add(SevereError(h));
        var engine = h.Build();
        await engine.EvaluateServerAsync(Harness.Snapshot());

        /* An 824 in another database inside the cooldown: held, not sent. */
        h.Now = h.Now.AddMinutes(5);
        h.Adapter.SevereErrors.Add(SevereError(h, eventAgeMinutes: 2, collectedAgeMinutes: 1, database: "Billing"));
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == AlertEngine.SevereErrorMetric);

        /* The cooldown ends and nothing new arrived: the held error goes out on its own, once. */
        h.Now = h.Now.AddMinutes(15);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        await engine.EvaluateServerAsync(Harness.Snapshot());
        var fired = h.Deliverer.Outcomes.Where(o => o.MetricName == AlertEngine.SevereErrorMetric).ToList();
        Assert.Equal(2, fired.Count);
        Assert.Equal(1d, fired[1].NumericCurrentValue);
        Assert.Contains("Billing", fired[1].DetailText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task SevereError_AnErrorOfTheSameSecond_StoredByALaterCollectorRun_StillFires()
    {
        var h = new Harness();
        h.Settings.SevereErrorEnabled = true;
        var second = h.Now.AddMinutes(-6);
        h.Adapter.SevereErrors.Add(new SevereErrorEventInfo(second.AddMilliseconds(200), 824, 24, 2, "first", "Sales", h.Now.AddMinutes(-4)));
        var engine = h.Build();
        await engine.EvaluateServerAsync(Harness.Snapshot());

        /* The next collector run stores another error of the same second (its cutoff is the exact time of the first). */
        h.Now = h.Now.AddMinutes(5);
        h.Adapter.SevereErrors.Add(new SevereErrorEventInfo(second.AddMilliseconds(700), 9001, 21, 1, "second", "Sales", h.Now.AddMinutes(-1)));
        await engine.EvaluateServerAsync(Harness.Snapshot());

        var fired = h.Deliverer.Outcomes.Where(o => o.MetricName == AlertEngine.SevereErrorMetric).ToList();
        Assert.Equal(2, fired.Count);
        Assert.Contains("9001", fired[1].CurrentValue, StringComparison.Ordinal);
    }

    [Fact]
    public async Task SevereError_AfterAHostRestart_DoesNotFireTheSameErrorAgain()
    {
        var h = new Harness();
        h.Settings.SevereErrorEnabled = true;
        h.Adapter.SevereErrors.Add(SevereError(h));
        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        /* A new engine, the same state store: what a host restart leaves. */
        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == AlertEngine.SevereErrorMetric);
    }

    /* The default trace's own watermark row. The name is stored in the field, so the test spells it out. */
    private const string TraceFiredMetric = "Severe Error fired newest trace";

    private static SevereErrorEventInfo TraceError(DateTime collectedAt, int number = 50000) =>
        new(collectedAt.AddMinutes(-1), number, 19, 1, "sev 19 from master", "master", collectedAt, SevereErrorSources.DefaultTrace);

    [Fact]
    public async Task SevereError_ATraceErrorStoredBeforeAnAlreadyJudgedSystemHealthError_StillFires()
    {
        var h = new Harness();
        h.Settings.SevereErrorEnabled = true;
        h.Adapter.SevereErrors.Add(SevereError(h, collectedAgeMinutes: 1));
        var engine = h.Build();
        await engine.EvaluateServerAsync(Harness.Snapshot());

        /* The trace collector stored its row 3 seconds before the judged error, and its write is first visible to the next pass. */
        h.Adapter.SevereErrors.Add(TraceError(h.Now.AddMinutes(-1).AddSeconds(-3)));
        h.Now = h.Now.AddMinutes(1);
        await engine.EvaluateServerAsync(Harness.Snapshot());

        var fired = h.Deliverer.Outcomes.Where(o => o.MetricName == AlertEngine.SevereErrorMetric).ToList();
        Assert.Equal(2, fired.Count);
        Assert.Contains("50000", fired[1].CurrentValue, StringComparison.Ordinal);
        Assert.Equal(AlertSeverityLevel.Warning, fired[1].Severity);
    }

    [Fact]
    public async Task SevereError_WhenOneSourceCannotBeRead_TheOthersErrorFires_AndTheUnreadOneFiresLater()
    {
        var h = new Harness();
        h.Settings.SevereErrorEnabled = true;
        h.Adapter.SevereErrors.Add(SevereError(h, collectedAgeMinutes: 1));
        h.Adapter.SevereErrors.Add(TraceError(h.Now.AddMinutes(-2)));
        h.Adapter.ThrowOnSevereTraceErrors = true;
        var engine = h.Build();
        await engine.EvaluateServerAsync(Harness.Snapshot());

        var first = Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == AlertEngine.SevereErrorMetric);
        Assert.DoesNotContain("50000", first.CurrentValue, StringComparison.Ordinal);

        h.Adapter.ThrowOnSevereTraceErrors = false;
        h.Now = h.Now.AddMinutes(1);
        await engine.EvaluateServerAsync(Harness.Snapshot());

        var fired = h.Deliverer.Outcomes.Where(o => o.MetricName == AlertEngine.SevereErrorMetric).ToList();
        Assert.Equal(2, fired.Count);
        Assert.Contains("50000", fired[1].CurrentValue, StringComparison.Ordinal);
    }

    [Fact]
    public async Task SevereError_AfterAHostRestart_NeitherSourceFiresAgain()
    {
        var h = new Harness();
        h.Settings.SevereErrorEnabled = true;
        h.Adapter.SevereErrors.Add(SevereError(h, collectedAgeMinutes: 1));
        h.Adapter.SevereErrors.Add(TraceError(h.Now.AddMinutes(-4)));
        await h.Build().EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count(o => o.MetricName == AlertEngine.SevereErrorMetric));

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        Assert.Equal(2, h.Deliverer.Outcomes.Count(o => o.MetricName == AlertEngine.SevereErrorMetric));
    }

    [Fact]
    public async Task SevereError_OneNumberFromBothSources_IsOneMessage_AndAFailedSendKeepsEachSourcesMarkBelowItsOwnError()
    {
        var h = new Harness();
        h.Settings.SevereErrorEnabled = true;
        h.Deliverer.Report = _ => FailedByEmail();
        h.Adapter.SevereErrors.Add(SevereError(h, number: 50000, severity: 20, collectedAgeMinutes: 1));
        h.Adapter.SevereErrors.Add(TraceError(h.Now.AddMinutes(-4)));
        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == AlertEngine.SevereErrorMetric);
        var systemHealthMark = h.StateStore.SavedEdge.Last(s => s.Metric == AlertEngine.SevereErrorFiredMetric).Watermark;
        var traceMark = h.StateStore.SavedEdge.Last(s => s.Metric == TraceFiredMetric).Watermark;
        Assert.Equal(180, systemHealthMark - traceMark);

        /* A restart before the retry reads both errors again, and the delivered message ends it for both. */
        h.Deliverer.Report = _ => DeliveredByWebhook();
        await h.Build().EvaluateServerAsync(Harness.Snapshot());
        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        var fired = h.Deliverer.Outcomes.Where(o => o.MetricName == AlertEngine.SevereErrorMetric).ToList();
        Assert.Equal(2, fired.Count);
        Assert.Equal(2, fired[1].NumericCurrentValue);
    }

    [Fact]
    public async Task SevereError_Suppressed_OrAzureSqlDatabase_DoesNotRead()
    {
        var h = new Harness();
        h.Settings.SevereErrorEnabled = true;
        h.Adapter.SevereErrors.Add(SevereError(h));
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot(suppressed: true));
        await engine.EvaluateServerAsync(Harness.Snapshot(isAzureSqlDb: true));

        Assert.Equal(0, h.Adapter.SevereErrorReads);
        Assert.DoesNotContain(h.Deliverer.Outcomes, o => o.MetricName == AlertEngine.SevereErrorMetric);
    }

    [Fact]
    public async Task SevereError_EveryChannelFailed_KeepsTheErrorsHeld_AndTheRetrySendsTheSameOnes_OnceDelivered_NoMore()
    {
        var h = new Harness();
        h.Settings.SevereErrorEnabled = true;
        h.Settings.CooldownMinutes = 15;
        h.Deliverer.Report = _ => FailedByEmail();
        h.Adapter.SevereErrors.Add(SevereError(h));
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == AlertEngine.SevereErrorMetric);

        /* #10179: nothing reached an operator, so the retry delay (a minute), not the 15 minute cooldown, gates the next send. */
        h.Now = h.Now.AddSeconds(30);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == AlertEngine.SevereErrorMetric);

        h.Now = h.Now.AddSeconds(31);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        var fired = h.Deliverer.Outcomes.Where(o => o.MetricName == AlertEngine.SevereErrorMetric).ToList();
        Assert.Equal(2, fired.Count);
        Assert.Equal(1d, fired[1].NumericCurrentValue);
        Assert.Contains("Sales", fired[1].DetailText, StringComparison.Ordinal);

        /* Delivery works again: the same error goes out once, and then it is spent for this process and for a restart. */
        h.Deliverer.Report = _ => DeliveredByWebhook();
        h.Now = h.Now.AddSeconds(121);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        fired = h.Deliverer.Outcomes.Where(o => o.MetricName == AlertEngine.SevereErrorMetric).ToList();
        Assert.Equal(3, fired.Count);
        Assert.Equal(1d, fired[2].NumericCurrentValue);

        h.Now = h.Now.AddMinutes(16);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        await h.Build().EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(3, h.Deliverer.Outcomes.Count(o => o.MetricName == AlertEngine.SevereErrorMetric));
    }

    [Fact]
    public async Task SevereError_EveryChannelFailed_AHostRestartBeforeTheRetry_StillAnnouncesTheError()
    {
        var h = new Harness();
        h.Settings.SevereErrorEnabled = true;
        h.Deliverer.Report = _ => FailedByWebhook();
        h.Adapter.SevereErrors.Add(SevereError(h));
        await h.Build().EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == AlertEngine.SevereErrorMetric);

        /* A new engine on the same state store: the saved mark is not past the error that was never sent. */
        h.Now = h.Now.AddMinutes(1);
        await h.Build().EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count(o => o.MetricName == AlertEngine.SevereErrorMetric));
    }

    [Fact]
    public async Task SevereError_AnErrorHeldInTheCooldown_ThenItsSendFailsOnAQuietPass_AHostRestartStillAnnouncesIt()
    {
        var h = new Harness();
        h.Settings.SevereErrorEnabled = true;
        h.Settings.CooldownMinutes = 15;
        h.Adapter.SevereErrors.Add(SevereError(h));
        var engine = h.Build();
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == AlertEngine.SevereErrorMetric);

        /* #10179: a second 824 inside the cooldown is held, and that pass is the one that saved the mark past it before the fix. */
        h.Now = h.Now.AddMinutes(5);
        h.Adapter.SevereErrors.Add(SevereError(h, eventAgeMinutes: 2, collectedAgeMinutes: 1, database: "Billing"));
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == AlertEngine.SevereErrorMetric);

        /* The cooldown ends, nothing new arrived, and the deferred send reaches no channel. */
        h.Deliverer.Report = _ => FailedByEmail();
        h.Now = h.Now.AddMinutes(15);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count(o => o.MetricName == AlertEngine.SevereErrorMetric));

        /* A host restart before the retry: the held error is read again and announced. */
        h.Deliverer.Report = _ => DeliveredByWebhook();
        h.Now = h.Now.AddMinutes(1);
        await h.Build().EvaluateServerAsync(Harness.Snapshot());
        var fired = h.Deliverer.Outcomes.Where(o => o.MetricName == AlertEngine.SevereErrorMetric).ToList();
        Assert.Equal(3, fired.Count);
        Assert.Equal(1d, fired[2].NumericCurrentValue);
        Assert.Contains("Billing", fired[2].DetailText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task SevereError_AnErrorHeldInTheCooldown_AHostRestartBeforeAnySend_StillAnnouncesIt()
    {
        var h = new Harness();
        h.Settings.SevereErrorEnabled = true;
        h.Settings.CooldownMinutes = 15;
        h.Adapter.SevereErrors.Add(SevereError(h));
        var engine = h.Build();
        await engine.EvaluateServerAsync(Harness.Snapshot());

        h.Now = h.Now.AddMinutes(5);
        h.Adapter.SevereErrors.Add(SevereError(h, eventAgeMinutes: 2, collectedAgeMinutes: 1, database: "Billing"));
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == AlertEngine.SevereErrorMetric);

        /* The first engine held the 824 for the cooldown. A new engine has no cooldown in memory, and the saved mark is below the held error: it goes out at once. */
        h.Now = h.Now.AddMinutes(1);
        await h.Build().EvaluateServerAsync(Harness.Snapshot());
        var fired = h.Deliverer.Outcomes.Where(o => o.MetricName == AlertEngine.SevereErrorMetric).ToList();
        Assert.Equal(2, fired.Count);
        Assert.Contains("Billing", fired[1].DetailText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task SevereError_ErrorsDroppedByAnOffPass_AreNotAnnouncedAfterAHostRestart()
    {
        var h = new Harness();
        h.Settings.SevereErrorEnabled = true;
        h.Settings.CooldownMinutes = 15;
        h.Adapter.SevereErrors.Add(SevereError(h));
        var engine = h.Build();
        await engine.EvaluateServerAsync(Harness.Snapshot());

        h.Now = h.Now.AddMinutes(5);
        h.Adapter.SevereErrors.Add(SevereError(h, eventAgeMinutes: 2, collectedAgeMinutes: 1, database: "Billing"));
        await engine.EvaluateServerAsync(Harness.Snapshot());

        /* The alert is off for a pass, which drops the held error. A restart then must not read it again once the alert is back on. */
        h.Settings.SevereErrorEnabled = false;
        h.Now = h.Now.AddMinutes(1);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        h.Settings.SevereErrorEnabled = true;
        h.Now = h.Now.AddMinutes(1);
        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == AlertEngine.SevereErrorMetric);
    }

    [Fact]
    public async Task SevereError_AQuietPass_AfterTheMarkIsSaved_WritesNothing()
    {
        var h = new Harness();
        h.Settings.SevereErrorEnabled = true;
        h.Adapter.SevereErrors.Add(SevereError(h));
        var engine = h.Build();
        await engine.EvaluateServerAsync(Harness.Snapshot());
        var saves = h.StateStore.SavedEdge.Count(s => s.Metric == AlertEngine.SevereErrorFiredMetric);
        Assert.Equal(1, saves);

        h.Now = h.Now.AddMinutes(1);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        h.Now = h.Now.AddMinutes(1);
        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Equal(saves, h.StateStore.SavedEdge.Count(s => s.Metric == AlertEngine.SevereErrorFiredMetric));
    }

    [Fact]
    public async Task SevereError_OneNumberFailedAndAnotherDelivered_OnlyTheFailedOneIsSentAgain()
    {
        var h = new Harness();
        h.Settings.SevereErrorEnabled = true;
        h.Deliverer.Report = o => o.CurrentValue.Contains("824", StringComparison.Ordinal) ? FailedByEmail() : DeliveredByWebhook();
        h.Adapter.SevereErrors.Add(SevereError(h));
        h.Adapter.SevereErrors.Add(SevereError(h, number: 823));
        var engine = h.Build();
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count(o => o.MetricName == AlertEngine.SevereErrorMetric));

        h.Deliverer.Report = _ => DeliveredByWebhook();
        h.Now = h.Now.AddSeconds(61);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        var fired = h.Deliverer.Outcomes.Where(o => o.MetricName == AlertEngine.SevereErrorMetric).ToList();
        Assert.Equal(3, fired.Count);
        Assert.Contains("824", fired[2].CurrentValue, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SevereError_ErrorsHeldInTheCooldown_AreDropped_WhenTheAlertIsOffOrTheServerSuppressed(bool suppressed)
    {
        var h = new Harness();
        h.Settings.SevereErrorEnabled = true;
        h.Settings.CooldownMinutes = 15;
        h.Adapter.SevereErrors.Add(SevereError(h));
        var engine = h.Build();
        await engine.EvaluateServerAsync(Harness.Snapshot());

        /* An 824 in another database inside the cooldown is held. */
        h.Now = h.Now.AddMinutes(5);
        h.Adapter.SevereErrors.Add(SevereError(h, eventAgeMinutes: 2, collectedAgeMinutes: 1, database: "Billing"));
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == AlertEngine.SevereErrorMetric);

        /* The alert goes off (or the server is suppressed) for a while, then comes back after the cooldown: the held error is not announced late. */
        h.Settings.SevereErrorEnabled = suppressed;
        h.Now = h.Now.AddMinutes(20);
        await engine.EvaluateServerAsync(Harness.Snapshot(suppressed: suppressed));
        h.Settings.SevereErrorEnabled = true;
        h.Now = h.Now.AddMinutes(20);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == AlertEngine.SevereErrorMetric);
    }

    [Fact]
    public async Task SevereError_AFailedRead_FiresNothing_AndTheNextPassJudgesTheSameError()
    {
        var h = new Harness();
        h.Settings.SevereErrorEnabled = true;
        h.Adapter.SevereErrors.Add(SevereError(h));
        h.Adapter.ThrowOnSevereErrors = true;
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.DoesNotContain(h.Deliverer.Outcomes, o => o.MetricName == AlertEngine.SevereErrorMetric);

        h.Adapter.ThrowOnSevereErrors = false;
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == AlertEngine.SevereErrorMetric);
    }

    [Fact]
    public void SevereErrorRule_PagesOnSeverity20OrHigher_AndOn823And824()
    {
        static SevereErrorRecord Record(int number, int severity) =>
            new() { EventTime = new DateTime(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc), ErrorNumber = number, Severity = severity };

        Assert.True(SevereErrorAlertRule.Qualifies(Record(824, 24)));
        Assert.True(SevereErrorAlertRule.Qualifies(Record(823, 24)));
        Assert.True(SevereErrorAlertRule.Qualifies(Record(17066, 20)));
        Assert.False(SevereErrorAlertRule.Qualifies(Record(1205, 19)));
        Assert.False(SevereErrorAlertRule.Qualifies(Record(208, 16)));
        Assert.True(SevereErrorAlertRule.IsCritical(824, 24));
        Assert.True(SevereErrorAlertRule.IsCritical(9001, 22));
        Assert.False(SevereErrorAlertRule.IsCritical(17066, 20));
    }

    [Fact]
    public void SevereErrorRule_KeepsEachStoredEventOnce()
    {
        const string Xml = """
<event name="error_reported" package="sqlserver" timestamp="2026-07-01T11:54:00.000Z">
  <data name="error_number"><value>824</value></data>
  <data name="severity"><value>24</value></data>
  <data name="state"><value>2</value></data>
  <data name="message"><value>SQL Server detected a logical consistency-based I/O error</value></data>
  <action name="database_id" package="sqlserver"><value>7</value></action>
</event>
""";
        var first = new DateTime(2026, 7, 1, 11, 55, 0);
        var stored = new[] { (Xml, first.AddMinutes(5)), (Xml, first) };

        var errors = SevereErrorAlertRule.FromStoredEvents(stored, (id, _) => id == 7 ? "Sales" : "");

        var error = Assert.Single(errors);
        Assert.Equal(824, error.ErrorNumber);
        Assert.Equal(24, error.Severity);
        Assert.Equal("Sales", error.DatabaseName);
        Assert.Equal(first, error.CollectedAtUtc);
        Assert.Equal(DateTimeKind.Utc, error.EventTimeUtc.Kind);
    }

    /* ---------------- database state (baseline deviation) ---------------- */

    /* ---------------- instance restart and memory dumps (#8884) ---------------- */

    private static readonly DateTime EventStart = new(2026, 11, 1, 6, 0, 0);
    private static readonly DateTime EventRestart = new(2026, 7, 1, 11, 58, 0);
    private static readonly DateTime EventDump = new(2026, 7, 1, 11, 57, 0, DateTimeKind.Utc);

    private static InstanceRestartInfo Restart(Harness h, int ageMinutes = 1, DateTime? newStart = null) =>
        new(EventStart, newStart ?? EventRestart, h.Now.AddMinutes(-ageMinutes));

    private static MemoryDumpInfo Dumps(Harness h, long total = 3, long recent = 1, int ageMinutes = 1, DateTime? newest = null) =>
        new(newest ?? EventDump, total, recent, 1, h.Now.AddMinutes(-ageMinutes));

    [Fact]
    public async Task InstanceRestarted_RestartRecord_FiresOnce_NamingBothStartTimes()
    {
        var h = new Harness();
        h.Adapter.InstanceEvents = new InstanceEventInfo(Restart(h), null);
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());
        await engine.EvaluateServerAsync(Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Instance Restarted");
        Assert.Equal(AlertSeverityLevel.Warning, fired.Severity);
        /* #9583: stores the 0 sentinel, not the 2026 the text scan read out of the start time, and the grids show a dash for it. */
        Assert.Equal(0d, AlertValueParser.ResolveStoredValue(fired.NumericCurrentValue, fired.CurrentValue));
        Assert.Equal(0d, AlertValueParser.ResolveStoredValue(fired.NumericThresholdValue, fired.ThresholdValue));
        Assert.True(AlertMetricClassifier.IsStateOnly(fired.MetricName));
        Assert.False(AlertMetricClassifier.IsResolution(fired.MetricName));
        Assert.Contains("2026-11-01 06:00:00", fired.DetailText, StringComparison.Ordinal);
        Assert.Contains("2026-07-01 11:58:00", fired.DetailText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task InstanceRestarted_NoRestartRecord_FiresNothing()
    {
        /* The first observation, a failover, a rename and a steady server all reach the engine as "the store holds no restart". */
        var h = new Harness();
        h.Adapter.InstanceEvents = new InstanceEventInfo(null, null);

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        Assert.DoesNotContain(h.Deliverer.Outcomes, o => o.MetricName is "Instance Restarted" or "Memory Dumps");
    }

    [Fact]
    public async Task InstanceRestarted_OldRecord_FiresNothing()
    {
        var h = new Harness();
        h.Adapter.InstanceEvents = new InstanceEventInfo(Restart(h, ageMinutes: AlertEngine.InstanceEventFreshMinutes + 1), null);

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        Assert.DoesNotContain(h.Deliverer.Outcomes, o => o.MetricName == "Instance Restarted");
    }

    [Fact]
    public async Task InstanceRestarted_AfterAHostRestart_DoesNotFireTheSameStartTimeAgain()
    {
        var h = new Harness();
        h.Adapter.InstanceEvents = new InstanceEventInfo(Restart(h), null);
        await h.Build().EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Instance Restarted");

        /* A new engine, the same state store: what a host restart leaves. */
        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Instance Restarted");
    }

    [Fact]
    public async Task InstanceRestarted_ALaterRestart_FiresAgain()
    {
        var h = new Harness();
        h.Adapter.InstanceEvents = new InstanceEventInfo(Restart(h), null);
        var engine = h.Build();
        await engine.EvaluateServerAsync(Harness.Snapshot());

        h.Now = h.Now.AddMinutes(10);
        h.Adapter.InstanceEvents = new InstanceEventInfo(Restart(h, newStart: EventRestart.AddMinutes(9)), null);
        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Equal(2, h.Deliverer.Outcomes.Count(o => o.MetricName == "Instance Restarted"));
    }

    [Fact]
    public async Task MemoryDumps_Rise_FiresWarning_NamingCountNewestAndRecent()
    {
        var h = new Harness();
        h.Adapter.InstanceEvents = new InstanceEventInfo(null, Dumps(h, total: 3, recent: 1));
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());
        await engine.EvaluateServerAsync(Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Memory Dumps");
        Assert.Equal(AlertSeverityLevel.Warning, fired.Severity);
        Assert.Contains("2026-07-01 11:57:00", fired.DetailText, StringComparison.Ordinal);
        Assert.Contains("3 dumps", fired.CurrentValue, StringComparison.Ordinal);
        Assert.Contains("1 in the last 10 minutes", fired.CurrentValue, StringComparison.Ordinal);
    }

    [Fact]
    public async Task MemoryDumps_ThreeInTenMinutes_FiresCritical()
    {
        var h = new Harness();
        h.Adapter.InstanceEvents = new InstanceEventInfo(null, Dumps(h, total: 5, recent: AlertEngine.MemoryDumpBurstCount));

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Memory Dumps");
        Assert.Equal(AlertSeverityLevel.Critical, fired.Severity);
    }

    [Fact]
    public async Task MemoryDumps_OldRecord_FiresNothing()
    {
        var h = new Harness();
        h.Adapter.InstanceEvents = new InstanceEventInfo(null, Dumps(h, ageMinutes: AlertEngine.InstanceEventFreshMinutes + 1));

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        Assert.DoesNotContain(h.Deliverer.Outcomes, o => o.MetricName == "Memory Dumps");
    }

    [Fact]
    public async Task MemoryDumps_AfterAHostRestart_DoesNotFireTheSameDumpAgain_ButANewerOneFires()
    {
        var h = new Harness();
        h.Adapter.InstanceEvents = new InstanceEventInfo(null, Dumps(h));
        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        var restarted = h.Build();
        await restarted.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Memory Dumps");

        h.Adapter.InstanceEvents = new InstanceEventInfo(null, Dumps(h, newest: EventDump.AddMinutes(1)));
        await restarted.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count(o => o.MetricName == "Memory Dumps"));
    }

    [Fact]
    public async Task InstanceEvents_SwitchedOff_FireNothing()
    {
        var h = new Harness();
        h.Settings.InstanceRestartedEnabled = false;
        h.Settings.MemoryDumpsEnabled = false;
        h.Adapter.InstanceEvents = new InstanceEventInfo(Restart(h), Dumps(h));

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        Assert.DoesNotContain(h.Deliverer.Outcomes, o => o.MetricName is "Instance Restarted" or "Memory Dumps");
    }

    [Fact]
    public void MemoryDumpBurstWindow_IsTheCollectorsRecentWindow()
    {
        Assert.Equal(PerformanceMonitor.Collectors.InstanceEvents.RecentWindowMinutes, AlertEngine.MemoryDumpBurstMinutes);
    }

    [Fact]
    public async Task ForcePlanFailure_Disabled_DoesNotFetch()
    {
        var h = new Harness();
        h.Settings.ForcePlanFailureEnabled = false;
        h.Adapter.ForcePlanFailures.Add(new ForcePlanFailureInfo { DatabaseName = "Sales", QueryId = 11, PlanId = 22, ForcingType = "MANUAL", FailureReason = "NO_INDEX", FailureDelta = 3, TotalFailures = 3 });
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());

        /* The gate must skip the READ, not just the fire — a disabled alert should cost nothing. */
        Assert.Equal(0, h.Adapter.ForcePlanFetches);
        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task ForcePlanFailure_FiresPerPlan_CarryingReasonForcingTypeAndDelta()
    {
        /* Two plans in the SAME database are two independent conditions — if the alert keyed per server or
           per database, the second would be swallowed by the first's cooldown and an operator would never
           learn about it. */
        var h = new Harness();
        h.Settings.ForcePlanFailureEnabled = true;
        h.Adapter.ForcePlanFailures.Add(new ForcePlanFailureInfo { DatabaseName = "Sales", QueryId = 11, PlanId = 22, ForcingType = "MANUAL", FailureReason = "NO_INDEX", FailureDelta = 4, TotalFailures = 9 });
        h.Adapter.ForcePlanFailures.Add(new ForcePlanFailureInfo { DatabaseName = "Sales", QueryId = 33, PlanId = 44, ForcingType = "AUTO", FailureReason = "NO_PLAN", FailureDelta = 1, TotalFailures = 1 });
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.All(h.Deliverer.Outcomes, o => Assert.Equal("Forced Plan Failing", o.MetricName));
        /* Warning for every rise — no Critical tier exists yet, on purpose (ForcePlanTokens). */
        Assert.All(h.Deliverer.Outcomes, o => Assert.Equal(PerformanceMonitor.Notifications.AlertSeverityLevel.Warning, o.Severity));

        var manual = h.Deliverer.Outcomes.Single(o => o.CurrentValue.Contains("plan 22"));
        Assert.Contains("NO INDEX", manual.DetailText, StringComparison.Ordinal);
        Assert.Contains("MANUAL", manual.DetailText, StringComparison.Ordinal);
        /* The delta, not the total, is what says 'happening now'. */
        Assert.Contains("4", manual.DetailText, StringComparison.Ordinal);

        var auto = h.Deliverer.Outcomes.Single(o => o.CurrentValue.Contains("plan 44"));
        Assert.Contains("AUTO", auto.DetailText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ForcePlanFailure_CooldownSuppressesSecondFire_ThenResolvesWhenTheCounterStops()
    {
        var h = new Harness();
        h.Settings.ForcePlanFailureEnabled = true;
        h.Adapter.ForcePlanFailures.Add(new ForcePlanFailureInfo { DatabaseName = "Sales", QueryId = 11, PlanId = 22, ForcingType = "MANUAL", FailureReason = "NO_INDEX", FailureDelta = 2, TotalFailures = 2 });
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        /* Still failing next sweep, inside the cooldown — one alert, not two. */
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        /* The adapter stops returning it: the counter stopped rising. That covers unforced, reproducible
           again, and query-no-longer-running alike — hence 'no longer failing' rather than 'fixed'. */
        h.Adapter.ForcePlanFailures.Clear();
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        var resolution = Assert.Single(h.Resolutions, r => r.MetricName == "Forced Plan Failing");
        /* The recovery text is read by a human in a toast, an email and a history row, so it must name
           the plan the way the firing message did — NOT the internal key. The first version of this
           test only asserted the message contained "22", which the leaked key 'forceplan:Sales:11:22'
           satisfied, so it passed while operators would have seen gibberish (review catch). */
        Assert.DoesNotContain(ForcePlanTokens.KeyPrefix, resolution.Message, StringComparison.Ordinal);
        Assert.Contains("Sales", resolution.Message, StringComparison.Ordinal);
        Assert.Contains("query 11", resolution.Message, StringComparison.Ordinal);
        Assert.Contains("plan 22", resolution.Message, StringComparison.Ordinal);
    }

    /* ---------------- #3579: one observation, one card ---------------- */

    /// <summary>The production series' collection instants (#3579), so the pins below replay the shape that
    /// was measured rather than an invented one: the 04:02→04:18 rise, six cooldowns of re-reads, the 04:50
    /// collection with the counter back at zero.</summary>
    private static readonly DateTime Collection0402 = new(2026, 9, 18, 4, 2, 0, DateTimeKind.Utc);
    private static readonly DateTime Collection0418 = new(2026, 9, 18, 4, 18, 0, DateTimeKind.Utc);
    private static readonly DateTime Collection0450 = new(2026, 9, 18, 4, 50, 0, DateTimeKind.Utc);

    private static ForcePlanFailureInfo ForcePlanRow(DateTime? observedAt, long delta = 1, long total = 1) => new()
    {
        DatabaseName = "Sales", QueryId = 11, PlanId = 22, ForcingType = "AUTO", FailureReason = "NONE",
        FailureDelta = delta, TotalFailures = total, ObservedAtUtc = observedAt
    };

    /// <summary>#7086: a plan's FIRST failure is held, not paged, and these tests guard what happens to a PAGE (the observation
    /// guard, the cooldown, the retry after a failed send, the recovery). So each starts after one earlier failure of the same plan
    /// at <paramref name="firstObservation"/>, inside the 24 hours, which makes its own observation the second one. The held row
    /// is checked and cleared from the deliverer, and the rows and clock the test set are put back.</summary>
    private static async Task HoldTheFirstForcePlanFailureAsync(Harness h, AlertEngine engine, DateTime firstObservation)
    {
        var rows = h.Adapter.ForcePlanFailures.ToList();
        var now = h.Now;
        var report = h.Deliverer.Report;
        h.Deliverer.Report = null;
        h.Adapter.ForcePlanFailures.Clear();
        h.Adapter.ForcePlanFailures.Add(ForcePlanRow(firstObservation));
        h.Now = firstObservation.AddSeconds(30);
        await engine.EvaluateServerAsync(Harness.Snapshot());

        var held = Assert.Single(h.Deliverer.Outcomes);
        Assert.NotNull(held.Hold);
        h.Deliverer.Outcomes.Clear();
        h.Deliverer.Report = report;
        h.Adapter.ForcePlanFailures.Clear();
        h.Adapter.ForcePlanFailures.AddRange(rows);
        h.Now = now;
    }

    [Fact]
    public async Task ForcePlanFailure_SameObservationAcrossSixCooldowns_FiresOnce_ThenResolvesOnTheNextCollection()
    {
        /* #3579's measured shape: one plan's counter went 0 → 1 at the 04:18 collection and back to 0 at
           04:50. Between those two collections the adapter returned the SAME row (newest = 04:18, previous =
           04:02) on every ~30 s pass, and the pre-#3579 engine fired at 04:18:53, 04:24:31, 04:30:04,
           04:35:33, 04:40:49 and 04:46:03 — six cards, every one reading New 1 / Total 1, for a force that
           failed once. The cooldown elapsing is not proof a new observation exists. */
        var h = new Harness();
        h.Settings.ForcePlanFailureEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Now = Collection0418.AddSeconds(53);
        h.Adapter.ForcePlanFailures.Add(ForcePlanRow(Collection0418));
        var engine = h.Build();
        await HoldTheFirstForcePlanFailureAsync(h, engine, Collection0402);
        var fetchesBefore = h.Adapter.ForcePlanFetches;

        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        /* The five re-reads that each fired before. Every one is past the cooldown; none is a new observation. */
        foreach (var refire in new[] { "04:24:31", "04:30:04", "04:35:33", "04:40:49", "04:46:03" })
        {
            h.Now = DateTime.SpecifyKind(DateTime.Parse("2026-09-18 " + refire, System.Globalization.CultureInfo.InvariantCulture), DateTimeKind.Utc);
            await engine.EvaluateServerAsync(Harness.Snapshot());
        }

        Assert.Single(h.Deliverer.Outcomes);
        /* And the read still happened on every pass — the guard is on the FIRE, never on the fetch, so the
           recovery arm keeps seeing fresh evidence. */
        Assert.Equal(6, h.Adapter.ForcePlanFetches - fetchesBefore);

        /* 04:50: APC released the forcing and the counter reset. The adapter's '>' filter drops the row, and
           the recovery is announced exactly as before #3579. */
        h.Adapter.ForcePlanFailures.Clear();
        h.Now = Collection0450.AddSeconds(40);
        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Single(h.Deliverer.Outcomes);
        var resolution = Assert.Single(h.Resolutions, r => r.MetricName == ForcePlanTokens.MetricName);
        Assert.Contains("plan 22 no longer failing to force", resolution.Message, StringComparison.Ordinal);
    }

    /// <summary>#13785: a plan that is gone from the read clears once query_store has read its database again. Without such a read the
    /// alert stays open, and past the limit it resolves with a reason.</summary>
    [Theory]
    [InlineData("no later run", true)]
    [InlineData("a later run missed the database", true)]
    [InlineData("a later run read the database", false)]
    [InlineData("no later run, and the database is excluded", false)]
    public async Task ForcePlanFailure_ClearsOnlyAfterItsDatabaseWasReadAgain(string then, bool waits)
    {
        var h = new Harness();
        h.Settings.ForcePlanFailureEnabled = true;
        h.Now = Collection0418.AddSeconds(53);
        h.Adapter.ForcePlanFailures.Add(ForcePlanRow(Collection0418));
        var engine = h.Build();
        await HoldTheFirstForcePlanFailureAsync(h, engine, Collection0402);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        var newestRun = DateTime.SpecifyKind(then.StartsWith("no later run", StringComparison.Ordinal) ? Collection0418 : Collection0450, DateTimeKind.Unspecified);
        var salesRead = DateTime.SpecifyKind(then == "a later run read the database" ? Collection0450 : Collection0418, DateTimeKind.Unspecified);
        h.Adapter.CollectorReadsOf = c => new CollectorReads(c, newestRun, 5, new Dictionary<string, DateTime?> { ["Sales"] = salesRead, ["Crm"] = newestRun });
        if (then.EndsWith("excluded", StringComparison.Ordinal))
        {
            h.Settings.ExcludedDatabasesList.Add("Sales");
        }

        h.Adapter.ForcePlanFailures.Clear();
        h.Now = Collection0450.AddSeconds(40);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(waits ? 0 : 1, h.Resolutions.Count);

        for (var check = 0; check < 2; check++)
        {
            h.Now = h.Now.AddMinutes(31);
            await engine.EvaluateServerAsync(Harness.Snapshot());
        }

        var resolution = Assert.Single(h.Resolutions);
        Assert.Equal(waits, !resolution.Message.Contains("no longer failing", StringComparison.Ordinal));
        Assert.Contains("plan 22", resolution.Message, StringComparison.Ordinal);
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task ForcePlanFailure_NewerObservationWithARise_FiresAgain_CarryingItsOwnNumbers()
    {
        /* The first failure is held and the next rise pages. The page carries the delta and total of the new
           observation, not the held one's. */
        var h = new Harness();
        h.Settings.ForcePlanFailureEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Now = Collection0402.AddSeconds(30);
        h.Adapter.ForcePlanFailures.Add(ForcePlanRow(Collection0402, delta: 1, total: 1));
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        /* The next collection: the counter rose again (1 → 3). Same plan key, newer stamp. */
        h.Adapter.ForcePlanFailures.Clear();
        h.Adapter.ForcePlanFailures.Add(ForcePlanRow(Collection0418, delta: 2, total: 3));
        h.Now = Collection0418.AddSeconds(30);
        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        var second = h.Deliverer.Outcomes[1];
        Assert.Equal(2, second.NumericCurrentValue);
        Assert.Contains("failed to force 2x", second.ShortMessage, StringComparison.Ordinal);
        Assert.Contains("Total Failures: 3", second.DetailText, StringComparison.Ordinal);

        /* And that observation, re-read past another cooldown, is one card too. */
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Empty(h.Resolutions);
    }

    private static async Task ForcePlanCollectionAsync(Harness h, AlertEngine engine, DateTime at, long total)
    {
        h.Now = at.AddSeconds(30);
        h.Adapter.ForcePlanFailures.Clear();
        h.Adapter.ForcePlanFailures.Add(ForcePlanRow(at, delta: 1, total: total));
        await engine.EvaluateServerAsync(Harness.Snapshot());
    }

    /// <summary>#14436: one page per episode, also past the 24 hours of the first-failure memory and across a restart.</summary>
    [Theory]
    [InlineData(5)]
    [InlineData(180)]
    public async Task ForcePlanFailure_ThatNeverStops_PagesOnce_AndClearsOnce(int minutesBetweenCollections)
    {
        var h = new Harness();
        h.Settings.ForcePlanFailureEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Now = Collection0402;
        var engine = h.Build();
        for (var i = 0; i < 10; i++)
        {
            await ForcePlanCollectionAsync(h, engine, Collection0402.AddMinutes(i * minutesBetweenCollections), i + 1);
        }

        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.NotNull(h.Deliverer.Outcomes[0].Hold);
        var page = h.Deliverer.Outcomes[1];
        Assert.Null(page.Hold);

        var stored = new AlertHistoryFire(Collection0402.AddMinutes(minutesBetweenCollections), 1, AlertContextSerializer.Serialize(page.Context!));
        h.OpenFireReader = (q, _) => Task.FromResult(
            q.MetricName == ForcePlanTokens.MetricName ? AlertHistoryStanding.Of(stored) : AlertHistoryStanding.Empty);
        h.Now = h.Now.AddMinutes(1);
        engine = h.Build();
        for (var i = 10; i < 13; i++)
        {
            await ForcePlanCollectionAsync(h, engine, Collection0402.AddMinutes(i * minutesBetweenCollections), i + 1);
        }

        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Empty(h.Resolutions);

        /* Only the collector that reads every forced plan says that the database was read again. */
        h.Adapter.CollectorReadsOf = c => new CollectorReads(c, c == "query_store_forced_plans" ? DateTime.MaxValue : null, 5);
        h.Adapter.ForcePlanFailures.Clear();
        for (var i = 0; i < 2; i++)
        {
            h.Now = h.Now.AddHours(2);
            await engine.EvaluateServerAsync(Harness.Snapshot());
        }

        Assert.False(Assert.Single(h.Resolutions).NotRechecked);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    /// <summary>#14436: a page that nobody received does not open the episode, so the next collection sends it, once.</summary>
    [Theory]
    [InlineData(AlertChannelOutcome.Failed)]
    [InlineData(AlertChannelOutcome.Throttled)]
    public async Task ForcePlanFailure_APageNobodyReceived_IsSentAtTheNextCollection(AlertChannelOutcome outcome)
    {
        var h = new Harness();
        h.Settings.ForcePlanFailureEnabled = true;
        h.Settings.CooldownMinutes = 30;
        h.Now = Collection0402;
        var engine = h.Build();
        await ForcePlanCollectionAsync(h, engine, Collection0402, 1);

        h.Deliverer.Report = _ => AlertDelivery.FromFanout(
            new EmailFanoutResult(outcome, outcome == AlertChannelOutcome.Failed ? "SMTP: refused" : null,
                AlertChannelOutcome.NotAttempted, null, AnyChannelConfigured: true),
            muted: false, trayChannelPresent: false);
        await ForcePlanCollectionAsync(h, engine, Collection0402.AddMinutes(5), 2);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);

        h.Deliverer.Report = null;
        await ForcePlanCollectionAsync(h, engine, Collection0402.AddMinutes(10), 3);
        Assert.Equal(3, h.Deliverer.Outcomes.Count);
        Assert.Null(h.Deliverer.Outcomes[2].Hold);

        for (var i = 3; i < 12; i++)
        {
            await ForcePlanCollectionAsync(h, engine, Collection0402.AddMinutes(i * 5), i + 1);
        }

        Assert.Equal(3, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task ForcePlanFailure_MutedFire_StampsTheObservation_SoUnmutingDoesNotReplayIt()
    {
        /* A muted fire is still a fire: it is delivered flagged Muted, it stamps the cooldown, and since
           #3579 it stamps the observation. A mute rule lifted mid-interval must not turn the same 04:18
           rise into a fresh card — the operator muted the plan, not the engine's memory of it. */
        var h = new Harness();
        h.Settings.ForcePlanFailureEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Muted = true;
        h.Now = Collection0418.AddSeconds(53);
        h.Adapter.ForcePlanFailures.Add(ForcePlanRow(Collection0418));
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());
        var muted = Assert.Single(h.Deliverer.Outcomes);
        Assert.True(muted.Muted);

        h.Muted = false;
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);
    }

    /// <summary>#14436: a page that a mute or a digest window held back tells nobody, so the first rise after the silence pages.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ForcePlanFailure_ThatWasSilenced_PagesAtTheFirstRiseAfterTheSilence(bool byDigestWindow)
    {
        var h = new Harness();
        h.Settings.ForcePlanFailureEnabled = true;
        h.Settings.CooldownMinutes = 30;
        h.Now = Collection0402;
        var engine = h.Build();
        await ForcePlanCollectionAsync(h, engine, Collection0402, 1);

        (h.DigestWindow, h.Muted) = (byDigestWindow ? "night" : null, !byDigestWindow);
        for (var i = 1; i < 4; i++)
        {
            await ForcePlanCollectionAsync(h, engine, Collection0402.AddMinutes(i * 5), i + 1);
        }

        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Equal((!byDigestWindow, byDigestWindow), (h.Deliverer.Outcomes[1].Muted, h.Deliverer.Outcomes[1].Hold is not null));

        (h.DigestWindow, h.Muted) = (null, false);
        h.Now = h.Now.AddMinutes(1);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);

        for (var i = 4; i < 8; i++)
        {
            await ForcePlanCollectionAsync(h, engine, Collection0402.AddMinutes(i * 5), i + 1);
        }

        Assert.Equal(3, h.Deliverer.Outcomes.Count);
        Assert.Equal((false, null), (h.Deliverer.Outcomes[2].Muted, h.Deliverer.Outcomes[2].Hold));
        Assert.Equal(Collection0402.AddMinutes(20), h.Deliverer.Outcomes[2].Context!.NewestSample!.InstantUtc);
    }

    [Fact]
    public async Task ForcePlanFailure_RecoveryForgetsTheObservation_SoANewEpisodeFires()
    {
        /* The falling edge clears the memory with the plan (the #2166 lesson, at plan grain): a plan that
           recovers and later fails again is a new episode and its first rise fires, whatever the stamp. */
        var h = new Harness();
        h.Settings.ForcePlanFailureEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Now = Collection0418.AddSeconds(53);
        h.Adapter.ForcePlanFailures.Add(ForcePlanRow(Collection0418));
        var engine = h.Build();
        await HoldTheFirstForcePlanFailureAsync(h, engine, Collection0402);

        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        h.Adapter.ForcePlanFailures.Clear();
        h.Now = Collection0450.AddSeconds(40);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Resolutions, r => r.MetricName == ForcePlanTokens.MetricName);

        /* Hours later (inside the 24 hours of the first failure), forced again and failing again. */
        var laterCollection = Collection0450.AddHours(3);
        h.Adapter.ForcePlanFailures.Add(ForcePlanRow(laterCollection, delta: 1, total: 1));
        h.Now = laterCollection.AddSeconds(30);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task ForcePlanFailure_StamplessRow_PagesOnceWithoutAHold()
    {
        /* A row without a collection stamp cannot be judged for repetition, so it pages at once. It is one episode too. */
        var h = new Harness();
        h.Settings.ForcePlanFailureEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Now = Collection0418.AddSeconds(53);
        h.Adapter.ForcePlanFailures.Add(ForcePlanRow(observedAt: null));
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Null(Assert.Single(h.Deliverer.Outcomes).Hold);
    }

    [Fact]
    public async Task ForcePlanFailure_ExcludedDatabase_IsNeverAlerted()
    {
        /* Parity with every other database-scoped family: the shared exclusion list wins, case-insensitively.
           A monitored-but-excluded database must not produce alerts an operator cannot mute per-database. */
        var h = new Harness();
        h.Settings.ForcePlanFailureEnabled = true;
        h.Settings.ExcludedDatabasesList.Add("sAlEs");
        h.Adapter.ForcePlanFailures.Add(new ForcePlanFailureInfo { DatabaseName = "Sales", QueryId = 11, PlanId = 22, ForcingType = "MANUAL", FailureReason = "NO_INDEX", FailureDelta = 5, TotalFailures = 5 });
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Theory]
    [InlineData("archive_*", "archive_2024", 0)]
    [InlineData("archive_*", "Sales", 1)]
    [InlineData("*", "Sales", 1)]
    public async Task ForcePlanFailure_ExcludedDatabasePattern_MutesOnlyTheNamesItCovers(string entry, string database, int expectedAlerts)
    {
        /* #9050: the list reads * as a wildcard here as in every collector; an entry made only of * is ignored. */
        var h = new Harness();
        h.Settings.ForcePlanFailureEnabled = true;
        h.Settings.ExcludedDatabasesList.Add(entry);
        h.Adapter.ForcePlanFailures.Add(new ForcePlanFailureInfo { DatabaseName = database, QueryId = 11, PlanId = 22, ForcingType = "MANUAL", FailureReason = "NO_INDEX", FailureDelta = 5, TotalFailures = 5 });
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Equal(expectedAlerts, h.Deliverer.Outcomes.Count);
    }

    [Theory]
    [InlineData("archive_*", "archive_2024", 0)]
    [InlineData("archive_*", "Sales", 1)]
    [InlineData("*", "Sales", 1)]
    public async Task DatabaseState_ExcludedDatabasePattern_MutesOnlyTheNamesItCovers(string entry, string database, int expectedAlerts)
    {
        var h = new Harness();
        h.Settings.DatabaseStateEnabled = true;
        h.Settings.ExcludedDatabasesList.Add(entry);
        h.Adapter.DatabaseStates.Add(new DatabaseStateInfo { DatabaseName = database, StateDesc = "OFFLINE", ExpectedState = "ONLINE", LastAlertedState = "" });
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Equal(expectedAlerts, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task DatabaseState_ChosenState_AlreadyAnnounced_StaysQuiet()
    {
        /* #2166: the reporter's case — a database parked OFFLINE for a month generated hundreds of
           identical alerts. With the state already recorded as announced, a fresh evaluation must be
           SILENT even though the deviation is still present and no cooldown is in play. */
        var h = new Harness();
        h.Settings.DatabaseStateEnabled = true;
        h.Adapter.DatabaseStates.Add(new DatabaseStateInfo { DatabaseName = "Archive", StateDesc = "OFFLINE", ExpectedState = "ONLINE", LastAlertedState = "OFFLINE" });
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task DatabaseState_ChosenState_FirstObservation_FiresAndRecordsIt()
    {
        /* The transition still alerts — edge-triggered, not silenced — and the state is recorded so the
           NEXT evaluation is the quiet one. Recording is what makes the silence survive a restart. */
        var h = new Harness();
        h.Settings.DatabaseStateEnabled = true;
        h.Adapter.DatabaseStates.Add(new DatabaseStateInfo { DatabaseName = "Archive", StateDesc = "OFFLINE", ExpectedState = "ONLINE", LastAlertedState = "" });
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Single(h.Deliverer.Outcomes);
        Assert.Contains(h.StateStore.DatabaseStateAlerted, r => r.Db == "Archive" && r.State == "OFFLINE");
    }

    /// <summary>#13544: a send the notification cooldown held told nobody, so the state is not stored as announced.</summary>
    [Fact]
    public async Task DatabaseState_HeldByTheNotificationCooldown_IsNotRecordedAsAnnounced()
    {
        var h = new Harness();
        h.Settings.DatabaseStateEnabled = true;
        h.Deliverer.Report = _ => AlertDelivery.FromFanout(
            new EmailFanoutResult(AlertChannelOutcome.Throttled, null, AlertChannelOutcome.Throttled, null, AnyChannelConfigured: true),
            muted: false, trayChannelPresent: false);
        h.Adapter.DatabaseStates.Add(new DatabaseStateInfo { DatabaseName = "Archive", StateDesc = "OFFLINE", ExpectedState = "ONLINE", LastAlertedState = "" });

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        Assert.Single(h.Deliverer.Outcomes);
        Assert.Empty(h.StateStore.DatabaseStateAlerted);
    }

    [Fact]
    public async Task DatabaseState_IntegrityState_StillRepeats_EvenWhenAlreadyAnnounced()
    {
        /* Nobody parks a database in SUSPECT, so continued repetition IS the signal there. An already-
           announced integrity state must keep firing on the cooldown — if this ever goes quiet, a real
           corruption stops nagging, which is the failure mode worth protecting against. */
        var h = new Harness();
        h.Settings.DatabaseStateEnabled = true;
        h.Adapter.DatabaseStates.Add(new DatabaseStateInfo { DatabaseName = "Payments", StateDesc = "SUSPECT", ExpectedState = "ONLINE", LastAlertedState = "SUSPECT" });
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(PerformanceMonitor.Notifications.AlertSeverityLevel.Critical, fired.Severity);
    }

    [Fact]
    public async Task DatabaseState_ChosenState_ChangingToADifferentState_FiresAgain()
    {
        /* The composition property the reporter identified: going quiet for a parked state must NOT mean
           going blind. A database announced as OFFLINE that turns SUSPECT is a different state, so it
           alerts — and at Critical, not inheriting the quiet treatment of the state it left. */
        var h = new Harness();
        h.Settings.DatabaseStateEnabled = true;
        h.Adapter.DatabaseStates.Add(new DatabaseStateInfo { DatabaseName = "Archive", StateDesc = "SUSPECT", ExpectedState = "ONLINE", LastAlertedState = "OFFLINE" });
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(PerformanceMonitor.Notifications.AlertSeverityLevel.Critical, fired.Severity);
    }

    [Fact]
    public async Task DatabaseState_TransitionToADifferentState_IsNotSuppressedByThePriorStatesCooldown()
    {
        /* The safety property, tested where it actually breaks. Both evaluations happen inside one cooldown
           window (they run back to back, so no wall-clock time passes), which is exactly the case the old
           per-database cooldown key swallowed: OFFLINE fires and stamps the database's only clock, then the
           flip to SUSPECT finds that clock still running and goes silent — permanently, now that a chosen
           state no longer re-fires every cooldown. SUSPECT is the state this alert must never lose. */
        var h = new Harness();
        h.Settings.DatabaseStateEnabled = true;
        var engine = h.Build();

        h.Adapter.DatabaseStates.Add(new DatabaseStateInfo { DatabaseName = "Archive", StateDesc = "OFFLINE", ExpectedState = "ONLINE", LastAlertedState = "" });
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        /* Same database, still deviating, but a DIFFERENT state — and the memory now says OFFLINE, which is
           what makes alreadyAnnounced false while the OFFLINE cooldown is still warm. */
        h.Deliverer.Outcomes.Clear();
        h.Adapter.DatabaseStates.Clear();
        h.Adapter.DatabaseStates.Add(new DatabaseStateInfo { DatabaseName = "Archive", StateDesc = "SUSPECT", ExpectedState = "ONLINE", LastAlertedState = "OFFLINE" });
        await engine.EvaluateServerAsync(Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(PerformanceMonitor.Notifications.AlertSeverityLevel.Critical, fired.Severity);
    }

    [Fact]
    public async Task DatabaseState_MutedFire_DoesNotRecordItAsAnnounced_SoUnmutingStillNotifies()
    {
        /* A mute must be reversible. The four edge-triggered states gate ALL future firing on the announced
           memory, so stamping it under a mute made the mute permanent: mute a parked database, remove the
           mute, and the alert never came back for as long as the state held. Muting suppresses delivery, not
           the engine's honesty about whether anyone was actually told. */
        var h = new Harness();
        h.Settings.DatabaseStateEnabled = true;
        h.Muted = true;
        var engine = h.Build();

        h.Adapter.DatabaseStates.Add(new DatabaseStateInfo { DatabaseName = "Archive", StateDesc = "OFFLINE", ExpectedState = "ONLINE", LastAlertedState = "" });
        await engine.EvaluateServerAsync(Harness.Snapshot());

        var muted = Assert.Single(h.Deliverer.Outcomes);
        Assert.True(muted.Muted, "the fire itself must still be marked muted");
        Assert.DoesNotContain(h.StateStore.DatabaseStateAlerted, r => r.Db == "Archive");
        Assert.False(h.StateStore.Memory.ContainsKey("Archive"),
            "a muted fire must not record the state as announced. Nobody was told");

        /* Mute removed, cooldown elapsed, same state still deviating. The adapter reports what the store
           holds, which is still nothing — so this must notify for real. */
        h.Muted = false;
        h.Now = h.Now.AddDays(1);
        h.Deliverer.Outcomes.Clear();
        h.Adapter.DatabaseStates.Clear();
        h.Adapter.DatabaseStates.Add(new DatabaseStateInfo
        {
            DatabaseName = "Archive",
            StateDesc = "OFFLINE",
            ExpectedState = "ONLINE",
            LastAlertedState = h.StateStore.Memory.TryGetValue("Archive", out var remembered) ? remembered : "",
        });
        await engine.EvaluateServerAsync(Harness.Snapshot());

        var announced = Assert.Single(h.Deliverer.Outcomes);
        Assert.False(announced.Muted, "unmuting must produce a real, deliverable alert");
        Assert.Contains(h.StateStore.DatabaseStateAlerted, r => r.Db == "Archive" && r.State == "OFFLINE");
    }

    [Fact]
    public async Task DatabaseState_RecoveryDoesNotClearACooldown_ForADatabaseWhoseNameContainsTheOldDelimiter()
    {
        /* SQL Server permits '|' in a database name, so while the cooldown key was a delimited STRING,
           recovering "Foo" prefix-matched and wiped "Foo|Bar"'s clock as well. Keying by tuple removes the
           bug class rather than documenting it.

           Observable via an integrity state: SUSPECT is not edge-suppressed (RepeatsAreNoise is false), so
           its cooldown is the ONLY thing keeping it quiet on the second evaluation. If the recovery sweep
           wrongly cleared it, "Foo|Bar" fires again here. */
        var h = new Harness();
        h.Settings.DatabaseStateEnabled = true;
        var engine = h.Build();

        h.Adapter.DatabaseStates.Add(new DatabaseStateInfo { DatabaseName = "Foo", StateDesc = "OFFLINE", ExpectedState = "ONLINE", LastAlertedState = "" });
        h.Adapter.DatabaseStates.Add(new DatabaseStateInfo { DatabaseName = "Foo|Bar", StateDesc = "SUSPECT", ExpectedState = "ONLINE", LastAlertedState = "" });
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);

        /* Foo returns to expected and drops out; Foo|Bar is untouched and still SUSPECT. */
        h.Deliverer.Outcomes.Clear();
        h.Adapter.DatabaseStates.Clear();
        h.Adapter.DatabaseStates.Add(new DatabaseStateInfo { DatabaseName = "Foo|Bar", StateDesc = "SUSPECT", ExpectedState = "ONLINE", LastAlertedState = "SUSPECT" });
        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Empty(h.Deliverer.Outcomes);
        Assert.DoesNotContain(h.StateStore.DatabaseStateCleared, r => r.Db == "Foo|Bar");
    }

    [Fact]
    public async Task DatabaseState_SameState_StillRateLimitsItself_WithinOneCooldown()
    {
        /* The other side of keying by state: it must not have turned the cooldown off. An integrity state
           repeats deliberately (RepeatsAreNoise is false for SUSPECT), so the only thing standing between it
           and an alert per evaluation is its own cooldown — which must still hold inside one window. */
        var h = new Harness();
        h.Settings.DatabaseStateEnabled = true;
        var engine = h.Build();

        h.Adapter.DatabaseStates.Add(new DatabaseStateInfo { DatabaseName = "Payments", StateDesc = "SUSPECT", ExpectedState = "ONLINE", LastAlertedState = "SUSPECT" });
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        h.Deliverer.Outcomes.Clear();
        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task DatabaseState_RepeatEpisode_OfTheSameState_FiresAgainAfterRecovery()
    {
        /* The falling-edge property, driven as a full round trip through the store's MEMORY rather than
           through call counting — the decoupling that let the first cut of #2166 ship with a permanent
           memory. Park, recover, park again in the SAME state: the repeat soft-delete workflow this alert
           exists for. If recovery does not clear what firing recorded, evaluation 3 reads OFFLINE ==
           OFFLINE, judges itself already-announced, and the second parking is swallowed for good. */
        var h = new Harness();
        h.Settings.DatabaseStateEnabled = true;
        var engine = h.Build();

        /* Episode 1: parked. No memory yet, so it announces and records. */
        h.Adapter.DatabaseStates.Add(new DatabaseStateInfo { DatabaseName = "Archive", StateDesc = "OFFLINE", ExpectedState = "ONLINE", LastAlertedState = "" });
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("OFFLINE", h.StateStore.Memory["Archive"]);

        /* Recovery: back to expected, so it stops deviating and drops out of the adapter's results. */
        h.Adapter.DatabaseStates.Clear();
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Contains(h.StateStore.DatabaseStateCleared, r => r.Db == "Archive");
        Assert.False(h.StateStore.Memory.ContainsKey("Archive"),
            "recovery must forget the announced state, or the edge can never trigger a second time");

        /* Episode 2: parked again, same state. The adapter reports whatever the store now holds — which is
           the whole point — so this fires only if the clear above actually happened. */
        h.Deliverer.Outcomes.Clear();
        h.Adapter.DatabaseStates.Add(new DatabaseStateInfo
        {
            DatabaseName = "Archive",
            StateDesc = "OFFLINE",
            ExpectedState = "ONLINE",
            LastAlertedState = h.StateStore.Memory.TryGetValue("Archive", out var remembered) ? remembered : "",
        });
        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public void DatabaseState_TheNeverBaselinedList_IsWiderThanTheCriticalOne()
    {
        /* #2189. Two lists that look interchangeable and are not, which is exactly why they are worth
           pinning: one answers "bad enough to page about with no baseline to compare against", the other
           "must never be LEARNED as this database's normal". A transient state belongs only in the second.

           Collapsing them either way is a shipped bug. Widen the critical list and every restore in progress
           pages. Narrow the never-baselined list and a database observed mid-restore learns RESTORING as
           expected, then alerts forever for being ONLINE — the reported bug, 636 fires in 24 hours. */
        Assert.Contains(DatabaseStateTokens.Suspect, DatabaseStateTokens.CriticalSqlList, StringComparison.Ordinal);
        Assert.Contains(DatabaseStateTokens.RecoveryPending, DatabaseStateTokens.CriticalSqlList, StringComparison.Ordinal);
        Assert.Contains(DatabaseStateTokens.Emergency, DatabaseStateTokens.CriticalSqlList, StringComparison.Ordinal);

        /* A pending database in a transient state must stay SILENT, so these must not reach the critical arm. */
        Assert.DoesNotContain(DatabaseStateTokens.Restoring, DatabaseStateTokens.CriticalSqlList, StringComparison.Ordinal);
        Assert.DoesNotContain(DatabaseStateTokens.Recovering, DatabaseStateTokens.CriticalSqlList, StringComparison.Ordinal);

        Assert.StartsWith(DatabaseStateTokens.CriticalSqlList, DatabaseStateTokens.NeverBaselinedSqlList, StringComparison.Ordinal);
        Assert.Contains($"'{DatabaseStateTokens.Restoring}'", DatabaseStateTokens.NeverBaselinedSqlList, StringComparison.Ordinal);
        Assert.Contains($"'{DatabaseStateTokens.Recovering}'", DatabaseStateTokens.NeverBaselinedSqlList, StringComparison.Ordinal);

        /* STANDBY is synthetic and stable by construction — the whole reason it exists is to give a
           log-shipping secondary one steady token instead of the RESTORING flicker underneath it. Refusing to
           learn it would leave every standby secondary permanently pending for no benefit. */
        Assert.DoesNotContain(DatabaseStateTokens.Standby, DatabaseStateTokens.NeverBaselinedSqlList, StringComparison.Ordinal);
    }

    [Fact]
    public void DatabaseState_BothDarlingSeedSites_ShareTheOneStateList()
    {
        /* The viewer's editor seeds and heals baselines with its own copy of this SQL because that project
           cannot reference the service's. Two hand-kept copies of "what must never be learned" is the drift
           that lets the editor write a baseline the alert refuses to — silently, and only for operators who
           happen to open the editor mid-restore. Both sites interpolate the shared constant instead, and
           BOTH statements use it: the seed to refuse those states, the heal to un-write them (#2189). A copy
           that widened only one of the two would be the subtler half of the same bug. */
        /* Asserted on the statements as built, not on the C# that builds them: the shared store the editor and the
           MCP tools run (DatabaseStateExpectedStore) and the service's adapter each hold a seed and a heal. */
        var seeds = new[] { DatabaseStateExpectedStore.SeedSql, DarlingAlertReadAdapter.SeedDatabaseStateExpectedSql };
        var heals = new[] { DatabaseStateExpectedStore.HealToOnlineSql, DarlingAlertReadAdapter.HealDatabaseStateBaselineToOnlineSql };

        foreach (var seed in seeds)
        {
            Assert.Contains($"NOT IN ({DatabaseStateTokens.NeverBaselinedSqlList})", seed, StringComparison.Ordinal);
        }

        foreach (var heal in heals)
        {
            Assert.Contains($"expected_state IN ({DatabaseStateTokens.NeverBaselinedSqlList})", heal, StringComparison.Ordinal);

            /* The heal must never be reachable for a state somebody DECLARED, in either copy. */
            Assert.Contains("is_user_override = false", heal, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task DatabaseState_Disabled_DoesNotFetch()
    {
        var h = new Harness();
        h.Settings.DatabaseStateEnabled = false;
        h.Adapter.DatabaseStates.Add(new DatabaseStateInfo { DatabaseName = "X", StateDesc = "OFFLINE", ExpectedState = "ONLINE" });
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Equal(0, h.Adapter.DatabaseStateFetches);
        Assert.Empty(h.Deliverer.Outcomes);
    }

    /// <summary>
    /// #7646: the fired Database State alert stored whatever number the database's NAME held. The fire site passed null
    /// for both numerics, so the stores read the first digit out of "Sales2024: OFFLINE" and wrote 2024. The state alert
    /// has no measurement: it stores the explicit 0 for both, and the classifier lists it as state-only so a stored 0
    /// shows as a dash in the history grids.
    /// </summary>
    [Fact]
    public async Task DatabaseState_StoresZero_NotANumberReadOutOfTheDatabaseName()
    {
        var h = new Harness();
        h.Settings.DatabaseStateEnabled = true;
        h.Adapter.DatabaseStates.Add(new DatabaseStateInfo { DatabaseName = "Sales2024", StateDesc = "OFFLINE", ExpectedState = "ONLINE" });
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());

        var o = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Database State", o.MetricName);
        Assert.Equal(0d, AlertValueParser.ResolveStoredValue(o.NumericCurrentValue, o.CurrentValue));
        Assert.Equal(0d, AlertValueParser.ResolveStoredValue(o.NumericThresholdValue, o.ThresholdValue));
        Assert.True(AlertMetricClassifier.IsStateOnly(o.MetricName));
    }

    [Fact]
    public async Task DatabaseState_FiresPerDatabase_GradingSeverityByCurrentState()
    {
        var h = new Harness();
        h.Settings.DatabaseStateEnabled = true;
        h.Adapter.DatabaseStates.Add(new DatabaseStateInfo { DatabaseName = "Payments", StateDesc = "SUSPECT", ExpectedState = "ONLINE" });
        h.Adapter.DatabaseStates.Add(new DatabaseStateInfo { DatabaseName = "Archive", StateDesc = "OFFLINE", ExpectedState = "ONLINE" });
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.All(h.Deliverer.Outcomes, o => Assert.Equal("Database State", o.MetricName));

        var suspect = h.Deliverer.Outcomes.Single(o => o.CurrentValue.StartsWith("Payments"));
        Assert.Equal(PerformanceMonitor.Notifications.AlertSeverityLevel.Critical, suspect.Severity);
        var offline = h.Deliverer.Outcomes.Single(o => o.CurrentValue.StartsWith("Archive"));
        Assert.Equal(PerformanceMonitor.Notifications.AlertSeverityLevel.Warning, offline.Severity);
    }

    [Fact]
    public async Task DatabaseState_CooldownSuppressesSecondFire_ThenResolvesWhenBackToExpected()
    {
        var h = new Harness();
        h.Settings.DatabaseStateEnabled = true;
        h.Adapter.DatabaseStates.Add(new DatabaseStateInfo { DatabaseName = "Payments", StateDesc = "OFFLINE", ExpectedState = "ONLINE" });
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        /* Same deviation next sweep, inside the cooldown window — no second fire. */
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        /* Database returns to its expected state — deviation clears, resolution announced. */
        h.Adapter.DatabaseStates.Clear();
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);
        Assert.Contains(h.Resolutions, r => r.MetricName == "Database State" && r.Message.Contains("Payments"));
    }

    [Fact]
    public async Task DatabaseState_NoVerdict_LeavesAnActiveDatabaseActive_FiresNothingAndResolvesNothing()
    {
        var h = new Harness();
        h.Settings.DatabaseStateEnabled = true;
        h.Adapter.DatabaseStates.Add(new DatabaseStateInfo { DatabaseName = "Payments", StateDesc = "OFFLINE", ExpectedState = "ONLINE" });
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        /* The store cannot judge this pass: null, which is not an empty list. The active database stays
           active, so nothing fires and nothing resolves, even though the double's own list is now empty. */
        h.Adapter.DatabaseStatesNoVerdict = true;
        h.Adapter.DatabaseStates.Clear();
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);
        Assert.Empty(h.Resolutions);

        /* A real verdict of "no deviations" does resolve it. */
        h.Adapter.DatabaseStatesNoVerdict = false;
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Contains(h.Resolutions, r => r.MetricName == "Database State" && r.Message.Contains("Payments"));
    }

    [Fact]
    public async Task DatabaseState_PendingCriticalFirstObservation_FiresCriticalWithNoBaselineMessage()
    {
        /* A critical first observation has no baseline (empty expected) — the store returns it as pending;
           the engine must fire CRITICAL and word it as a first observation, not "expected UNKNOWN". */
        var h = new Harness();
        h.Settings.DatabaseStateEnabled = true;
        h.Adapter.DatabaseStates.Add(new DatabaseStateInfo { DatabaseName = "Payments", StateDesc = "SUSPECT", ExpectedState = "" });
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());

        var o = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Database State", o.MetricName);
        Assert.Equal(PerformanceMonitor.Notifications.AlertSeverityLevel.Critical, o.Severity);
        Assert.Contains("no baseline", o.ShortMessage);
    }

    /// <summary>
    /// #3297 delivers this alert's detail block on every channel, which makes a fact stated under two
    /// labels a thing an operator reads twice rather than a harmless internal duplication. The pending
    /// case is where that is easy to reintroduce: <c>Expected State</c> already IS "(no baseline yet)"
    /// whenever the baseline is missing, so a second field restating it looks like new information while
    /// adding none.
    ///
    /// <para>An occurrence COUNT rather than a field-name list: a list would pass while the same fact
    /// arrived under a label nobody thought to enumerate, which is the failure this is guarding.</para>
    /// </summary>
    [Fact]
    public async Task DatabaseState_PendingCriticalFirstObservation_StatesTheMissingBaselineOnce()
    {
        var h = new Harness();
        h.Settings.DatabaseStateEnabled = true;
        h.Adapter.DatabaseStates.Add(new DatabaseStateInfo { DatabaseName = "Payments", StateDesc = "SUSPECT", ExpectedState = "" });
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());

        var detail = Assert.Single(h.Deliverer.Outcomes).DetailText!;

        Assert.Contains("no baseline", detail, StringComparison.OrdinalIgnoreCase);
        Assert.Equal(1, CountOccurrences(detail, "baseline"));
    }

    /* ---------------- #4752: an alert whose every channel failed is tried again ---------------- */

    /// <summary>Email failed with its own error and nothing else went out: the row records channel
    /// <c>email</c>, <c>Sent</c> false, <c>SendError</c> set.</summary>
    private static AlertDelivery FailedByEmail() => AlertDelivery.FromFanout(
        new EmailFanoutResult(
            EmailOutcome: AlertChannelOutcome.Failed, SendError: "SMTP: 535 authentication failed",
            WebhookOutcome: AlertChannelOutcome.NotAttempted, WebhookSendError: null, AnyChannelConfigured: true),
        muted: false, trayChannelPresent: false);

    /// <summary>A webhook-only fan-out whose every post failed (an HTTP 429, say): the row records channel
    /// <c>failed</c>, <c>Sent</c> false, <c>SendError</c> set.</summary>
    private static AlertDelivery FailedByWebhook() => AlertDelivery.FromFanout(
        new EmailFanoutResult(
            EmailOutcome: AlertChannelOutcome.NotAttempted, SendError: null,
            WebhookOutcome: AlertChannelOutcome.Failed, WebhookSendError: "Slack: 429 Too Many Requests", AnyChannelConfigured: true),
        muted: false, trayChannelPresent: false);

    /// <summary>The webhook delivered.</summary>
    private static AlertDelivery DeliveredByWebhook() => AlertDelivery.FromFanout(
        new EmailFanoutResult(
            EmailOutcome: AlertChannelOutcome.NotAttempted, SendError: null,
            WebhookOutcome: AlertChannelOutcome.Delivered, WebhookSendError: null, AnyChannelConfigured: true),
        muted: false, trayChannelPresent: false);

    /// <summary>A PARTIAL failure: the email failed with its error, the webhook delivered. <c>Sent</c> is true
    /// and <c>SendError</c> is set.</summary>
    private static AlertDelivery FailedByEmailButDeliveredByWebhook() => AlertDelivery.FromFanout(
        new EmailFanoutResult(
            EmailOutcome: AlertChannelOutcome.Failed, SendError: "SMTP: 535 authentication failed",
            WebhookOutcome: AlertChannelOutcome.Delivered, WebhookSendError: null, AnyChannelConfigured: true),
        muted: false, trayChannelPresent: false);

    /// <summary>A muted fire attempts no channel: <c>Sent</c> false, no <c>SendError</c>.</summary>
    private static AlertDelivery MutedNothingAttempted() => AlertDelivery.FromFanout(
        new EmailFanoutResult(
            EmailOutcome: AlertChannelOutcome.NotAttempted, SendError: null,
            WebhookOutcome: AlertChannelOutcome.NotAttempted, WebhookSendError: null, AnyChannelConfigured: true),
        muted: true, trayChannelPresent: false);

    /// <summary>An email inside its incident cooldown: reported as throttled, so <c>Sent</c> is false and
    /// there is no <c>SendError</c> (#4822).</summary>
    private static AlertDelivery ThrottledNothingSent() => AlertDelivery.FromFanout(
        new EmailFanoutResult(
            EmailOutcome: AlertChannelOutcome.Throttled, SendError: null,
            WebhookOutcome: AlertChannelOutcome.NotAttempted, WebhookSendError: null, AnyChannelConfigured: true),
        muted: false, trayChannelPresent: false);

    [Fact]
    public void TheDeliveryShapes_TheRetryReads_AreWhatTheChannelsProduce()
    {
        /* The engine retries on Sent == false with a SendError. This pins that the two failure shapes the
           channels really produce have it, and that the shapes that must NOT be retried do not. */
        var email = FailedByEmail();
        Assert.False(email.Sent);
        Assert.NotNull(email.SendError);

        var webhook = FailedByWebhook();
        Assert.False(webhook.Sent);
        Assert.NotNull(webhook.SendError);

        var partial = FailedByEmailButDeliveredByWebhook();
        Assert.True(partial.Sent);
        Assert.NotNull(partial.SendError);

        var delivered = DeliveredByWebhook();
        Assert.True(delivered.Sent);
        Assert.Null(delivered.SendError);

        var muted = MutedNothingAttempted();
        Assert.False(muted.Sent);
        Assert.Null(muted.SendError);
    }

    [Theory]
    [InlineData(1, 5, 1)]
    [InlineData(2, 5, 2)]
    [InlineData(3, 5, 4)]
    [InlineData(4, 5, 5)]
    [InlineData(5, 5, 5)]
    [InlineData(1, 3, 1)]
    [InlineData(2, 3, 2)]
    [InlineData(3, 3, 3)]
    [InlineData(4, 3, 3)]
    [InlineData(6, 60, 32)]
    [InlineData(7, 60, 60)]
    [InlineData(0, 5, 1)]
    [InlineData(-3, 5, 1)]
    [InlineData(int.MaxValue, 60, 60)]
    public void ChannelFailureRetryDelay_DoublesFromAMinute_AndNeverPassesTheCooldown(
        int consecutiveFailures, int cooldownMinutes, int expectedMinutes)
    {
        Assert.Equal(
            TimeSpan.FromMinutes(expectedMinutes),
            AlertEngine.ChannelFailureRetryDelay(consecutiveFailures, TimeSpan.FromMinutes(cooldownMinutes)));
    }

    [Fact]
    public void ChannelFailureRetryDelay_ACooldownUnderAMinute_IsTheCap()
    {
        Assert.Equal(TimeSpan.FromSeconds(30), AlertEngine.ChannelFailureRetryDelay(1, TimeSpan.FromSeconds(30)));
        Assert.Equal(TimeSpan.Zero, AlertEngine.ChannelFailureRetryDelay(1, TimeSpan.Zero));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Cpu_EveryChannelFailed_IsTriedAgainAfterAMinute_ThenTwo_AndADeliveryRestoresTheFullCooldown(bool webhookOnly)
    {
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Deliverer.Report = _ => webhookOnly ? FailedByWebhook() : FailedByEmail();
        var engine = h.Build();

        var at = await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 80, samples: AlertEngine.SqlCpuBreachSamples, from: Harness.SampleBase);
        Assert.Single(h.Deliverer.Outcomes);

        async Task<int> SweepAfterAsync(TimeSpan wait)
        {
            h.Now = h.Now.Add(wait);
            at = await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 80, samples: 1, from: at);
            return h.Deliverer.Outcomes.Count;
        }

        /* First failure: the retry waits a minute, not the five-minute cooldown. */
        Assert.Equal(1, await SweepAfterAsync(TimeSpan.FromSeconds(30)));
        Assert.Equal(2, await SweepAfterAsync(TimeSpan.FromSeconds(31)));

        /* Second failure in a row: two minutes. */
        Assert.Equal(2, await SweepAfterAsync(TimeSpan.FromSeconds(119)));

        /* The channel works again. The third fire delivers, and that ends the streak. */
        h.Deliverer.Report = _ => DeliveredByWebhook();
        Assert.Equal(3, await SweepAfterAsync(TimeSpan.FromSeconds(2)));

        /* A delivered incident is held open and not reminded of (#7085), cooldown or no cooldown. */
        Assert.Equal(3, await SweepAfterAsync(TimeSpan.FromSeconds(61)));
        Assert.Equal(3, await SweepAfterAsync(TimeSpan.FromSeconds(238)));
        Assert.Equal(3, await SweepAfterAsync(TimeSpan.FromSeconds(600)));
    }

    [Fact]
    public async Task Cpu_TheRetryWaitStopsGrowingAtTheCooldown()
    {
        /* A 3-minute cooldown: the waits are 1, 2, 3, 3 minutes, never longer than the cooldown itself. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        h.Settings.CooldownMinutes = 3;
        h.Deliverer.Report = _ => FailedByEmail();
        var engine = h.Build();

        var at = await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 80, samples: AlertEngine.SqlCpuBreachSamples, from: Harness.SampleBase);
        Assert.Single(h.Deliverer.Outcomes);

        async Task<int> SweepAfterAsync(TimeSpan wait)
        {
            h.Now = h.Now.Add(wait);
            at = await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 80, samples: 1, from: at);
            return h.Deliverer.Outcomes.Count;
        }

        Assert.Equal(1, await SweepAfterAsync(TimeSpan.FromSeconds(59)));
        Assert.Equal(2, await SweepAfterAsync(TimeSpan.FromSeconds(2)));   /* 1 minute */
        Assert.Equal(2, await SweepAfterAsync(TimeSpan.FromSeconds(119)));
        Assert.Equal(3, await SweepAfterAsync(TimeSpan.FromSeconds(2)));   /* 2 minutes */
        Assert.Equal(3, await SweepAfterAsync(TimeSpan.FromSeconds(179)));
        Assert.Equal(4, await SweepAfterAsync(TimeSpan.FromSeconds(2)));   /* 3 minutes (4 capped) */
        Assert.Equal(4, await SweepAfterAsync(TimeSpan.FromSeconds(179)));
        Assert.Equal(5, await SweepAfterAsync(TimeSpan.FromSeconds(2)));   /* 3 minutes again */
    }

    [Fact]
    public async Task Cpu_APartialFailure_OneChannelDelivered_GetsNoEarlyRetry()
    {
        /* One channel reached an operator, so a retry would send the alert twice down it. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Deliverer.Report = _ => FailedByEmailButDeliveredByWebhook();
        var engine = h.Build();

        var at = await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 80, samples: AlertEngine.SqlCpuBreachSamples, from: Harness.SampleBase);
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddSeconds(61);
        at = await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 80, samples: 1, from: at);
        Assert.Single(h.Deliverer.Outcomes);

        /* Past the cooldown too: the delivered incident is held open and sends no reminder (#7085). */
        h.Now = h.Now.AddMinutes(4);
        await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 80, samples: 1, from: at);
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task Cpu_AMutedFire_StillWaitsTheFullCooldown()
    {
        /* A muted fire attempts no channel, so there is no failure to retry: it behaves as it always did. #7085: and a mute that lasts
           the whole incident does not make the incident "paged". The muted fire comes again once the cooldown runs out, so its history
           row comes at most once per cooldown. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Muted = true;
        h.Deliverer.Report = _ => MutedNothingAttempted();
        var engine = h.Build();

        var at = await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 80, samples: AlertEngine.SqlCpuBreachSamples, from: Harness.SampleBase);
        Assert.True(Assert.Single(h.Deliverer.Outcomes).Muted);

        h.Now = h.Now.AddSeconds(61);
        at = await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 80, samples: 1, from: at);
        Assert.Single(h.Deliverer.Outcomes);

        /* Past the cooldown: the next muted fire, and nothing else. */
        h.Now = h.Now.AddMinutes(4);
        await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 80, samples: 1, from: at);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.All(h.Deliverer.Outcomes, o => Assert.True(o.Muted));
    }

    [Fact]
    public async Task Cpu_AMuteThatSpansTheWholeIncident_SendsNothing_AndWritesAtMostOneMutedRowPerCooldown()
    {
        /* #7085: 45 minutes over the bar under a mute, cooldown 5. Every fire is muted, and they come at most once per cooldown
           (minutes 5, 10 ... 45), the way a mute behaved before #7085. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Muted = true;
        h.Deliverer.Report = _ => MutedNothingAttempted();

        await DriveCpuTimedAsync(h, h.Build(), 90, 45, Harness.SampleBase);

        Assert.All(h.Deliverer.Outcomes, o => Assert.True(o.Muted));
        Assert.Equal(9, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task Cpu_AMuteLiftedMidIncident_PagesOnceWithinACooldown_ThenHoldsTheIncident()
    {
        /* #7085: the incident opened while muted (one muted row), the mute ends, and CPU stays over the bar. Before, the muted fire
           counted as the incident's page for its whole life, so nothing paged until the 15 minute clear or an escalation. Now the muted
           fire counts for one cooldown: the page goes out once the cooldown after it has run out, and then the incident is held. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Muted = true;
        h.Deliverer.Report = _ => MutedNothingAttempted();
        var engine = h.Build();

        var at = await DriveCpuTimedAsync(h, engine, 90, 5, Harness.SampleBase);
        Assert.True(Assert.Single(h.Deliverer.Outcomes).Muted);

        h.Muted = false;
        h.Deliverer.Report = null;
        at = await DriveCpuTimedAsync(h, engine, 90, 5, at);
        var page = Assert.Single(h.Deliverer.Outcomes, o => !o.Muted);
        Assert.False(page.Context!.EscalationBypassesCooldown);

        at = await DriveCpuTimedAsync(h, engine, 90, 40, at);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Single(h.Deliverer.Outcomes, o => !o.Muted);
    }

    [Fact]
    public async Task Cpu_ACriticalThatArrivesWhileMuted_IsMuted_AndTheLiftedPageCarriesTheCurrentTier()
    {
        /* #7085: Warning opens the incident under a mute, then Critical arrives: both are muted rows. After the lift the one page
           carries the tier CPU is at then. It is not an escalation: nothing was delivered before it. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Muted = true;
        h.Deliverer.Report = _ => MutedNothingAttempted();
        var engine = h.Build();

        var at = await DriveCpuTimedAsync(h, engine, 90, 5, Harness.SampleBase);
        at = await DriveCpuTimedAsync(h, engine, 97, 1, at);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.All(h.Deliverer.Outcomes, o => Assert.True(o.Muted));
        Assert.Equal(AlertSeverityLevel.Critical, h.Deliverer.Outcomes[1].Severity);

        h.Muted = false;
        h.Deliverer.Report = null;
        at = await DriveCpuTimedAsync(h, engine, 97, 10, at);

        var page = Assert.Single(h.Deliverer.Outcomes, o => !o.Muted);
        Assert.Equal(AlertSeverityLevel.Critical, page.Severity);
        Assert.False(page.Context!.EscalationBypassesCooldown);
    }

    [Fact]
    public async Task Cpu_AWarningPaged_ThenACriticalWhileMuted_PagesTheCriticalAfterTheLift_AsAnEscalation()
    {
        /* #7085: the Warning went out, then a mute began and Critical arrived (one muted row, held for the cooldown). A muted Critical
           was never delivered, so once the mute is lifted and the cooldown has run out the Critical pages once, flagged as the
           escalation it is. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        h.Settings.CooldownMinutes = 5;
        var engine = h.Build();

        var at = await DriveCpuTimedAsync(h, engine, 90, 5, Harness.SampleBase);
        Assert.Single(h.Deliverer.Outcomes);

        h.Muted = true;
        h.Deliverer.Report = o => o.Muted ? MutedNothingAttempted() : null;
        at = await DriveCpuTimedAsync(h, engine, 97, 3, at);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.True(h.Deliverer.Outcomes[1].Muted);

        h.Muted = false;
        at = await DriveCpuTimedAsync(h, engine, 97, 10, at);

        Assert.Equal(3, h.Deliverer.Outcomes.Count);
        var page = h.Deliverer.Outcomes[2];
        Assert.False(page.Muted);
        Assert.Equal(AlertSeverityLevel.Critical, page.Severity);
        Assert.True(page.Context!.EscalationBypassesCooldown);
    }

    [Fact]
    public async Task BlockingWait_EveryChannelFailed_IsTriedAgainAfterAMinute()
    {
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = 60;
        h.Settings.CooldownMinutes = 5;
        h.Deliverer.Report = _ => FailedByEmail();
        var engine = h.Build();

        var at = await DriveBlockingWaitAsync(engine, h, 120_000, samples: AlertEngine.BlockingWaitBreachSamples, from: Harness.SampleBase);
        Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Blocking Wait Time");

        h.Now = h.Now.AddSeconds(30);
        at = await DriveBlockingWaitAsync(engine, h, 120_000, samples: 1, from: at);
        Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Blocking Wait Time");

        h.Now = h.Now.AddSeconds(31);
        await DriveBlockingWaitAsync(engine, h, 120_000, samples: 1, from: at);
        Assert.Equal(2, h.Deliverer.Outcomes.Count(o => o.MetricName == "Blocking Wait Time"));
    }

    [Fact]
    public async Task TempDb_EveryChannelFailed_IsTriedAgainAfterAMinute()
    {
        var h = new Harness();
        h.Settings.TempDbSpaceEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Deliverer.Report = _ => FailedByWebhook();
        var engine = h.Build();

        var at = await DriveTempDbAsync(engine, h, reservedMb: 800, unallocatedMb: 200, samples: AlertEngine.TempDbSpaceBreachSamples, from: Harness.SampleBase);
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddSeconds(30);
        at = await DriveTempDbAsync(engine, h, reservedMb: 800, unallocatedMb: 200, samples: 1, from: at);
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddSeconds(31);
        await DriveTempDbAsync(engine, h, reservedMb: 800, unallocatedMb: 200, samples: 1, from: at);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task LongRunningQuery_EveryChannelFailed_IsTriedAgainAfterAMinute()
    {
        var h = new Harness();
        h.Settings.LongRunningQueryEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Deliverer.Report = _ => FailedByEmail();
        var engine = h.Build();

        h.Adapter.LongRunning.Add(new LongRunningQueryInfo
        {
            SessionId = 71,
            DatabaseName = "StackOverflow",
            QueryText = "SELECT COUNT(*) FROM Users",
            ElapsedSeconds = 2159,
            CpuTimeMs = 1000,
            QueryHash = "0x9AAF0129E4E9AD07"
        });
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddSeconds(30);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddSeconds(31);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task PoisonWait_EveryChannelFailed_IsTriedAgainOnTheSameCollection_AfterAMinute()
    {
        /* The freshness marker (the newest collection already reported) is written before delivery too. A
           fire nobody received forgets it, so the retry does not wait for the collector's next row. */
        var h = new Harness();
        h.Settings.PoisonWaitEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Deliverer.Report = _ => FailedByWebhook();
        var engine = h.Build();

        var collected = new DateTime(2026, 8, 31, 6, 0, 0, DateTimeKind.Utc);
        h.Adapter.PoisonWaits.Add(Poison(700_000, waitType: "RESOURCE_SEMAPHORE_QUERY_COMPILE", waits: 134, collected: collected));
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddSeconds(30);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddSeconds(31);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);

        /* Delivered on the next try: from here the same collection is reported, so it stays quiet. */
        h.Deliverer.Report = _ => DeliveredByWebhook();
        h.Now = h.Now.AddSeconds(121);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(3, h.Deliverer.Outcomes.Count);

        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(3, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task LowDisk_EveryChannelFailed_IsTriedAgainAtTheSameLevel_AfterAMinute()
    {
        /* The worsening gate's last-alerted level is written before delivery. A fire nobody received puts it
           back, so the retry at the same level is still a fresh breach rather than a standing one. */
        var h = new Harness();
        h.Settings.LowDiskEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Deliverer.Report = _ => FailedByEmail();
        var engine = h.Build();

        h.Adapter.Volumes.Add(new VolumeFreeSpaceInfo { MountPoint = "D:\\", TotalMb = 102400, FreeMb = 8192 });
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddSeconds(30);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddSeconds(31);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);

        /* Delivered: the standing level is now reported and does not repeat (the #754 gate, as before). */
        h.Deliverer.Report = _ => DeliveredByWebhook();
        h.Now = h.Now.AddSeconds(121);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(3, h.Deliverer.Outcomes.Count);

        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(3, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task LowDisk_EveryChannelFailedOnAWorseningFire_PutsBackTheLevelTheOperatorWasLastTold()
    {
        var h = new Harness();
        h.Settings.LowDiskEnabled = true;
        h.Settings.CooldownMinutes = 5;
        var engine = h.Build();

        /* 8% free is announced and delivered (null report: unreported reads as delivered). */
        h.Adapter.Volumes.Add(new VolumeFreeSpaceInfo { MountPoint = "D:\\", TotalMb = 102400, FreeMb = 8192 });
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        /* 1% free is worse, and delivery is down: it retries after a minute. */
        h.Deliverer.Report = _ => FailedByEmail();
        h.Adapter.Volumes[0].FreeMb = 1024;
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);

        /* Delivery works again while the disk recovers a little to 3% free: still worse than the 8% the
           operator was last told about, so it is announced. Had the failed fire's 1% been kept, 3% would
           read as an improvement and stay quiet. */
        h.Deliverer.Report = _ => DeliveredByWebhook();
        h.Adapter.Volumes[0].FreeMb = 3072;
        h.Now = h.Now.AddSeconds(61);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(3, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task Pvs_EveryChannelFailed_IsTriedAgainAtTheSameLevel_AfterAMinute()
    {
        var h = new Harness();
        h.Settings.PvsEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Deliverer.Report = _ => FailedByWebhook();
        var engine = h.Build();

        h.Adapter.PvsDatabases.Add(new PvsPressureInfo { DatabaseName = "shop", PvsSizeMb = 6144, DatabaseDataSizeMb = 10240 });
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddSeconds(30);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddSeconds(31);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);

        h.Deliverer.Report = _ => DeliveredByWebhook();
        h.Now = h.Now.AddSeconds(121);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(3, h.Deliverer.Outcomes.Count);

        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(3, h.Deliverer.Outcomes.Count);
    }

    /// <summary>A delivery that the channel's 15 minute cooldown holds. The times of the delivered sends go into <paramref name="sent"/>.</summary>
    private static Func<AlertOutcome, AlertDelivery> HoldingChannel(Harness h, List<DateTime> sent) => _ =>
    {
        if (sent.Count > 0 && h.Now - sent[^1] < TimeSpan.FromMinutes(15))
        {
            return AlertDelivery.FromFanout(
                new EmailFanoutResult(AlertChannelOutcome.Throttled, null, AlertChannelOutcome.Throttled, null, AnyChannelConfigured: true),
                muted: false, trayChannelPresent: false);
        }

        sent.Add(h.Now);
        return DeliveredByWebhook();
    };

    /// <summary>#14601: a worse level whose page the channel's cooldown held is paged once that cooldown is over, and only once.</summary>
    [Theory]
    [InlineData("volume")]
    [InlineData("pvs")]
    public async Task WorseLevel_HeldByTheNotificationCooldown_IsSentOnceWhenTheCooldownEnds(string alert)
    {
        var h = new Harness();
        h.Settings.LowDiskEnabled = alert == "volume";
        h.Settings.PvsEnabled = alert == "pvs";
        h.Settings.CooldownMinutes = 5;
        var sent = new List<DateTime>();
        h.Deliverer.Report = HoldingChannel(h, sent);
        var volume = new VolumeFreeSpaceInfo { MountPoint = "D:\\", TotalMb = 102400, FreeMb = 9216 };
        var pvs = new PvsPressureInfo { DatabaseName = "shop", PvsSizeMb = 5120, DatabaseDataSizeMb = 10240 };
        h.Adapter.Volumes.Add(volume);
        h.Adapter.PvsDatabases.Add(pvs);
        var engine = h.Build();
        var start = h.Now;
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(start, Assert.Single(sent));

        volume.FreeMb = 5120;
        pvs.PvsSizeMb = 9216;
        h.Now = start.AddMinutes(8);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Single(sent);

        for (var minute = 9; minute <= 60; minute++)
        {
            h.Now = start.AddMinutes(minute);
            await engine.EvaluateServerAsync(Harness.Snapshot());
        }

        Assert.Equal(2, sent.Count);
        Assert.InRange(sent[1], start.AddMinutes(15), start.AddMinutes(20));
    }

    /// <summary>#14601: a Critical that rises from a Warning the channel's cooldown held still passes both cooldowns.</summary>
    [Fact]
    public async Task VolumeCritical_AfterAHeldWarning_IsSentAtOnce()
    {
        var h = new Harness();
        h.Settings.LowDiskEnabled = true;
        h.Settings.CooldownMinutes = 5;
        var sent = new List<DateTime>();
        h.Deliverer.Report = HoldingChannel(h, sent);
        var volume = new VolumeFreeSpaceInfo { MountPoint = "D:\\", TotalMb = 102400, FreeMb = 9216 };
        h.Adapter.Volumes.Add(volume);
        var engine = h.Build();
        var start = h.Now;
        foreach (var (minute, freeMb) in new[] { (0, 9216), (3, 51200), (6, 9216), (8, 1024) })
        {
            h.Now = start.AddMinutes(minute);
            volume.FreeMb = freeMb;
            await engine.EvaluateServerAsync(Harness.Snapshot());
        }

        Assert.Equal(start, Assert.Single(sent));
        Assert.Equal(3, h.Deliverer.Outcomes.Count);
        Assert.True(h.Deliverer.Outcomes[2].Context!.EscalationBypassesCooldown);
    }

    /// <summary>Sets what one alert reads: its condition stands (true), a usable reading without it (false), or no reading (null).</summary>
    private static void SetReading(Harness h, string metric, bool? stands)
    {
        var at = h.Now.AddSeconds(-10);
        var runs = Enumerable.Range(0, 12).Select(i => at.AddMinutes(-i)).ToList();
        var a = h.Adapter;
        switch (metric)
        {
            case "Long-Running Job":
                h.Settings.LongRunningJobEnabled = true;
                a.AnomalousJobs.Clear();
                if (stands == true)
                {
                    a.AnomalousJobs.Add(new AnomalousJobInfo
                    {
                        JobName = "Nightly ETL", JobId = "job-1", StartTime = new DateTime(2026, 7, 1, 11, 0, 0),
                        CurrentDurationSeconds = 3600, AvgDurationSeconds = 900, PercentOfAverage = 400, NewestSampleUtc = at
                    });
                }

                break;
            case DatabaseStateTokens.MetricName:
                h.Settings.DatabaseStateEnabled = true;
                a.DatabaseStates.Clear();
                if (stands == true)
                {
                    a.DatabaseStates.Add(new DatabaseStateInfo
                    {
                        DatabaseName = "Archive", StateDesc = "OFFLINE", ExpectedState = "ONLINE",
                        LastAlertedState = h.StateStore.DatabaseStateAlerted.Count > 0 ? "OFFLINE" : ""
                    });
                }

                break;
            case "Long-Running Query":
                h.Settings.LongRunningQueryEnabled = true;
                a.LongRunning.Clear();
                if (stands == true)
                {
                    a.LongRunning.Add(new LongRunningQueryInfo
                    {
                        SessionId = 71, DatabaseName = "Db", QueryText = "SELECT 1", ElapsedSeconds = 2159, CpuTimeMs = 1000,
                        QueryHash = "0x9AAF0129E4E9AD07", NewestSampleUtc = at
                    });
                }

                break;
            case "Volume Free Space":
                h.Settings.LowDiskEnabled = true;
                a.Volumes.Clear();
                a.Volumes.Add(new VolumeFreeSpaceInfo { MountPoint = "D:\\", TotalMb = 102400, FreeMb = stands == true ? 5120 : 51200 });
                break;
            case "Version Store (PVS)":
                h.Settings.PvsEnabled = true;
                a.PvsDatabases.Clear();
                a.PvsDatabases.Add(new PvsPressureInfo { DatabaseName = "shop", PvsSizeMb = stands == true ? 6144 : 100, DatabaseDataSizeMb = 10240 });
                break;
            case "Database File Growth":
                h.Settings.FileGrowthEnabled = true;
                a.Files.Clear();
                if (stands is { } growing)
                {
                    a.Files.Add(new DatabaseFileGrowthInfo
                    {
                        DatabaseName = "tempdb", FileName = "tempdev", PhysicalName = @"D:\data\tempdev.mdf", FileTypeDesc = "ROWS",
                        TotalSizeMb = 90_000, GrowthMb = growing ? 20_480 : 0, GrowthWindowMinutes = 60,
                        VolumeMountPoint = @"D:\", VolumeTotalMb = 4_000_000, VolumeFreeMb = 3_000_000, ObservedAtUtc = at
                    });
                }

                break;
            case "Poison Wait":
                h.Settings.PoisonWaitEnabled = true;
                a.PoisonWaits.Clear();
                if (stands is { } waiting)
                {
                    a.PoisonWaits.Add(Poison(waiting ? 600_000 : 0, waits: waiting ? 300_000 : 0, collected: at));
                }

                break;
            case RunnableQueueEvaluator.MetricName:
                h.Settings.RunnableQueueEnabled = true;
                a.RunnableQueue.Clear();
                if (stands is { } queued)
                {
                    a.RunnableQueue.AddRange(runs.Take(5).Select(r => new RunnableQueueSample(r, queued ? 20 : 1, queued ? 80 : 4, 4)));
                }

                break;
            case WaitPileupEvaluator.MetricName:
                h.Settings.WaitPileupEnabled = true;
                a.WaitPileup = stands is not { } piled
                    ? WaitPileupWindow.Empty
                    : new WaitPileupWindow(runs, piled ? runs.ConvertAll(r => new WaitPileupCount(r.AddSeconds(-2), "CLR_MANUAL_EVENT", "Db", 50)) : []);
                break;
            case AttentionEvaluator.MetricName:
                h.Settings.ClientTimeoutsEnabled = true;
                a.Attention = stands is not { } timingOut
                    ? AttentionWindow.Empty
                    : timingOut ? AttentionAlertTests.StormWindow(h.Now, 600) : AttentionAlertTests.Window(runs);
                break;
            default:
                throw new ArgumentOutOfRangeException(nameof(metric), metric, null);
        }
    }

    /// <summary>A second engine over a history that holds this alert's page, <paramref name="age"/> old and still open. Its first
    /// check has no reading where the alert can have none.</summary>
    private static async Task<(Harness H, AlertEngine Engine)> RestartOverAnOpenPageAsync(
        string metric, TimeSpan age, Func<bool>? readFails = null)
    {
        var h = new Harness();
        SetReading(h, metric, stands: true);
        await h.Build().EvaluateServerAsync(Harness.Snapshot());
        var page = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(metric, page.MetricName);
        h.Deliverer.Outcomes.Clear();

        var context = page.Context is null ? null : AlertContextSerializer.Serialize(page.Context);
        var fire = new AlertHistoryFire(
            h.Now - age, page.NumericCurrentValue ?? 0, page.Subject is null ? context : AlertResolutionRecords.FireContextJson(context, page.Subject));
        h.OpenFireReader = (q, _) => readFails?.Invoke() == true
            ? throw new TimeoutException("history read")
            : Task.FromResult(q.MetricName == metric ? AlertHistoryStanding.Of(fire) : AlertHistoryStanding.Empty);
        var engine = h.Build();
        if (metric is "Database File Growth" or "Poison Wait" or RunnableQueueEvaluator.MetricName or WaitPileupEvaluator.MetricName or AttentionEvaluator.MetricName)
        {
            await SweepAsync(h, engine, metric, stands: null);
        }

        return (h, engine);
    }

    private static async Task SweepAsync(Harness h, AlertEngine engine, string metric, bool? stands)
    {
        h.Now = h.Now.AddMinutes(1);
        SetReading(h, metric, stands);
        await engine.EvaluateServerAsync(Harness.Snapshot());
    }

    public static TheoryData<string> TakenOverAlerts => new()
    {
        "Long-Running Job", DatabaseStateTokens.MetricName, "Long-Running Query", "Volume Free Space", "Version Store (PVS)",
        "Database File Growth", "Poison Wait", RunnableQueueEvaluator.MetricName, WaitPileupEvaluator.MetricName, AttentionEvaluator.MetricName,
    };

    /// <summary>#14601: after a start, an alert whose condition is gone sends its clear. When its page is over 7 days old the clear is only recorded.</summary>
    [Theory]
    [MemberData(nameof(TakenOverAlerts))]
    public async Task OpenPageFromBeforeTheStart_ConditionGone_ClearsOnlyWhenRecent(string metric)
    {
        foreach (var (age, clears) in new[] { (TimeSpan.FromHours(1), 1), (TimeSpan.FromDays(8), 0) })
        {
            var (h, engine) = await RestartOverAnOpenPageAsync(metric, age);
            for (var i = 0; i < 3; i++)
            {
                await SweepAsync(h, engine, metric, stands: false);
            }

            Assert.Empty(h.Deliverer.Outcomes);
            var clear = Assert.Single(h.Resolutions);
            Assert.True((clears == 0) == clear.ReachedNobody, $"{metric}, page {age.TotalHours} hours old: shown {!clear.ReachedNobody}");
            Assert.Equal(clear.ReachedNobody, AlertResolutionRecords.BuildResolutionRecord(clear).Muted);
        }
    }

    /// <summary>#14601: an old page whose condition still stands at the first look is taken over, and its later clear is sent.</summary>
    [Theory]
    [MemberData(nameof(TakenOverAlerts))]
    public async Task OldOpenPageFromBeforeTheStart_ConditionStands_SendsItsLaterClear(string metric)
    {
        var (h, engine) = await RestartOverAnOpenPageAsync(metric, TimeSpan.FromDays(8));
        await SweepAsync(h, engine, metric, stands: true);
        Assert.Empty(h.Resolutions);
        /* The other alerts repeat a standing condition after their cooldown, which an 8 day old page is past. */
        if (metric is "Volume Free Space" or "Version Store (PVS)" or DatabaseStateTokens.MetricName)
        {
            Assert.Empty(h.Deliverer.Outcomes);
        }

        for (var i = 0; i < 3; i++)
        {
            await SweepAsync(h, engine, metric, stands: false);
        }

        var clear = Assert.Single(h.Resolutions);
        Assert.Equal(metric, clear.MetricName);
        Assert.False(clear.ReachedNobody);
    }

    /// <summary>#14601: a history read that first works after this process sent its own page does not make that page an old one.</summary>
    [Theory]
    [InlineData("Database File Growth")]
    [InlineData(WaitPileupEvaluator.MetricName)]
    public async Task OldOpenPage_ReadOnlyAfterANewPage_TheNewPageStillGetsItsClear(string metric)
    {
        var failing = true;
        var (h, engine) = await RestartOverAnOpenPageAsync(metric, TimeSpan.FromDays(8), () => failing);
        await SweepAsync(h, engine, metric, stands: true);
        Assert.Equal(metric, Assert.Single(h.Deliverer.Outcomes).MetricName);

        failing = false;
        for (var i = 0; i < 3; i++)
        {
            await SweepAsync(h, engine, metric, stands: false);
        }

        var clear = Assert.Single(h.Resolutions);
        Assert.Equal(metric, clear.MetricName);
        Assert.False(clear.ReachedNobody);
    }

    [Fact]
    public async Task Deadlock_EveryChannelFailed_KeepsTheWatermarkAtItsPreFireValue_AndTheRetryFiresAtTheSameCount()
    {
        var h = new Harness();
        h.Settings.DeadlockEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Deliverer.Report = _ => FailedByEmail();
        var engine = h.Build();

        h.Adapter.Deadlocks.Add(DeadlockRow());
        await engine.EvaluateServerAsync(Harness.Snapshot());
        var first = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("1", first.CurrentValue);

        /* Nothing reached an operator, so nothing is used up: the saved watermark is back at its pre-fire
           value (the fire's own save of 1 is followed by a save of 0). */
        Assert.Equal(0, h.StateStore.EdgeWatermarks[(Key, AlertEngine.DeadlockWatermarkMetric)]);
        Assert.Equal((Key, AlertEngine.DeadlockWatermarkMetric, 0), h.StateStore.SavedEdge[^1]);

        h.Now = h.Now.AddSeconds(30);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        /* The retry sweep sees the count above the watermark and fires again at the same count. */
        h.Now = h.Now.AddSeconds(31);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Equal("1", h.Deliverer.Outcomes[1].CurrentValue);

        /* Delivery works again: the third fire delivers and the watermark advances, as it always did. */
        h.Deliverer.Report = _ => DeliveredByWebhook();
        h.Now = h.Now.AddSeconds(121);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(3, h.Deliverer.Outcomes.Count);
        Assert.Equal(1, h.StateStore.EdgeWatermarks[(Key, AlertEngine.DeadlockWatermarkMetric)]);

        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(3, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task Deadlock_EveryChannelFailed_AnEngineStartedAfterwardsStillAnnouncesIt()
    {
        /* The saved watermark, not just the in-memory one, went back: an engine that seeds from the store
           after a restart is not told the deadlock was already announced. */
        var h = new Harness();
        h.Settings.DeadlockEnabled = true;
        h.Deliverer.Report = _ => FailedByWebhook();

        h.Adapter.Deadlocks.Add(DeadlockRow());
        await h.Build().EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddMinutes(1);
        await h.Build().EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task Blocking_EveryChannelFailed_PutsBackThePriorWatermark_AndTheRetryFiresAtTheSameCount()
    {
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.CooldownMinutes = 5;
        var engine = h.Build();

        /* One blocked session is announced and delivered (null report: unreported reads as delivered). */
        h.Adapter.Blocking.Add(BlockingRow(55));
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(1, h.StateStore.EdgeWatermarks[(Key, AlertEngine.BlockingWatermarkMetric)]);

        /* A second arrives while delivery is down. The fire moves the watermark to 2 and saves it, and
           the failure puts it back to the 1 the operator was actually told about. */
        h.Deliverer.Report = _ => FailedByWebhook();
        h.Adapter.Blocking.Add(LaterBlockingRow(77));
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Equal("2", h.Deliverer.Outcomes[1].CurrentValue);
        Assert.Equal(1, h.StateStore.EdgeWatermarks[(Key, AlertEngine.BlockingWatermarkMetric)]);
        Assert.Contains((Key, AlertEngine.BlockingWatermarkMetric, 2), h.StateStore.SavedEdge);
        Assert.Equal((Key, AlertEngine.BlockingWatermarkMetric, 1), h.StateStore.SavedEdge.Last(s => s.Metric == AlertEngine.BlockingWatermarkMetric));

        h.Now = h.Now.AddSeconds(30);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);

        h.Now = h.Now.AddSeconds(31);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(3, h.Deliverer.Outcomes.Count);
        Assert.Equal("2", h.Deliverer.Outcomes[2].CurrentValue);

        /* Delivered: the watermark advances to 2 and the lingering count stays quiet. */
        h.Deliverer.Report = _ => DeliveredByWebhook();
        h.Now = h.Now.AddSeconds(121);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(4, h.Deliverer.Outcomes.Count);
        Assert.Equal(2, h.StateStore.EdgeWatermarks[(Key, AlertEngine.BlockingWatermarkMetric)]);

        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(4, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task Blocking_EveryChannelFailed_AnEngineStartedAfterwardsStillAnnouncesIt()
    {
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Deliverer.Report = _ => FailedByEmail();

        h.Adapter.Blocking.Add(BlockingRow(55));
        await h.Build().EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddMinutes(1);
        await h.Build().EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    /* ---------------- #4752: the five families the first pass left out ---------------- */

    [Fact]
    public async Task FileGrowth_EveryChannelFailed_IsTriedAgainOnTheSameObservation_AfterAMinute()
    {
        /* A rise-only file (2% of a 4 TB volume, under the level gate) fires once per hourly observation, and
           that observation's stamp is written before delivery. A fire nobody received puts the file's prior
           memory back (none, the first time), so the retry still reads the observation as news. Left in place,
           the stamp would make the retry sweep find nothing to send, and the file would stay silent for the
           whole cooldown. */
        var h = new Harness();
        h.Settings.FileGrowthEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Now = HourlyCollection0.AddSeconds(40);
        h.Adapter.Files.Add(RiseOnlyFile(HourlyCollection0));
        h.Deliverer.Report = _ => FailedByEmail();
        var engine = h.Build();

        async Task<int> SweepAfterAsync(TimeSpan wait)
        {
            h.Now = h.Now.Add(wait);
            await engine.EvaluateServerAsync(Harness.Snapshot());
            return h.Deliverer.Outcomes.Count;
        }

        Assert.Equal(1, await SweepAfterAsync(TimeSpan.Zero));
        Assert.Equal(1, await SweepAfterAsync(TimeSpan.FromSeconds(30)));
        Assert.Equal(2, await SweepAfterAsync(TimeSpan.FromSeconds(31)));
        Assert.Equal(h.Deliverer.Outcomes[0].ShortMessage, h.Deliverer.Outcomes[1].ShortMessage);

        /* Second failure in a row: two minutes. */
        Assert.Equal(2, await SweepAfterAsync(TimeSpan.FromSeconds(119)));

        /* The channel works again. The third fire delivers... */
        h.Deliverer.Report = _ => DeliveredByWebhook();
        Assert.Equal(3, await SweepAfterAsync(TimeSpan.FromSeconds(2)));

        /* ...and a delivered fire waits the whole cooldown: the next hour's observation is held until it is up. */
        h.Adapter.Files.Clear();
        h.Adapter.Files.Add(RiseOnlyFile(HourlyCollection1));
        Assert.Equal(3, await SweepAfterAsync(TimeSpan.FromSeconds(61)));
        Assert.Equal(3, await SweepAfterAsync(TimeSpan.FromSeconds(238)));
        Assert.Equal(4, await SweepAfterAsync(TimeSpan.FromSeconds(2)));
    }

    [Fact]
    public async Task FileGrowth_EveryChannelFailedOnANewerObservation_PutsBackTheObservationTheOperatorWasLastTold()
    {
        var h = new Harness();
        h.Settings.FileGrowthEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Now = HourlyCollection0.AddSeconds(40);
        h.Adapter.Files.Add(RiseOnlyFile(HourlyCollection0));
        var engine = h.Build();

        /* The first hour's rise is announced and delivered (null report: unreported reads as delivered). */
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        /* The next hour's is news, and delivery is down: it retries a minute later, and the retry is still
           news because the stamp went back to the first hour's rather than staying on the second's. */
        h.Deliverer.Report = _ => FailedByWebhook();
        h.Adapter.Files.Clear();
        h.Adapter.Files.Add(RiseOnlyFile(HourlyCollection1));
        h.Now = HourlyCollection1.AddSeconds(40);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);

        h.Now = h.Now.AddSeconds(61);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(3, h.Deliverer.Outcomes.Count);

        /* Delivered: now the second hour is reported, and the same observation stays quiet. */
        h.Deliverer.Report = _ => DeliveredByWebhook();
        h.Now = h.Now.AddSeconds(121);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(4, h.Deliverer.Outcomes.Count);

        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(4, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task AnomalousJob_EveryChannelFailed_IsTriedAgainForTheSameRun_AfterAMinute()
    {
        /* The cooldown is per RUN, and each sweep drops a run's stamp once the cooldown has passed. The
           back-dated stamp of a fire nobody received reaches that point a minute later, so the retry is the
           same run's with no second marker to put back. */
        var h = new Harness();
        h.Settings.LongRunningJobEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Deliverer.Report = _ => FailedByWebhook();
        var engine = h.Build();

        h.Adapter.AnomalousJobs.Add(new AnomalousJobInfo
        {
            JobName = "Nightly ETL", JobId = "job-1", StartTime = new DateTime(2026, 7, 1, 11, 0, 0),
            CurrentDurationSeconds = 3600, AvgDurationSeconds = 900, PercentOfAverage = 400
        });

        async Task<int> SweepAfterAsync(TimeSpan wait)
        {
            h.Now = h.Now.Add(wait);
            await engine.EvaluateServerAsync(Harness.Snapshot());
            return h.Deliverer.Outcomes.Count;
        }

        Assert.Equal(1, await SweepAfterAsync(TimeSpan.Zero));
        Assert.Equal(1, await SweepAfterAsync(TimeSpan.FromSeconds(30)));
        Assert.Equal(2, await SweepAfterAsync(TimeSpan.FromSeconds(31)));
        Assert.Equal("Nightly ETL at 400% of avg (60m)", h.Deliverer.Outcomes[1].ShortMessage);
        Assert.Equal(h.Deliverer.Outcomes[0].ShortMessage, h.Deliverer.Outcomes[1].ShortMessage);

        /* Second failure in a row: two minutes. */
        Assert.Equal(2, await SweepAfterAsync(TimeSpan.FromSeconds(119)));

        /* The channel works again. The third fire delivers, and that run then waits the whole cooldown. */
        h.Deliverer.Report = _ => DeliveredByWebhook();
        Assert.Equal(3, await SweepAfterAsync(TimeSpan.FromSeconds(2)));
        Assert.Equal(3, await SweepAfterAsync(TimeSpan.FromSeconds(61)));
        Assert.Equal(3, await SweepAfterAsync(TimeSpan.FromSeconds(238)));
        Assert.Equal(4, await SweepAfterAsync(TimeSpan.FromSeconds(2)));
    }

    [Fact]
    public async Task FailedJobs_EveryChannelFailed_PutsBackThePriorWatermark_AndTheRetryFiresForTheSameFailure()
    {
        var h = new Harness();
        h.Settings.FailedJobEnabled = true;
        h.Settings.CooldownMinutes = 5;
        var engine = h.Build(withFailedJobsFetcher: true);

        /* One failure is announced and delivered (null report: unreported reads as delivered). */
        var firstFailure = new DateTime(2026, 7, 1, 6, 55, 0); /* server-local, Kind-Unspecified */
        h.FailedJobs.Add(new FailedJobInfo { JobName = "Backup.Full", JobId = "j1", RunDateTime = firstFailure, StepId = 2, StepName = "Backup", Message = "disk full" });
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(firstFailure, h.StateStore.FailedJobWatermarks[Key]);

        /* A newer one arrives while delivery is down. The fire moves the in-memory watermark to it, and the
           failure puts back the one the operator was actually told about. The saved watermark is written
           only after a delivery, so it never held the newer time and the fire made no save call at all. */
        var secondFailure = firstFailure.AddMinutes(30);
        h.Deliverer.Report = _ => FailedByWebhook();
        h.FailedJobs.Insert(0, new FailedJobInfo { JobName = "Index.Rebuild", JobId = "j2", RunDateTime = secondFailure });
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.DoesNotContain((Key, secondFailure), h.StateStore.SavedFailedJob);
        Assert.Equal((Key, firstFailure), Assert.Single(h.StateStore.SavedFailedJob));
        Assert.Equal(firstFailure, h.StateStore.FailedJobWatermarks[Key]);

        h.Now = h.Now.AddSeconds(30);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);

        /* The retry sees the newest failure above the watermark and announces it again. */
        h.Now = h.Now.AddSeconds(31);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(3, h.Deliverer.Outcomes.Count);
        Assert.Equal(h.Deliverer.Outcomes[1].ShortMessage, h.Deliverer.Outcomes[2].ShortMessage);

        /* Second failure in a row: two minutes. */
        h.Now = h.Now.AddSeconds(119);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(3, h.Deliverer.Outcomes.Count);

        /* Delivery works again: the fourth fire delivers and the watermark advances, as it always did. */
        h.Deliverer.Report = _ => DeliveredByWebhook();
        h.Now = h.Now.AddSeconds(2);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(4, h.Deliverer.Outcomes.Count);
        Assert.Equal(secondFailure, h.StateStore.FailedJobWatermarks[Key]);

        /* Only the two delivered fires saved anything: the two that no channel received made no save call. */
        Assert.Equal(new[] { (Key, firstFailure), (Key, secondFailure) }, h.StateStore.SavedFailedJob);

        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(4, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task FailedJobs_EveryChannelFailedOnTheFirstFire_NeverSavesTheWatermark_AndTheRetryFiresInThisProcess()
    {
        var h = new Harness();
        h.Settings.FailedJobEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Deliverer.Report = _ => FailedByEmail();
        var engine = h.Build(withFailedJobsFetcher: true);

        var failure = new DateTime(2026, 7, 1, 6, 55, 0);
        h.FailedJobs.Add(new FailedJobInfo { JobName = "Backup.Full", JobId = "j1", RunDateTime = failure, StepId = 2, StepName = "Backup", Message = "disk full" });

        async Task<int> SweepAfterAsync(TimeSpan wait)
        {
            h.Now = h.Now.Add(wait);
            await engine.EvaluateServerAsync(Harness.Snapshot());
            return h.Deliverer.Outcomes.Count;
        }

        Assert.Equal(1, await SweepAfterAsync(TimeSpan.Zero));

        /* There was no prior value to put back, and none is needed: the saved watermark is written only
           after a delivery, so this fire never sent the failure's time anywhere. The in-memory entry is
           removed, which is why the retry below still happens in this process. */
        Assert.Empty(h.StateStore.SavedFailedJob);
        Assert.False(h.StateStore.FailedJobWatermarks.ContainsKey(Key));

        Assert.Equal(1, await SweepAfterAsync(TimeSpan.FromSeconds(30)));
        Assert.Equal(2, await SweepAfterAsync(TimeSpan.FromSeconds(31)));
        Assert.Equal(h.Deliverer.Outcomes[0].ShortMessage, h.Deliverer.Outcomes[1].ShortMessage);
        Assert.Empty(h.StateStore.SavedFailedJob);

        /* Delivered on the next try: the same failure is then reported for good, and saved once. */
        h.Deliverer.Report = _ => DeliveredByWebhook();
        Assert.Equal(3, await SweepAfterAsync(TimeSpan.FromSeconds(121)));
        Assert.Equal((Key, failure), Assert.Single(h.StateStore.SavedFailedJob));
        Assert.Equal(3, await SweepAfterAsync(TimeSpan.FromMinutes(6)));
    }

    /// <summary>
    /// #4752: with no earlier watermark a fire nobody received has nothing to put back, and the saved
    /// watermark used to keep the failure's time anyway. A restart inside the retry delay then read that
    /// failure as already announced, and no channel ever carried it. The save now follows a delivery, so a
    /// new engine over the same saved state finds no watermark and fires.
    /// </summary>
    [Fact]
    public async Task FailedJobs_EveryChannelFailedOnTheFirstFire_ARestartBeforeTheRetry_StillAnnouncesTheFailure()
    {
        var h = new Harness();
        h.Settings.FailedJobEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Deliverer.Report = _ => FailedByEmail();
        var engine = h.Build(withFailedJobsFetcher: true);

        var failure = new DateTime(2026, 7, 1, 6, 55, 0);
        h.FailedJobs.Add(new FailedJobInfo { JobName = "Backup.Full", JobId = "j1", RunDateTime = failure, StepId = 2, StepName = "Backup", Message = "disk full" });
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        /* The process restarts inside the retry delay: a new engine over the SAME state store, with every
           in-memory watermark and cooldown clock gone. Its first sweep seeds from what was saved. */
        h.Deliverer.Report = _ => DeliveredByWebhook();
        h.Now = h.Now.AddSeconds(10);
        var restarted = h.Build(withFailedJobsFetcher: true);
        await restarted.EvaluateServerAsync(Harness.Snapshot());

        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Equal(h.Deliverer.Outcomes[0].ShortMessage, h.Deliverer.Outcomes[1].ShortMessage);
        Assert.Equal((Key, failure), Assert.Single(h.StateStore.SavedFailedJob));

        /* Delivered this time, so the restarted engine does not announce it a third time. */
        h.Now = h.Now.AddMinutes(6);
        await restarted.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    /// <summary>
    /// #4752: a fire that a channel delivered saves the watermark exactly once, and the value is the newest
    /// failure's run time (the maximum, not whichever row the fetcher listed first). The same failure
    /// lingering in the lookback window on the next sweep saves nothing more.
    /// </summary>
    [Fact]
    public async Task FailedJobs_ADeliveredFire_SavesTheWatermarkOnce_WithTheNewestFailuresTime()
    {
        var h = new Harness();
        h.Settings.FailedJobEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Deliverer.Report = _ => DeliveredByWebhook();
        var engine = h.Build(withFailedJobsFetcher: true);

        var oldest = new DateTime(2026, 7, 1, 6, 10, 0);
        var newest = new DateTime(2026, 7, 1, 6, 55, 0);
        var middle = new DateTime(2026, 7, 1, 6, 30, 0);
        h.FailedJobs.Add(new FailedJobInfo { JobName = "Backup.Full", JobId = "j1", RunDateTime = oldest, StepId = 2, StepName = "Backup", Message = "disk full" });
        h.FailedJobs.Add(new FailedJobInfo { JobName = "Index.Rebuild", JobId = "j2", RunDateTime = newest });
        h.FailedJobs.Add(new FailedJobInfo { JobName = "Stats.Update", JobId = "j3", RunDateTime = middle });

        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal((Key, newest), Assert.Single(h.StateStore.SavedFailedJob));

        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);
        Assert.Single(h.StateStore.SavedFailedJob);
    }

    /// <summary>
    /// #4752: a fire where every channel failed, with a watermark already saved, leaves that watermark
    /// exactly as it was and makes no save call. The new value never reached the saved state, so there is
    /// nothing to put back there.
    /// </summary>
    [Fact]
    public async Task FailedJobs_EveryChannelFailed_WithAnEarlierWatermark_LeavesTheSavedWatermarkAlone_AndMakesNoSaveCall()
    {
        var h = new Harness();
        h.Settings.FailedJobEnabled = true;
        h.Settings.CooldownMinutes = 5;
        var engine = h.Build(withFailedJobsFetcher: true);

        var firstFailure = new DateTime(2026, 7, 1, 6, 55, 0);
        h.FailedJobs.Add(new FailedJobInfo { JobName = "Backup.Full", JobId = "j1", RunDateTime = firstFailure, StepId = 2, StepName = "Backup", Message = "disk full" });
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal((Key, firstFailure), Assert.Single(h.StateStore.SavedFailedJob));

        h.StateStore.SavedFailedJob.Clear();
        h.Deliverer.Report = _ => FailedByWebhook();
        h.FailedJobs.Insert(0, new FailedJobInfo { JobName = "Index.Rebuild", JobId = "j2", RunDateTime = firstFailure.AddMinutes(30) });
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Empty(h.StateStore.SavedFailedJob);
        Assert.Equal(firstFailure, h.StateStore.FailedJobWatermarks[Key]);
    }

    /// <summary>
    /// #4752: the save is gated on a channel failing, not on the mute. A muted fire attempts no channel, so
    /// it is not "every channel failed" and it saves the watermark, as it did before the save moved after
    /// the fire.
    /// </summary>
    [Fact]
    public async Task FailedJobs_AMutedFire_StillSavesTheWatermark()
    {
        var h = new Harness();
        h.Settings.FailedJobEnabled = true;
        h.Muted = true;
        h.Deliverer.Report = _ => MutedNothingAttempted();
        var engine = h.Build(withFailedJobsFetcher: true);

        var failure = new DateTime(2026, 7, 1, 6, 55, 0);
        h.FailedJobs.Add(new FailedJobInfo { JobName = "Backup.Full", JobId = "j1", RunDateTime = failure, StepId = 2, StepName = "Backup", Message = "disk full" });
        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.True(Assert.Single(h.Deliverer.Outcomes).Muted);
        Assert.Equal((Key, failure), Assert.Single(h.StateStore.SavedFailedJob));
    }

    [Fact]
    public async Task FailedJobs_APartialFailure_OneChannelDelivered_KeepsTheWatermark_AndGetsNoEarlyRetry()
    {
        /* One channel reached an operator, so a retry would send the alert twice down it. */
        var h = new Harness();
        h.Settings.FailedJobEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Deliverer.Report = _ => FailedByEmailButDeliveredByWebhook();
        var engine = h.Build(withFailedJobsFetcher: true);

        var failure = new DateTime(2026, 7, 1, 6, 55, 0);
        h.FailedJobs.Add(new FailedJobInfo { JobName = "Backup.Full", JobId = "j1", RunDateTime = failure, StepId = 2, StepName = "Backup", Message = "disk full" });
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(failure, h.StateStore.FailedJobWatermarks[Key]);

        h.Now = h.Now.AddSeconds(61);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Theory]
    [InlineData("OFFLINE", true)]
    [InlineData("SUSPECT", false)]
    public async Task DatabaseState_EveryChannelFailed_IsTriedAgainAfterAMinute_AndIsNotRecordedAsAnnounced(
        string state, bool edgeTriggered)
    {
        /* An edge-triggered state (a parked OFFLINE) is announced once, and "announced" is what the store
           remembers. Saving that after a fire nobody received would make the retry read the state as told
           already, so the memory is written only when a channel delivered. SUSPECT repeats on the cooldown
           and shows the back-dated clock alone. */
        var h = new Harness();
        h.Settings.DatabaseStateEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Deliverer.Report = _ => FailedByEmail();
        var row = new DatabaseStateInfo { DatabaseName = "Archive", StateDesc = state, ExpectedState = "ONLINE", LastAlertedState = "" };
        h.Adapter.DatabaseStates.Add(row);
        var engine = h.Build();

        async Task<int> SweepAfterAsync(TimeSpan wait)
        {
            h.Now = h.Now.Add(wait);
            /* The real round trip: what the store holds is what the read hands back as the last-announced state. */
            row.LastAlertedState = h.StateStore.Memory.TryGetValue("Archive", out var announced) ? announced : "";
            await engine.EvaluateServerAsync(Harness.Snapshot());
            return h.Deliverer.Outcomes.Count;
        }

        Assert.Equal(1, await SweepAfterAsync(TimeSpan.Zero));
        Assert.Empty(h.StateStore.DatabaseStateAlerted);
        Assert.Equal(1, await SweepAfterAsync(TimeSpan.FromSeconds(30)));
        Assert.Equal(2, await SweepAfterAsync(TimeSpan.FromSeconds(31)));
        Assert.Equal(h.Deliverer.Outcomes[0].ShortMessage, h.Deliverer.Outcomes[1].ShortMessage);
        Assert.Empty(h.StateStore.DatabaseStateAlerted);

        /* Second failure in a row: two minutes. */
        Assert.Equal(2, await SweepAfterAsync(TimeSpan.FromSeconds(119)));

        /* The channel works again. The third fire delivers, and now the state is recorded as announced. */
        h.Deliverer.Report = _ => DeliveredByWebhook();
        Assert.Equal(3, await SweepAfterAsync(TimeSpan.FromSeconds(2)));
        Assert.Contains(h.StateStore.DatabaseStateAlerted, r => r.Db == "Archive" && r.State == state);

        /* A delivered fire waits the whole cooldown. An edge-triggered state is then quiet for as long as it
           lasts; an integrity state repeats once the cooldown is up. */
        Assert.Equal(3, await SweepAfterAsync(TimeSpan.FromSeconds(61)));
        Assert.Equal(3, await SweepAfterAsync(TimeSpan.FromSeconds(238)));
        Assert.Equal(edgeTriggered ? 3 : 4, await SweepAfterAsync(TimeSpan.FromSeconds(2)));
    }

    [Fact]
    public async Task DatabaseState_APartialFailure_OneChannelDelivered_IsRecordedAsAnnounced_AndGetsNoEarlyRetry()
    {
        /* One channel reached an operator, so the state is told and a retry would send it twice down it. */
        var h = new Harness();
        h.Settings.DatabaseStateEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Deliverer.Report = _ => FailedByEmailButDeliveredByWebhook();
        h.Adapter.DatabaseStates.Add(new DatabaseStateInfo { DatabaseName = "Payments", StateDesc = "SUSPECT", ExpectedState = "ONLINE", LastAlertedState = "" });
        var engine = h.Build();

        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);
        Assert.Contains(h.StateStore.DatabaseStateAlerted, r => r.Db == "Payments" && r.State == "SUSPECT");

        h.Now = h.Now.AddSeconds(61);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddMinutes(4);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task ForcePlanFailure_EveryChannelFailed_IsTriedAgainOnTheSameObservation_AfterAMinute()
    {
        /* The page is marked open before delivery. A page nobody received puts that back, so the retry sends the same observation. */
        var h = new Harness();
        h.Settings.ForcePlanFailureEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Now = Collection0418.AddSeconds(53);
        h.Adapter.ForcePlanFailures.Add(ForcePlanRow(Collection0418));
        h.Deliverer.Report = _ => FailedByEmail();
        var engine = h.Build();
        await HoldTheFirstForcePlanFailureAsync(h, engine, Collection0402);

        async Task<int> SweepAfterAsync(TimeSpan wait)
        {
            h.Now = h.Now.Add(wait);
            await engine.EvaluateServerAsync(Harness.Snapshot());
            return h.Deliverer.Outcomes.Count;
        }

        Assert.Equal(1, await SweepAfterAsync(TimeSpan.Zero));
        Assert.Equal(1, await SweepAfterAsync(TimeSpan.FromSeconds(30)));
        Assert.Equal(2, await SweepAfterAsync(TimeSpan.FromSeconds(31)));
        Assert.Equal(h.Deliverer.Outcomes[0].ShortMessage, h.Deliverer.Outcomes[1].ShortMessage);

        /* Second failure in a row: two minutes. */
        Assert.Equal(2, await SweepAfterAsync(TimeSpan.FromSeconds(119)));

        /* The channel works again. The third fire delivers... */
        h.Deliverer.Report = _ => DeliveredByWebhook();
        Assert.Equal(3, await SweepAfterAsync(TimeSpan.FromSeconds(2)));

        /* ...and opens the page, so a newer rise sends nothing, also after the cooldown (#14436). */
        h.Adapter.ForcePlanFailures.Clear();
        h.Adapter.ForcePlanFailures.Add(ForcePlanRow(Collection0450, delta: 2, total: 3));
        Assert.Equal(3, await SweepAfterAsync(TimeSpan.FromSeconds(61)));
        Assert.Equal(3, await SweepAfterAsync(TimeSpan.FromSeconds(240)));
    }

    /// <summary>The page failed just before the 24 hours ended, and the next rise comes after them.</summary>
    [Fact]
    public async Task ForcePlanFailure_EveryChannelFailed_PagesAtTheNextRise_AlsoWhenTheDayOfTheFirstFailureIsOver()
    {
        var h = new Harness();
        h.Settings.ForcePlanFailureEnabled = true;
        h.Deliverer.Report = _ => FailedByEmail();
        h.Adapter.ForcePlanFailures.Add(ForcePlanRow(Collection0402));
        var engine = h.Build();
        await HoldTheFirstForcePlanFailureAsync(h, engine, Collection0402);

        var lastOfTheDay = Collection0402.AddHours(24).AddMinutes(-1);
        foreach (var (rise, delivered) in new[] { (lastOfTheDay, false), (lastOfTheDay.AddMinutes(5), true) })
        {
            h.Adapter.ForcePlanFailures.Clear();
            h.Adapter.ForcePlanFailures.Add(ForcePlanRow(rise));
            h.Deliverer.Report = _ => delivered ? DeliveredByWebhook() : FailedByEmail();
            h.Now = rise.AddSeconds(30);
            await engine.EvaluateServerAsync(Harness.Snapshot());
        }

        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.All(h.Deliverer.Outcomes, outcome => Assert.Null(outcome.Hold));
    }

    [Fact]
    public async Task ForcePlanFailure_EveryChannelFailedOnANewerObservation_PutsBackTheObservationTheOperatorWasLastTold()
    {
        var h = new Harness();
        h.Settings.ForcePlanFailureEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Now = Collection0402.AddSeconds(53);
        h.Adapter.ForcePlanFailures.Add(ForcePlanRow(Collection0402));
        var engine = h.Build();

        /* The 04:02 collection is announced and delivered (null report: unreported reads as delivered). */
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        /* The 04:18 one is news, and delivery is down: the retry is a minute later and is still news. */
        h.Deliverer.Report = _ => FailedByWebhook();
        h.Adapter.ForcePlanFailures.Clear();
        h.Adapter.ForcePlanFailures.Add(ForcePlanRow(Collection0418, delta: 2, total: 3));
        h.Now = Collection0418.AddSeconds(53);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);

        h.Now = h.Now.AddSeconds(61);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(3, h.Deliverer.Outcomes.Count);

        /* Delivered: the 04:18 observation is now reported, and the same one stays quiet. */
        h.Deliverer.Report = _ => DeliveredByWebhook();
        h.Now = h.Now.AddSeconds(121);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(4, h.Deliverer.Outcomes.Count);

        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(4, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task Cpu_AFailureLongAfterTheLastOne_StartsTheBackoffOverAtAMinute()
    {
        /* A streak used to end only with a delivery, so CPU that failed twice, cleared, and came back much
           later inherited the count and waited four minutes for its first retry. A failure more than twice the
           cooldown after the last one is failure one again. */
        var h = new Harness();
        h.Settings.CpuEnabled = true;
        h.Settings.CooldownMinutes = 5;
        h.Deliverer.Report = _ => FailedByEmail();
        var engine = h.Build();

        var at = await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 80, samples: AlertEngine.SqlCpuBreachSamples, from: Harness.SampleBase);
        Assert.Single(h.Deliverer.Outcomes);

        /* Failure one waits a minute; failure two, now the second in a row, would wait two. */
        h.Now = h.Now.AddSeconds(61);
        at = await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 80, samples: 1, from: at);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);

        /* The condition clears... */
        at = await DriveCpuAsync(engine, sqlCpu: 20, totalCpu: 40, samples: ((int)AlertEngine.SqlCpuClearHold.TotalMinutes + 1), from: at);
        Assert.Single(h.Resolutions);

        /* ...and comes back eleven minutes after the second failure: more than twice the five-minute cooldown. */
        h.Now = h.Now.AddMinutes(11);
        at = await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 80, samples: AlertEngine.SqlCpuBreachSamples, from: at);
        Assert.Equal(3, h.Deliverer.Outcomes.Count);

        /* That failure is number one again, so its retry is a minute away, not the four a streak of three waits. */
        h.Now = h.Now.AddSeconds(61);
        await DriveCpuAsync(engine, sqlCpu: 70, totalCpu: 80, samples: 1, from: at);
        Assert.Equal(4, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public void FailedSendBackoff_DoublesFromAMinute_AndStopsAtTheCap()
    {
        var backoff = new FailedSendBackoff();
        var cap = TimeSpan.FromMinutes(5);
        var at = new DateTime(2026, 9, 29, 12, 0, 0, DateTimeKind.Utc);

        /* Each failure lands just after the previous retry came due, as a sweep would find it. */
        var failures = 0;
        foreach (var expectedMinutes in new[] { 1, 2, 4, 5, 5, 5 })
        {
            failures++;
            Assert.Equal(TimeSpan.FromMinutes(expectedMinutes), backoff.RecordFailure("High CPU", "srv", at, cap, out var counted));
            Assert.Equal(failures, counted);
            at = at.AddMinutes(expectedMinutes).AddSeconds(1);
        }
    }

    [Fact]
    public void FailedSendBackoff_RecordDelivered_StartsTheStreakOver()
    {
        var backoff = new FailedSendBackoff();
        var cap = TimeSpan.FromMinutes(5);
        var at = new DateTime(2026, 9, 29, 12, 0, 0, DateTimeKind.Utc);

        Assert.Equal(TimeSpan.FromMinutes(1), backoff.RecordFailure("High CPU", "srv", at, cap));
        Assert.Equal(TimeSpan.FromMinutes(2), backoff.RecordFailure("High CPU", "srv", at.AddMinutes(1), cap));
        Assert.Equal(TimeSpan.FromMinutes(4), backoff.RecordFailure("High CPU", "srv", at.AddMinutes(3), cap));

        backoff.RecordDelivered("High CPU", "srv");
        Assert.Equal(0, backoff.TrackedCount);
        Assert.Equal(TimeSpan.FromMinutes(1), backoff.RecordFailure("High CPU", "srv", at.AddMinutes(7), cap));
    }

    [Fact]
    public void FailedSendBackoff_EachFamilyAndKeyIsCountedOnItsOwn()
    {
        var backoff = new FailedSendBackoff();
        var cap = TimeSpan.FromMinutes(5);
        var at = new DateTime(2026, 9, 29, 12, 0, 0, DateTimeKind.Utc);

        Assert.Equal(TimeSpan.FromMinutes(1), backoff.RecordFailure("High CPU", "srv-a", at, cap));
        Assert.Equal(TimeSpan.FromMinutes(2), backoff.RecordFailure("High CPU", "srv-a", at.AddMinutes(1), cap));
        Assert.Equal(TimeSpan.FromMinutes(1), backoff.RecordFailure("High CPU", "srv-b", at.AddMinutes(1), cap));
        Assert.Equal(TimeSpan.FromMinutes(1), backoff.RecordFailure("Deadlocks Detected", "srv-a", at.AddMinutes(1), cap));

        /* A delivery ends one pair's streak and leaves the others' alone. */
        backoff.RecordDelivered("High CPU", "srv-a");
        Assert.Equal(TimeSpan.FromMinutes(2), backoff.RecordFailure("High CPU", "srv-b", at.AddMinutes(3), cap));
        Assert.Equal(TimeSpan.FromMinutes(1), backoff.RecordFailure("High CPU", "srv-a", at.AddMinutes(3), cap));
    }

    [Fact]
    public void FailedSendBackoff_AFailureMoreThanTwiceTheCapAfterTheLastOne_StartsOverAtAMinute()
    {
        var backoff = new FailedSendBackoff();
        var cap = TimeSpan.FromMinutes(5);
        var at = new DateTime(2026, 9, 29, 12, 0, 0, DateTimeKind.Utc);

        backoff.RecordFailure("High CPU", "srv", at, cap);
        backoff.RecordFailure("High CPU", "srv", at.AddMinutes(1), cap);
        Assert.Equal(TimeSpan.FromMinutes(4), backoff.RecordFailure("High CPU", "srv", at.AddMinutes(3), cap));

        /* One tick past twice the cap after the last failure: the streak lapsed. */
        var lapsed = at.AddMinutes(3) + cap + cap + TimeSpan.FromTicks(1);
        Assert.Equal(TimeSpan.FromMinutes(1), backoff.RecordFailure("High CPU", "srv", lapsed, cap, out var failures));
        Assert.Equal(1, failures);
        Assert.Equal(TimeSpan.FromMinutes(2), backoff.RecordFailure("High CPU", "srv", lapsed.AddMinutes(1), cap));
    }

    [Fact]
    public void FailedSendBackoff_AFailureExactlyTwiceTheCapAfterTheLastOne_ContinuesTheStreak()
    {
        var backoff = new FailedSendBackoff();
        var cap = TimeSpan.FromMinutes(5);
        var at = new DateTime(2026, 9, 29, 12, 0, 0, DateTimeKind.Utc);

        backoff.RecordFailure("High CPU", "srv", at, cap);
        backoff.RecordFailure("High CPU", "srv", at.AddMinutes(1), cap);

        Assert.Equal(TimeSpan.FromMinutes(4), backoff.RecordFailure("High CPU", "srv", at.AddMinutes(1) + cap + cap, cap, out var failures));
        Assert.Equal(3, failures);
    }

    [Fact]
    public void FailedSendBackoff_DropsStreaksThatCanNoLongerMatter_WhenTheTableGrows()
    {
        /* A family keyed per run leaves one streak behind for every run that ended undelivered. A streak more
           than twice its cap old is the same as none, so dropping it changes no answer. */
        var backoff = new FailedSendBackoff();
        var cap = TimeSpan.FromMinutes(5);
        var at = new DateTime(2026, 9, 29, 12, 0, 0, DateTimeKind.Utc);

        for (var run = 0; run < 1100; run++)
        {
            backoff.RecordFailure("Long-Running Job", $"srv:job-{run}", at, cap);
        }

        /* All of them are recent enough to matter, so none is dropped. */
        Assert.Equal(1100, backoff.TrackedCount);

        backoff.RecordFailure("Long-Running Job", "srv:job-new", at.AddHours(1), cap);
        Assert.Equal(1, backoff.TrackedCount);
    }

    [Fact]
    public void FailedSendBackoff_EveryChannelFailed_IsTheRuleTheEngineRetriesOn()
    {
        Assert.True(FailedSendBackoff.EveryChannelFailed(FailedByEmail()));
        Assert.True(FailedSendBackoff.EveryChannelFailed(FailedByWebhook()));
        Assert.False(FailedSendBackoff.EveryChannelFailed(FailedByEmailButDeliveredByWebhook()));
        Assert.False(FailedSendBackoff.EveryChannelFailed(DeliveredByWebhook()));
        Assert.False(FailedSendBackoff.EveryChannelFailed(MutedNothingAttempted()));
        Assert.False(FailedSendBackoff.EveryChannelFailed(null));
    }

    [Fact]
    public void FailedSendBackoff_ReportForSplit_EverySendFailed_ReportsAFailedOne()
    {
        var first = FailedByEmail();

        var report = FailedSendBackoff.ReportForSplit(new AlertDelivery?[] { first, FailedByWebhook(), FailedByEmail() });

        Assert.Same(first, report);
        Assert.True(FailedSendBackoff.EveryChannelFailed(report));
    }

    [Fact]
    public void FailedSendBackoff_ReportForSplit_OneSendReachedAChannel_ReportsIt_WhereverItSits()
    {
        /* The split reached a channel, so the engine must not try it again: a retry would page it a second
           time down the channel that worked. A partial failure (one channel delivered) counts as reaching one. */
        var delivered = DeliveredByWebhook();
        var partial = FailedByEmailButDeliveredByWebhook();

        Assert.Same(delivered, FailedSendBackoff.ReportForSplit(new AlertDelivery?[] { FailedByEmail(), delivered, FailedByWebhook() }));
        Assert.Same(delivered, FailedSendBackoff.ReportForSplit(new AlertDelivery?[] { delivered, FailedByEmail() }));
        Assert.Same(delivered, FailedSendBackoff.ReportForSplit(new AlertDelivery?[] { FailedByEmail(), delivered }));
        Assert.Same(partial, FailedSendBackoff.ReportForSplit(new AlertDelivery?[] { FailedByWebhook(), partial }));
        Assert.False(FailedSendBackoff.EveryChannelFailed(FailedSendBackoff.ReportForSplit(new AlertDelivery?[] { FailedByEmail(), delivered })));
    }

    [Fact]
    public void FailedSendBackoff_ReportForSplit_EveryIncidentHeldByTheCooldown_ReportsAHeldOne()
    {
        var held = ThrottledNothingSent();

        var report = FailedSendBackoff.ReportForSplit(new AlertDelivery?[] { held, ThrottledNothingSent() });

        Assert.Same(held, report);
        Assert.True(FailedSendBackoff.HeldByCooldown(report));
        Assert.False(FailedSendBackoff.EveryChannelFailed(report));
        /* #14641: a muted delivery reached nobody, and never stands in for one that is no answer of a rule. */
        var muted = MutedNothingAttempted();
        Assert.Same(muted, FailedSendBackoff.ReportForSplit(new AlertDelivery?[] { muted }));
        Assert.Same(held, FailedSendBackoff.ReportForSplit(new AlertDelivery?[] { muted, held }));
    }

    [Fact]
    public void FailedSendBackoff_ReportForSplit_AFailedSendBesideThrottledOnes_ReportsTheFailure()
    {
        var failed = FailedByWebhook();

        var report = FailedSendBackoff.ReportForSplit(
            new AlertDelivery?[] { ThrottledNothingSent(), failed, MutedNothingAttempted() });

        Assert.Same(failed, report);
        Assert.True(FailedSendBackoff.EveryChannelFailed(report));
    }

    [Fact]
    public void FailedSendBackoff_ReportForSplit_SkipsNullEntries_AndAnEmptySplitReportsNothing()
    {
        var failed = FailedByEmail();
        var delivered = DeliveredByWebhook();

        Assert.Same(failed, FailedSendBackoff.ReportForSplit(new AlertDelivery?[] { null, failed, null }));
        Assert.Same(delivered, FailedSendBackoff.ReportForSplit(new AlertDelivery?[] { null, failed, delivered }));
        Assert.Null(FailedSendBackoff.ReportForSplit(new AlertDelivery?[] { null, null }));
        Assert.Null(FailedSendBackoff.ReportForSplit(Array.Empty<AlertDelivery?>()));
    }

    private static int CountOccurrences(string haystack, string needle)
    {
        int count = 0, index = 0;
        while ((index = haystack.IndexOf(needle, index, StringComparison.OrdinalIgnoreCase)) >= 0)
        {
            count++;
            index += needle.Length;
        }

        return count;
    }
}
