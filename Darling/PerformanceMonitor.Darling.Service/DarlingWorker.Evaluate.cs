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
using System.Data;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Runtime.Versioning;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Hosting.WindowsServices;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using ServerClock = PerformanceMonitor.Analysis.Baselines.ServerClock;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Notifications;
using PerformanceMonitor.PlanAnalysis;

namespace PerformanceMonitor.Darling.Service;

public sealed partial class DarlingWorker
{
    /// <summary>The three global Database Protection ages (#7611) the self-alert evaluator judges against: the stored full backup hours, log backup minutes
    /// and CHECKDB hours, in that order. A named method so a test can drive the seam the evaluator's <c>protectionThresholds</c> lambda calls.</summary>
    internal static DatabaseProtectionGlobalThresholds ProtectionThresholdsOf(DarlingAlertSettings settings) =>
        new(settings.BackupOverdueThresholdHours, settings.LogBackupOverdueThresholdMinutes, settings.CheckDbOverdueThresholdHours);

    /// <summary>
    /// Assembles the Phase-5 shared alert engine over Darling's third-party implementations:
    /// darling.json thresholds/SMTP/webhooks (<see cref="DarlingAlertSettings"/>), the Postgres
    /// collected feeds (<see cref="DarlingAlertReadAdapter"/>), the V3 PG watermark/history/mute
    /// stores, Lite-cadence delivery (<see cref="DarlingAlertDeliverer"/> → the shared
    /// EmailSendCore + WebhookAlertService), a live-msdb failed-jobs fetcher on the monitored
    /// server's own connection, and a resolution hook that logs recovered conditions (the
    /// headless stand-in for Lite's tray "Cleared" toasts).
    /// </summary>
    private AlertEngine BuildAlertEngine(
        DarlingConfig config, List<ServerLoopState> servers,
        DarlingAlertSettings alertSettings, PgAlertHistoryStore historyStore,
        MuteRuleService muteRuleService, DarlingAlertDeliverer deliverer,
        PerformanceMonitor.Darling.Service.Investigations.DarlingDeadlockRollup? deadlockRollup = null)
    {
        var postgres = _postgres!;
        var stateStore = new PgAlertStateStore(postgres, _logger);

        /* The mute service is loaded + owned by the caller (RunCollectionLoopAsync) so a control-plane
           reload can re-LoadAsync() the SAME instance and mute the very next sweep (F16). The engine
           binds its IsAlertMuted delegate, which reads the refreshed cache. The deliverer is hoisted by
           the caller and shared with the Stage 4 self-alerts (same delivery/cooldown/restart-replay). */

        var readAdapter =
            /* #1812: the adapter's snapshot-freshness bound needs the server's EFFECTIVE running_jobs
               cadence — the same resolution the sweep schedules by, reading the live overrides field so
               a control-plane reload reaches the very next check. */
            new DarlingAlertReadAdapter(
                postgres,
                serverId => StoreConfigProvider.ResolveSchedule("running_jobs", serverId, _scheduleOverrides).FrequencyMinutes,
                /* #1839: the same resolution for the blocking snapshot the total-wait gate reads. */
                serverId => StoreConfigProvider.ResolveSchedule("dmv_blocking_snapshot", serverId, _scheduleOverrides).FrequencyMinutes,
                /* #3848: the same process counter the engine takes below, so a read RETRIED inside the
                   adapter and the same read FAILING in the engine's catch arm land in one bucket under one
                   name. Passed explicitly for the same reason the engine's is — a test builds its own. */
                readFailures: AlertReadFailureCounter.Shared,
                /* #4606: the database-state maintenance sequence's own deadlock-retry log. */
                logger: _logger,
                /* #4659: the same fence the collector runner brackets every Query Store write with. */
                queryStoreWriteFence: _queryStoreWriteFence);

        return new AlertEngine(
            alertSettings,
            readAdapter,
            stateStore,
            deliverer,
            muteRuleService.IsAlertMuted,
            digestWindowReason: muteRuleService.DigestWindowReason,
            /* #5642: served from the cache the collection body fills, so the alert pass reads the store and nothing
               else. The live read itself is FetchFailedJobsAsync, called by RefreshMsdbCacheAsync. */
            failedJobsFetcher: (serverKey, lookbackMinutes, ct) =>
                Task.FromResult(ServeFailedJobsFromCache(servers, serverKey, lookbackMinutes)),
            /* #3497: the Long-Running Query card's Agent-job name lookup — the same live-msdb seam shape
               as the failed-jobs feed above, and the same degrade discipline: every failure is an empty
               map, so a denied or broken msdb read costs a card its job NAME and never the card. */
            agentJobStepResolver: (serverKey, keys, ct) =>
                Task.FromResult(ServeStepNamesFromCache(servers, serverKey, keys)),
            resolutionCallback: async (resolution, token) =>
            {
                /* #1681: same shared shape as the firing line the engine's funnel writes, so an engine
                   alert's TRIGGERED and RESOLVED halves pair up in the log. */
                _logger.LogInformation("{Line}",
                    AlertFiringLog.Resolved(resolution.ServerName, resolution.Title, resolution.Message));
                /* Stage 4 parity-gap fix: record a resolved-flavored history row so an operator reviewing
                   alert history sees the paired "Detected" then "Cleared/Resolved" entries (the Dashboard
                   records these explicitly; Darling previously only logged them). #5825: the deliverer also sends the
                   clear to the destinations its delivered fire reached when the store sends resolutions, and records
                   the send on the row. A failed send is recorded, not thrown, and RecordAlertAsync is failure-isolated,
                   so neither can break the sweep. */
                await deliverer.DeliverResolutionAsync(resolution, cancellationToken: token);
            },
            logger: _logger,
            /* #5715 part B: a Warning delivered before a restart still lets the Critical through at once. */
            escalationSeedReader: EscalationSeed.ReaderFor(historyStore),
            /* #7068: a standing Volume Free Space or PVS condition is not announced again after a restart. */
            openFireReader: EscalationSeed.OpenFireReaderFor(historyStore),
            /* #3013: the process counter every swallowed condition read is tallied on. Passed explicitly
               rather than defaulted inside the engine so a test constructs its own and cannot pollute it. */
            readFailures: AlertReadFailureCounter.Shared,
            /* #5916: a threshold held for one server or database. Lite passes none. */
            overrides: _thresholdOverrides,
            deadlockRollup: deadlockRollup);
    }

    /// <summary>
    /// Builds this sweep's <see cref="AlertServerSnapshot"/> and runs the engine for one
    /// server with a runtime (#5642: the live one, else the last known one, so a dropped connection is still
    /// evaluated from the store). The CPU pair mirrors what Lite's overview summary carries (the latest
    /// cpu_utilization_stats sample; total = SQL + other-process, null when no SQL sample);
    /// isOnline is always passed true, which is NOT a statement that the server is connected: the only
    /// consumer is the failed-jobs check, which reads the msdb cache and returns empty once the cache is
    /// stale, so a dropped server yields no failed-jobs fire. Suppression is always false
    /// (headless — suppression is an engine INPUT owned by interactive hosts). Failure-isolated:
    /// a failed sweep logs and retries on the next cadence tick, mirroring the collector loop.
    /// </summary>
    private async Task EvaluateAlertsAsync(
        AlertEngine engine, ServerLoopState server, DarlingConfig config, CancellationToken cancellationToken)
    {
        /* #5642: the live runtime, else the last known one, so a server whose connection dropped is still evaluated from
           the store. Null only for a server that never connected or was removed. */
        var runtime = server.AlertRuntime;
        if (runtime is null)
        {
            return;
        }

        /* #3013: the latest-CPU read is isolated from the sweep it feeds, for TWO reasons that point the
           same way.

           Correctness of the instrument: this read runs on AlertPassCommandTimeoutSeconds and is the
           first store read of the pass, so under the contention #3013 measures it is the first to fail.
           Inside the sweep's try it took engine.EvaluateServerAsync down with it, which meant
           AlertEngine.EvaluateCoreAsync never ran and never recorded its pass - while the catch below
           still recorded a read failure. Numerator up, denominator unchanged, worst exactly when the
           counter matters most. That is a third route to the same defect the PostgreSQL predictor group
           had: not omission and not placement, but REACHABILITY - a pass site that is real and
           correctly placed and simply never entered.

           Correctness of the ALERTING, which is the bigger half: a single failed CPU read aborted the
           whole shared sweep for this server this tick, so blocking, deadlocks, poison waits,
           long-running queries, TempDB, low disk, PVS, file growth, jobs, database state and forced
           plans were none of them evaluated. The snapshot already documents a null CPU pair as a normal
           input ("null when no SQL sample") and CheckCpuAsync gates on alertCpuValue.HasValue, so
           degrading to (null, null) costs this tick its CPU alert and nothing else. */
        double? sqlCpu = null;
        double? totalCpu = null;
        DateTime? cpuSampleTime = null;
        DateTime? cpuSampleUtcOnly = null;
        IReadOnlyList<AlertCpuSample>? recentCpuSamples = null;

        var cpuReadClock = Stopwatch.StartNew();
        try
        {
            (sqlCpu, totalCpu, cpuSampleTime, cpuSampleUtcOnly) = await ReadLatestCpuAsync(runtime.ServerId, cancellationToken);

            /* #5642: the recent samples (15 minutes, at most 32, oldest first) the engine feeds through the persistence
               gate one by one. Inside this same counted block on purpose: it is one more read of the same pass step, so a
               failure of either costs this tick its CPU alert and nothing else, and counts once under the latest-CPU name.
               The clock restarts so a fault here records this read's elapsed, not the first read's too. */
            cpuReadClock.Restart();
            recentCpuSamples = await ReadRecentCpuSamplesAsync(runtime.ServerId, DateTime.UtcNow, cancellationToken);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "[{Server}] Latest-CPU read for the alert pass failed after {ElapsedMs} ms: {Message}",
                server.Config.DisplayName, cpuReadClock.ElapsedMilliseconds, ex.Message);
            _readFailures.RecordReadFailure(
                runtime.ServerId.ToString(CultureInfo.InvariantCulture), LatestCpuReadName, cpuReadClock.ElapsedMilliseconds);
        }

        var sweepReadClock = Stopwatch.StartNew();
        try
        {
            var snapshot = new AlertServerSnapshot(
                runtime.ServerId.ToString(CultureInfo.InvariantCulture),
                runtime.Config.DisplayName,
                /* Not "connected" (#5642): see the method summary. Gates only the cache-backed failed-jobs check. */
                IsOnline: true,
                SqlCpuPercent: sqlCpu,
                TotalCpuPercent: totalCpu,
                IsAzureSqlDb: runtime.Target.IsAzureSqlDb,
                Suppressed: false,
                /* #3282: the gate counts breaching SAMPLES, not sweeps — the sweep runs every 30 s and this
                   sample advances about once a minute, so without the instant a re-read would count twice.
                   #3744: the row's UTC twin where the store has one, the local stamp before V134 — resolved
                   in ReadLatestCpuAsync, compared for equality by the gate. */
                CpuSampleTimeUtc: cpuSampleTime,
                /* The live store set, by store id: after the first seed the store decides which targets are
                   monitored (darling.json is never rewritten), and a target's name is not unique. */
                SeparatelyMonitoredDatabases: AzureMasterScope.SeparatelyMonitoredDatabases(
                    runtime.Target.IsAzureSqlDb,
                    runtime.ServerId.ToString(CultureInfo.InvariantCulture),
                    runtime.Config.Host,
                    runtime.Config.Database,
                    LiveAlertTargets(_registryState.Read()?.Servers)))
            {
                ServerId = runtime.ServerId,
                /* #5642: the true UTC instant of the latest sample (null on a pre-V134 row), the recent samples, and when
                   this connection began collecting. */
                CpuSampleUtcOnly = cpuSampleUtcOnly,
                RecentCpuSamples = recentCpuSamples,
                WatchingSinceUtc = server.WatchingSinceUtc,
                /* F14: the display name is not unique (a blank name falls back to the host, and two registrations
                   can be typed alike), so the dedup keys collided; the fingerprint adds the store id for
                   exactly the names another registration also carries. */
                ServerNameIsShared = ServerNameIsShared(_registryState.Read(), runtime.Config)
            };

            await engine.EvaluateServerAsync(snapshot, cancellationToken);
            sweepReadClock.Restart();

            /* PostgreSQL predictors ride alongside rather than inside the shared engine — see
               IPostgresAlertReadAdapter for why the read contract is separate. Gated on the probed engine,
               so a SQL Server target does not pay for a read it can never satisfy, and Lite never sees any
               of it. Awaited AFTER the shared sweep so an existing SQL Server alert is never delayed by a
               PostgreSQL read. */
            if (runtime.Target.Engine == CollectorTargetEngine.PostgreSql)
            {
                await EvaluatePostgresAlertsAsync(runtime, snapshot, config, cancellationToken);
            }
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "[{Server}] Alert sweep failed after {ElapsedMs} ms: {Message}", server.Config.DisplayName, sweepReadClock.ElapsedMilliseconds, ex.Message);
            _readFailures.RecordReadFailure(
                runtime.ServerId.ToString(CultureInfo.InvariantCulture),
                "shared engine sweep", sweepReadClock.ElapsedMilliseconds);
        }
    }

    /// <summary>#12052, #12096, #12103: the findings judged on a stored capture that the sweep hands back unchanged until the collector stores a newer one, so they page once per capture.</summary>
    private static bool PagesOncePerCapture(string metricName) =>
        metricName == PostgresAlertEvaluator.SequenceExhaustionMetric || metricName == PostgresAlertEvaluator.CronJobFailedMetric
        || metricName == PostgresAlertEvaluator.WalArchivingMetric;

    /// <summary>
    /// The collection time of the row a Tier 0 finding was judged on (#5642): the finding's own database row for
    /// wraparound, its own slot row for slot retention, the winning row for the vacuum horizon. Null when the read
    /// carried none, which gives no age line.
    /// </summary>
    internal static DateTime? Tier0NewestSample(
        PostgresAlertEvaluator.Finding finding,
        IReadOnlyList<PostgresWraparoundAlertInfo>? wraparound,
        PostgresXminHorizonAlertInfo? xmin,
        IReadOnlyList<PostgresSlotAlertInfo>? slots,
        IReadOnlyList<PostgresSequenceAlertInfo>? sequences = null,
        PostgresArchiverAlertInfo? archiver = null,
        IReadOnlyList<PostgresCronFailureAlertInfo>? cronFailures = null) =>
        finding.MetricName switch
        {
            PostgresAlertEvaluator.WraparoundMetric =>
                wraparound?.FirstOrDefault(w => string.Equals(w.DatabaseName, finding.Subject, StringComparison.Ordinal))?.NewestSampleUtc,
            PostgresAlertEvaluator.XminHorizonMetric => xmin?.NewestSampleUtc,
            PostgresAlertEvaluator.SlotRetentionMetric =>
                slots?.FirstOrDefault(sl => string.Equals(sl.SlotName, finding.Subject, StringComparison.Ordinal))?.NewestSampleUtc,
            PostgresAlertEvaluator.SequenceExhaustionMetric =>
                sequences?.FirstOrDefault(sq => string.Equals(
                    $"{sq.DatabaseName}.{sq.SchemaName}.{sq.SequenceName}", finding.Subject, StringComparison.Ordinal))?.NewestSampleUtc,
            PostgresAlertEvaluator.WalArchivingMetric => archiver?.NewestSampleUtc,
            PostgresAlertEvaluator.CronJobFailedMetric =>
                cronFailures?.FirstOrDefault(j => string.Equals(j.Subject, finding.Subject, StringComparison.Ordinal))?.NewestSampleUtc,
            _ => null,
        };

    /// <summary>
    /// Runs after a PostgreSQL family's fire (#4795), the twin of <c>AlertEngine.AfterFire</c> (#4752) for the
    /// six families that fire from this file. They stamp their cooldown BEFORE delivery, so an alert whose
    /// every channel failed (<see cref="FailedSendBackoff.EveryChannelFailed"/>) used to be silent for the
    /// whole cooldown. When it did, this counts the failure in <c>_pgFailedSends</c> and back-dates the stamp
    /// so the cooldown opens again after the streak's delay (a minute, doubling, never more than the
    /// cooldown): every family's check is <c>now - last &gt;= cooldown</c>, so
    /// <c>last = now - cooldown + delay</c> opens exactly <c>delay</c> after this fire, and the next sweep
    /// that still sees the condition fires it again. Any other result (delivered, partly delivered, muted,
    /// throttled, folded, unreported) ends the streak and leaves the stamp alone.
    /// <para>Returns true when every channel failed. The families with a second "already reported" marker
    /// (the deadlock and blocking count watermarks, the poison wait collection time) put it back at their own
    /// call site on true; this method only knows the cooldown.</para>
    /// </summary>
    private bool AfterPgFire(
        string family, ConcurrentDictionary<string, DateTime> stamps, string key, DateTime now,
        TimeSpan cooldown, AlertDelivery? delivery) =>
        AfterPgFireCore(_pgFailedSends, _logger, family, stamps, key, now, cooldown, delivery);

    /// <summary>
    /// The body of <see cref="AfterPgFire"/> as an internal static method, so <c>Darling.Tests</c> can drive it
    /// without a whole <see cref="DarlingWorker"/> (the arms that call it are private and read a live store).
    /// The instance method is a one-line forward that threads <c>_pgFailedSends</c> and <c>_logger</c> through.
    /// </summary>
    internal static bool AfterPgFireCore(
        FailedSendBackoff failedSends, ILogger logger, string family,
        ConcurrentDictionary<string, DateTime> stamps, string key, DateTime now,
        TimeSpan cooldown, AlertDelivery? delivery)
    {
        if (!FailedSendBackoff.EveryChannelFailed(delivery))
        {
            failedSends.RecordDelivered(family, key);
            return false;
        }

        var delay = failedSends.RecordFailure(family, key, now, cooldown, out var failures);
        stamps[key] = now - cooldown + delay;
        logger.LogInformation(
            "Every channel failed for {Family} on {Key} (failure {Failures}); trying again in {Delay}",
            family, key, failures, delay);
        return true;
    }

    /// <summary>
    /// The count watermark a Deadlocks or Blocking fire whose every channel failed leaves behind (#4795): the
    /// value from BEFORE the fire, decayed the way <see cref="RollingCountAlertGate"/> decays it (a watermark
    /// above the current count drops to the count). The gate advances the watermark to the fired count, and the
    /// caller saves it, before delivery; left there, the retry sweep would see no new events and the alert
    /// would stay lost until the count rose. At the pre-fire value the retry sees the count above the
    /// watermark and fires again at the same count. The SQL Server twins do the same (#4752).
    /// </summary>
    internal static int PgUnannouncedWatermark(int preFireWatermark, int count) =>
        Math.Min(preFireWatermark, count);

    /// <summary>
    /// Puts a poison wait subject's last-fired-on collection time back to what it was before a fire (#4795):
    /// the prior time when there was one, no entry when the failed fire was the first. The time was recorded
    /// before delivery, and the retry sweep would otherwise read the same collection as already reported and
    /// never fire on it. Mirrors <c>AlertEngine.RestoreAlertedLevel</c>'s prior-or-remove shape.
    /// </summary>
    internal static void RestorePgPoisonCollectionTime(
        ConcurrentDictionary<string, DateTime> collectionTimes, string key, DateTime? prior)
    {
        if (prior is { } time)
        {
            collectionTimes[key] = time;
        }
        else
        {
            collectionTimes.TryRemove(key, out _);
        }
    }

    /// <summary>
    /// #12103: the pg_cron failed-run read of the PostgreSQL predictor group, failure-isolated like the sequence read. Reads nothing, and returns null, when the
    /// failed job alert is off (the same <c>FailedJobEnabled</c> switch the SQL Server Agent alert has), so a server without pg_cron costs one indexed read of a
    /// plain table and a server with the alert off costs none. The lookback is <c>FailedJobLookbackMinutes</c>, as the Agent alert uses it.
    /// </summary>
    private async Task<List<PostgresCronFailureAlertInfo>?> ReadPgCronFailuresIsolatedAsync(
        DarlingPostgresAlertReadAdapter adapter, ServerRuntime runtime, AlertServerSnapshot snapshot, DarlingConfig config, CancellationToken cancellationToken)
    {
        if (!config.Alerts.FailedJobEnabled)
        {
            return null;
        }

        var readClock = Stopwatch.StartNew();
        try
        {
            return await adapter.GetCronFailuresAsync(
                runtime.ServerId, Math.Clamp(config.Alerts.FailedJobLookbackMinutes, 1, 1440), cancellationToken);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "[{Server}] PostgreSQL pg_cron failed job read failed after {ElapsedMs} ms: {Message}",
                runtime.Config.DisplayName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures.RecordReadFailure(snapshot.ServerKey, "PostgreSQL pg_cron failed job read", readClock.ElapsedMilliseconds);
            return null;
        }
    }

    /// <summary>
    /// #12096: the WAL archiver read of the PostgreSQL predictor group, failure-isolated like the sequence read: a failed or cut-off read records its own elapsed
    /// time and returns null, so the findings read before it still evaluate and deliver.
    /// </summary>
    private async Task<PostgresArchiverAlertInfo?> ReadPgWalArchiverIsolatedAsync(
        DarlingPostgresAlertReadAdapter adapter, ServerRuntime runtime, AlertServerSnapshot snapshot, CancellationToken cancellationToken)
    {
        var readClock = Stopwatch.StartNew();
        try
        {
            return await adapter.GetWalArchiverAsync(runtime.ServerId, cancellationToken);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "[{Server}] PostgreSQL WAL archiver read failed after {ElapsedMs} ms: {Message}",
                runtime.Config.DisplayName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures.RecordReadFailure(snapshot.ServerKey, "PostgreSQL WAL archiver read", readClock.ElapsedMilliseconds);
            return null;
        }
    }

    /// <summary>#12052: per server, the newest capture time and the number of rows stored at it when the sequence headroom was last graded, and the graded list it produced.</summary>
    private readonly ConcurrentDictionary<int, (DateTime Newest, long Rows, List<PostgresSequenceAlertInfo> Graded)> _pgSequenceHeadroomCache = new();

    /// <summary>
    /// #12052: the sequence headroom read of the PostgreSQL predictor group, failure-isolated like the checks that follow the
    /// group: a failed or cut-off read records its own elapsed time and returns null, so the three findings read before it still
    /// evaluate and deliver.
    /// </summary>
    private async Task<List<PostgresSequenceAlertInfo>?> ReadPgSequenceHeadroomIsolatedAsync(
        DarlingPostgresAlertReadAdapter adapter, ServerRuntime runtime, AlertServerSnapshot snapshot, CancellationToken cancellationToken)
    {
        var readClock = Stopwatch.StartNew();
        try
        {
            /* The collector is daily and this sweep runs every 30 seconds, so the week is read again only when the server's newest capture
               moved or more rows landed at it (a run commits each database on its own under one collection time): otherwise the graded list from the last read is still the answer. A server with no capture in the window has none to grade. */
            var newest = await adapter.GetSequenceNewestCaptureAsync(runtime.ServerId, cancellationToken);
            if (newest is not { } captured)
            {
                _pgSequenceHeadroomCache.TryRemove(runtime.ServerId, out _);
                return new List<PostgresSequenceAlertInfo>();
            }

            if (_pgSequenceHeadroomCache.TryGetValue(runtime.ServerId, out var cached) && cached.Newest == captured.Newest && cached.Rows == captured.Rows)
            {
                return cached.Graded;
            }

            var graded = await adapter.GetSequenceHeadroomAsync(runtime.ServerId, cancellationToken);
            _pgSequenceHeadroomCache[runtime.ServerId] = (captured.Newest, captured.Rows, graded);
            return graded;
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "[{Server}] PostgreSQL sequence headroom read failed after {ElapsedMs} ms: {Message}",
                runtime.Config.DisplayName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures.RecordReadFailure(snapshot.ServerKey, "PostgreSQL sequence headroom read", readClock.ElapsedMilliseconds);
            return null;
        }
    }

    /// <summary>
    /// Evaluates the three PostgreSQL Tier 0 outage predictors and delivers whatever fired.
    /// <para>Failure-isolated from the shared sweep on purpose: these are additive signals, and a broken
    /// PostgreSQL read must not cost a server its CPU or blocking alerts. Recording and mute handling stay
    /// with the deliverer, exactly as for an engine-emitted alert, so a PostgreSQL alert lands in the same
    /// history and obeys the same mute rules as every other one. Gated on the master alerts switch before
    /// anything is read or counted, exactly as the engine sweep and the self-alerts are (#3464).</para>
    /// </summary>
    private async Task EvaluatePostgresAlertsAsync(
        ServerRuntime runtime, AlertServerSnapshot snapshot, DarlingConfig config, CancellationToken cancellationToken)
    {
        if (_postgres is null || _alertDeliverer is null)
        {
            return;
        }

        /* #3464: the master-switch gate this path never had. An earlier version of the #3013 comment
           below named the gap and deliberately left it open as "a question about whether the Tier 0
           predictors are deliberately exempt from the switch"; the answer arrived as an incident. The
           switch's own contract (Darling/README.md, the alerts section) says `enabled: false` turns off
           ALL alert evaluation, and the same document is what an operator silencing a fleet is acting on —
           two OTHER families measured delivering through a fleet-wide mute are the subject of #3464, and
           this path had the identical shape: no consult anywhere between the sweep and _alertDeliverer.
           Master-off now means for the predictors what it means for the engine sweep: no reads, no
           evaluation, no history rows, cooldown state frozen where it stands. Before RecordPass, so the
           denominator stays truthful — a pass that never ran is not counted, which is the SAME rule the
           engine (records after its early return) and EvaluateStoreAlertsAsync (returns before recording)
           already follow. */
        if (!config.Alerts.Enabled)
        {
            return;
        }

        /* #3013: the PostgreSQL predictor group is a THIRD alert evaluation pass, and it has to say so
           or a PostgreSQL target's denominator reports two passes for three. One pass for the whole
           group, not one per check: the six checks below are independently failure-isolated exactly as
           AlertEngine's fourteen Check*Async calls are, and those fourteen are one pass. Isolation
           granularity is not pass granularity. Recorded after the guards above because a pass that cannot
           reach the store — or that the master switch stopped before it ran (#3464) — is not one; that is
           parity with both sibling sites, which this comment once had to disclaim. */
        _readFailures.RecordPass(snapshot.ServerKey);

        var readClock = Stopwatch.StartNew();
        try
        {
            /* #12133: the wraparound top table read fails alone inside the adapter, so the finding still fires without its detail. It is logged and counted here, as the
               archiver and sequence reads are. */
            var adapter = new DarlingPostgresAlertReadAdapter(_postgres, (ex, elapsedMs) =>
            {
                _logger.LogError(ex, "[{Server}] PostgreSQL wraparound top table read failed after {ElapsedMs} ms: {Message}",
                    runtime.Config.DisplayName, elapsedMs, ex.Message);
                _readFailures.RecordReadFailure(snapshot.ServerKey, "PostgreSQL wraparound top table read", elapsedMs);
            });

            /* The three feed reads are hoisted into locals rather than awaited inside the Evaluate
               argument list, so each one gets the clock to itself. As arguments they were three
               sequentially awaited reads inside ONE statement, and a client-side cutoff of the third
               reported the sum of all three — a figure above the per-read deadline, which is a reading
               the elapsed has no bucket for. Same evaluation order; the argument list is unchanged. */
            var wraparound = await adapter.GetWraparoundRiskAsync(runtime.ServerId, cancellationToken);
            readClock.Restart();
            var xmin = await adapter.GetXminHorizonAsync(runtime.ServerId, cancellationToken);
            readClock.Restart();
            var slots = await adapter.GetReplicationSlotRiskAsync(runtime.ServerId, cancellationToken);
            readClock.Restart();
            /* #12052: the sequence read scans a week of daily captures, so a client-side cutoff of it must not cost the
               wraparound, horizon and slot findings above their sweep: it fails alone, in its own helper. */
            var sequences = await ReadPgSequenceHeadroomIsolatedAsync(adapter, runtime, snapshot, cancellationToken);
            readClock.Restart();
            /* #12096: the archiver read fails alone too, and returns null for a server with archiving off. An Aurora target collects no pg_disk_usage rows, so its read is skipped here (#12107). */
            var archiver = runtime.Target.IsAurora ? null : await ReadPgWalArchiverIsolatedAsync(adapter, runtime, snapshot, cancellationToken);
            readClock.Restart();

            /* #12103: the pg_cron failed run read fails alone too, and is empty for a server with no pg_cron. */
            var cronFailures = await ReadPgCronFailuresIsolatedAsync(adapter, runtime, snapshot, config, cancellationToken);
            readClock.Restart();

            var findings = PostgresAlertEvaluator.Evaluate(wraparound, xmin, slots, sequences, archiver, cronFailures);

            var now = DateTime.UtcNow;
            var cooldown = TimeSpan.FromMinutes(Math.Max(1, _alertCooldownMinutes));

            foreach (var finding in findings)
            {
                /* Cooldown keyed per SUBJECT, not per metric. Two databases past the wraparound line are two
                   incidents; a metric-level key would have let the first one's stamp suppress the second. */
                var cooldownKey = string.Create(
                    CultureInfo.InvariantCulture,
                    $"{snapshot.ServerKey}|{finding.MetricName}|{finding.Subject}");

                /* #2716: this cooldown has no in-memory entry for a subject this process has never
                   evaluated, which includes every subject after a restart even if it was alerted on
                   moments before. Seed it ONCE per key from history before trusting its absence —
                   PgSubjectDedupKey is the #1140 dedup fingerprint this alert already fires with, so
                   GetLastAlertTimeAsync's existing #1154 filter reconstructs exactly the per-subject
                   time this cooldown needs, no new schema required. Guarded by
                   _postgresAlertHistorySeeded so a subject that has never alerted (the common case —
                   most databases never cross the wraparound line) costs one history read per process
                   lifetime, not one per sweep forever. */
                if (!_lastPostgresAlert.ContainsKey(cooldownKey)
                    && _historyStore is not null
                    && _postgresAlertHistorySeeded.TryAdd(cooldownKey, true))
                {
                    var seeded = await _historyStore.GetLastAlertTimeAsync(
                        snapshot.ServerKey, finding.MetricName,
                        dedupKey: PgSubjectDedupKey(snapshot.FingerprintServerName, finding.MetricName, finding.Subject));
                    readClock.Restart();
                    if (seeded.HasValue)
                    {
                        _lastPostgresAlert[cooldownKey] = seeded.Value;
                        if (PagesOncePerCapture(finding.MetricName))
                        {
                            /* #12052, #12103: the capture the recorded fire judged is not older than the fire, so a restart that
                               reads the same daily capture back does not page it a second time. */
                            _lastPgSequenceCollectionTime[cooldownKey] = LastFiredStamp.Settle(seeded.Value, now);
                        }
                    }
                }

                /* #12052: a sequence finding is judged on one daily capture and the cache hands the same rows back every sweep, so the
                   cooldown alone would page it again at every expiry. It pages once per capture: again only when a newer capture still
                   shows it. The same collection-time guard the poison wait pass keeps (#2704). */
                /* #12103: a pg_cron failure is judged the same way, on the end time of the job's newest failed run: a failure pages once, and a newer failed run of
                   the same job pages again after the cooldown. */
                /* #12096: the archiver finding is judged on the newest pair of five-minute snapshots, so a cooldown under five minutes would
                   page the same pair again at every expiry. It keeps the same guard: it pages again only when a newer snapshot still shows it. */
                var isSequence = PagesOncePerCapture(finding.MetricName);
                var sequenceCapture = DateTime.MinValue;
                var hadPriorSequenceCapture = false;
                var lastSequenceCapture = DateTime.MinValue;
                if (isSequence)
                {
                    sequenceCapture = Tier0NewestSample(finding, wraparound, xmin, slots, sequences, archiver, cronFailures) ?? DateTime.MinValue;
                    hadPriorSequenceCapture = _lastPgSequenceCollectionTime.TryGetValue(cooldownKey, out lastSequenceCapture);
                    if (hadPriorSequenceCapture && sequenceCapture <= lastSequenceCapture)
                    {
                        continue;
                    }
                }

                /* #4732: a stamp ahead of the clock — stepped back since it was written, or seeded from history
                   above by a restart after the step — is replaced by this sweep's reading and counted from there. */
                if (LastFiredStamp.TryGet(_lastPostgresAlert, cooldownKey, now, out var last) && now - last < cooldown)
                {
                    continue;
                }

                /* Stamped even when muted, mirroring AlertEngine: a muted alert still consumes its cooldown,
                   so unmuting does not produce a backlog. */
                _lastPostgresAlert[cooldownKey] = now;
                if (isSequence)
                {
                    _lastPgSequenceCollectionTime[cooldownKey] = sequenceCapture;
                }

                var mute = JudgeMute(new AlertMuteContext
                {
                    ServerName = snapshot.ServerName,
                    ServerId = snapshot.ServerId,
                    MetricName = finding.MetricName,
                    /* The subject is the database for wraparound and the slot/holder for the others, which is
                       what a DatabaseName mute rule is written against. */
                    DatabaseName = finding.Subject,
                });

                var delivery = await _alertDeliverer.DeliverAndReportAsync(
                    new AlertOutcome(
                        snapshot.ServerKey,
                        snapshot.ServerName,
                        finding.MetricName,
                        finding.CurrentValue,
                        finding.ThresholdValue,
                        /* The subject reaches the deliverer as a #1140 incident fingerprint. It was computed
                           by the evaluator and then thrown away (Context: null), so the send-side
                           IncidentCooldown fell back to its metric-level key: two databases past the
                           wraparound line, or two bad slots, collapsed into one incident and the second was
                           silently suppressed for the whole cooldown window. The DedupKey is identity only —
                           no ages or byte counts — so a recurrence of the SAME subject collapses while a
                           different subject does not. */
                        Context: AlertSampleAge.Stamp(
                            new AlertContext
                            {
                                Incidents = new List<AlertIncident>
                                {
                                    BuildPgSubjectIncident(snapshot.FingerprintServerName, finding.MetricName, finding.Subject, finding.Subject),
                                },
                            },
                            /* #5642, ruling 6: the age of the row this finding was judged on, counted once at fire
                               time. Wraparound and slot findings are keyed by their own subject (database, slot);
                               the horizon finding comes from the one winning row. */
                            "collection",
                            Tier0NewestSample(finding, wraparound, xmin, slots, sequences, archiver, cronFailures), now),
                        DetailText: null,
                        finding.NumericCurrentValue,
                        finding.NumericThresholdValue,
                        Muted: mute.Muted,
                        Severity: finding.Severity,
                        ShortMessage: finding.ShortMessage,
                        Hold: mute.Hold),
                    cancellationToken);
                readClock.Restart();

                /* #4795: the cooldown was stamped above, before the send, so a send that reached no channel
                   would hold this subject for the whole cooldown. Back-date the stamp instead: the subject is
                   tried again after a minute, doubling, never later than the cooldown. This family moves no
                   other marker, so the stamp is all there is to put right. */
                if (AfterPgFire(finding.MetricName, _lastPostgresAlert, cooldownKey, now, cooldown, delivery) && isSequence)
                {
                    /* #4795, as the poison wait pass: a page no channel received leaves the capture unreported, so the retry sweep fires on it. */
                    RestorePgPoisonCollectionTime(_lastPgSequenceCollectionTime, cooldownKey, hadPriorSequenceCapture ? lastSequenceCapture : null);
                }
            }
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "[{Server}] PostgreSQL alert evaluation failed after {ElapsedMs} ms: {Message}",
                runtime.Config.DisplayName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures.RecordReadFailure(snapshot.ServerKey, "PostgreSQL outage-predictor reads", readClock.ElapsedMilliseconds);
        }

        /* #2711/#2719: Deadlocks, Blocking, Long-Running Query, Poison Wait and High CPU, each
           independently failure-isolated (own try/catch inside), so a broken read on one never costs the
           three predictors above or any sibling — the same isolation AlertEngine gives its own
           CheckDeadlocksAsync/CheckBlockingAsync/CheckLongRunningQueriesAsync/CheckPoisonWaitsAsync/
           CheckCpuAsync. */
        await EvaluatePgDeadlocksAsync(runtime, snapshot, config, cancellationToken);
        await EvaluatePgBlockingAsync(runtime, snapshot, config, cancellationToken);
        await EvaluatePgLongRunningQueryAsync(runtime, snapshot, config, cancellationToken);
        await EvaluatePgPoisonWaitAsync(runtime, snapshot, config, cancellationToken);
        await EvaluatePgCpuAsync(runtime, snapshot, config, cancellationToken);
        await EvaluatePgCapacityCeilingAsync(runtime, snapshot, config, cancellationToken);
        await EvaluatePgConnectionAlertsAsync(runtime, snapshot, config, cancellationToken);
    }

    /// <summary>
    /// Whether this target's High CPU reading comes from <c>pg_host_stats</c> (the <c>system_stats</c> extension) rather than from
    /// Performance Insights (#12274, #12100). True only for a target that is neither Aurora nor plain RDS: Aurora and plain RDS both
    /// land <c>pg_cpu_utilization</c> rows, and RDS offers no <c>system_stats</c> extension. <c>IsAwsRds</c> comes from the endpoint host.
    /// </summary>
    /// <summary>
    /// True when the connection string's host is an Aurora cluster endpoint (<c>cluster-</c>, <c>cluster-ro-</c> or <c>cluster-custom-</c>) (#12274).
    /// Only Aurora has those, so the target is Aurora whatever the Aurora probe said (it answers "not Aurora" on any error).
    /// </summary>
    internal static bool PgHostIsRdsClusterEndpoint(string connectionString) =>
        RdsEndpoint.TryParse(new NpgsqlConnectionStringBuilder(connectionString).Host) is { Kind: not RdsEndpointKind.Instance };

    internal static bool PgCpuUsesHostStats(CollectorTargetInfo target) =>
        !target.IsAurora && !target.IsAwsRds && PgCpuSource(target) != FleetCpuSource.AzureMonitor;

    /// <summary>
    /// Which source a PostgreSQL target's <c>pg_cpu_utilization</c> rows come from (#12299): an Azure flexible server with a stored Azure
    /// resource id is read from Azure Monitor, every other target with such rows from Performance Insights. The one place the High CPU
    /// alert decides it, so the gate, the grade, the standing read and the text cannot name different sources for one target. A target with
    /// no resource id has no Azure Monitor read, so it stays on the arm it had.
    /// </summary>
    internal static FleetCpuSource PgCpuSource(CollectorTargetInfo target) =>
        target.IsAzurePostgres && !string.IsNullOrWhiteSpace(target.AzureResourceId)
            ? FleetCpuSource.AzureMonitor
            : FleetCpuSource.PerformanceInsights;

    /// <summary>
    /// The tier a PostgreSQL "High CPU" fire wears (#3653, A8e — the PostgreSQL host's half of what #3660
    /// did for <c>AlertEngine.GradeCpuFire</c>): Critical when the CPU health band bands the reading Critical,
    /// Warning otherwise. Pure, so the boundary can be pinned without a store or a deliverer fake, the same
    /// seam <see cref="BuildPgDeadlockIncident"/> is.
    ///
    /// <para><b>It is the card's classifier, called on the card's inputs, not a copy of its ladder.</b>
    /// <see cref="ServerHealthClassifier.CpuSeverity"/> is handed the raw Performance Insights CPU percent and
    /// the ACU utilization percent — the two figures <see cref="EvaluatePgCpuAsync"/> already read off the
    /// sample — on the <see cref="FleetCpuSource.PerformanceInsights"/> arm, and it runs
    /// <see cref="FleetCpuProvenance.CpuBandInputPercent"/> itself to pick the capacity percent (#3281): the
    /// figure this grades is therefore the figure the gate thresholded, by construction rather than by two
    /// call sites agreeing. Re-stating <c>&gt;= 95</c> here against the capacity percent would band the same
    /// number, and would be the second spelling of the ladder that the band's own comment forbids.</para>
    ///
    /// <para><b>What the bar is, and is not.</b> <see cref="ServerHealthThresholds.CpuCriticalPercent"/> is
    /// the ONE ladder the fleet card, <c>get_fleet_overview</c>, <c>/api/fleet</c> and the Performance
    /// Calendar band on (#3539 A2). It is stated against a quantity, not measured on a fleet distribution
    /// the way the deadlock tiers are (#3368) — <c>AlertEngine.GradeCpuFire</c>'s doc says the same of the
    /// SQL Server arm — so this is not a claim that 95% of the configured ceiling is a measured Critical; it
    /// is the claim that the alert row and the card must not disagree about the colour of the same minute.
    /// On the PostgreSQL arm that quantity is percent of the CONFIGURED ACU ceiling (the <c>db.serverless</c>
    /// reading where 100% means the ceiling really is reached), never the percent-of-allocated raw CPU.</para>
    ///
    /// <para><b>The band's other arms map to Warning.</b> Healthy and Warning both: the operator's
    /// <c>CpuThresholdPercent</c> already decided this fire was asked for, and a delivered alert is never
    /// rendered as nothing (the <c>GradeDeadlockFire</c> floor). Unknown — no capacity reading — reaches
    /// the fire site only on a target known to be provisioned (see <see cref="EvaluatePgCpuAsync"/>), and maps to
    /// Warning too rather than throwing, for the same reason. An operator whose threshold is 97 sees every fire Critical, which is a coherent reading of a knob above
    /// the bar.</para>
    /// </summary>
    internal static AlertSeverityLevel GradePgCpuFire(
        double cpuPercent, double? acuUtilizationPercent, FleetCpuSource source = FleetCpuSource.PerformanceInsights) =>
        ServerHealthClassifier.CpuSeverity(cpuPercent, acuUtilizationPercent, source)
            == HealthSeverity.Critical
            ? AlertSeverityLevel.Critical
            : AlertSeverityLevel.Warning;

    /// <summary>
    /// The Postgres High CPU alert (#2719), reading the <c>pg_cpu_utilization</c> table
    /// <see cref="DarlingCollectorRunner.IngestPgCpuAsync"/> fills from AWS Performance Insights. Reuses
    /// <see cref="DarlingAlertSettings.CpuEnabled"/>/<see cref="DarlingAlertSettings.CpuThresholdPercent"/> —
    /// the SAME knobs SQL Server's <c>AlertEngine.CheckCpuAsync</c> reads — rather than a Postgres-specific
    /// pair, so one threshold means the same thing on both engines and an operator tuning it does not have to
    /// find and change it twice. <see cref="DarlingAlertSettings.CpuAlertMode"/> is NOT read: that knob
    /// distinguishes "total server" from "just sqlserver.exe", a SQL-Server-only distinction PI's
    /// <c>os.cpuUtilization.total.avg</c> has no equivalent split for — it is already the one instance-level
    /// number this engine has.
    ///
    /// <para><b>It thresholds CAPACITY HEADROOM, not <c>cpu_percent</c></b> (#3281). <c>cpu_percent</c> is
    /// percent of the capacity CURRENTLY ALLOCATED, and every Aurora PostgreSQL instance in the measured
    /// fleet is <c>db.serverless</c>, where a one-vCPU instance reads exactly 100% whenever one core stays
    /// busy for a minute — the routine trigger for scaling up. Measured cost of thresholding that: 39 of
    /// the last 50 alerts on the PostgreSQL store were High CPU / CPU Resolved pairs minutes apart, firing
    /// at 100% and resolving at 17-26%, across five targets in about eleven hours; at the minute one fired
    /// the instance held 4 of 12 configured ACUs. <c>acu_utilization_percent</c> is percent of the
    /// CONFIGURED ceiling, so the operator's threshold means what it says against it.</para>
    ///
    /// <para><b>A minute with no capacity reading is left out of the gate, unless the target is known to be
    /// provisioned.</b> The raw-CPU fallback is the tempting shape and it silently arms a threshold against
    /// percent-of-allocated, so a minute with no <c>acu_utilization_percent</c> neither breaches nor clears (the gate
    /// skips it, #3282), and the reminder does not count it. That matches the card, which bands Unknown on the same
    /// absence (<c>ServerHealthClassifier.CpuSeverity</c>). A serverless instance has such minutes (Performance Insights
    /// returned a CPU point and no ACU point, see <c>RdsCpuIngestor.BuildSamples</c>), and there instance CPU is
    /// percent of a moving allocation, so counting it would bring the #3281 noise back.</para>
    ///
    /// <para><b>The exception is a target known to be provisioned</b> (#7082): a provisioned RDS or Aurora
    /// PostgreSQL instance publishes no capacity figure at all, so its raw reading IS a fraction of fixed capacity, and
    /// a minute with no figure breaches or clears on instance CPU alone. The signal is the target's own stored samples:
    /// <see cref="DarlingPgCpuUtilizationReader.IsKnownProvisionedAsync"/> is true when the oldest of the last 7 days of rows is at least an hour old and none of them
    /// carries any of the three capacity columns. The instance class (<c>db.serverless</c>) is read by the RDS describe
    /// call but has no column, and a column needs a store rung. When the target has shown a capacity figure at any point
    /// in the week it is not known to be provisioned and the minute is skipped, which is the behaviour before #7082. A
    /// history read that fails fails the pass, counted like the samples read. The one case this cannot tell apart is a
    /// serverless instance whose
    /// ACU point was missing on every minute of the week.</para>
    ///
    /// <para>The metric NAMES are "High CPU" / "CPU Resolved", the SQL Server strings, for the parity
    /// reason above: a mute rule, history filter or dashboard keyed on them means the same condition on
    /// either engine. The rendered text names the figure that crossed and what it is a fraction of, so a
    /// reader is never left inferring either.</para>
    /// </summary>
    private async Task EvaluatePgCpuAsync(
        ServerRuntime runtime, AlertServerSnapshot snapshot, DarlingConfig config, CancellationToken cancellationToken)
    {
        if (_postgres is null || _alertDeliverer is null)
        {
            return;
        }

        var alertSettings = new DarlingAlertSettings(config, _logger);

        if (!alertSettings.CpuEnabled)
        {
            /* Not an observation: turning the feature off is not CPU recovering, so the gate is left
               exactly as it stands and re-enabling resumes from the streak that was there. */
            return;
        }

        const string metricName = AlertEngine.CpuPersistenceMetric;
        var key = snapshot.ServerKey;
        var stateStore = new PgAlertStateStore(_postgres, _logger);

        var readClock = Stopwatch.StartNew();
        try
        {
            var now = DateTime.UtcNow;

            /* #3282: seed the gate's record once per key, mirroring AlertEngine's own
               EnsureWatermarksSeededAsync — the same reason #2716 seeds the deadlock/blocking watermarks
               here. Without it a restart forgets an open incident and the first post-restart pass to fill
               the streak announces it again.

               The metric name is the shared AlertEngine.CpuPersistenceMetric ("High CPU"), the same string
               the mute context and the history row use, so this row is the same subject an operator sees in
               config_alert_log. server_id never collides across engines, so one table serves both. */
            if (!_pgCpuPersistenceSeeded.ContainsKey(key))
            {
                /* #7295: the key is marked seeded only after the load worked (a row or no row). A load that cannot read the store
                   throws into the catch below, which counts it: this pass evaluates nothing from an empty record that an open
                   incident's saved one would have replaced, and the next pass loads it again. The third failed read in a row seeds an
                   empty record instead (SeedLoadCap), so a state table that stays unreadable cannot hold this alert back for good. */
                var seeded = await _seedLoadCap.LoadOrSeedEmptyAsync(
                    () => stateStore.LoadAlertPersistenceAsync(key, metricName),
                    _logger, nameof(PgAlertStateStore), key, "CPU persistence record", "PostgreSQL CPU persistence seed");
                readClock.Restart();
                _pgCpuPersistenceSeeded[key] = true;
                if (seeded.HasValue)
                {
                    _pgCpuPersistence[key] = seeded.Value;

                    /* An ALREADY-OPEN incident gets its cooldown clock stamped, the same way
                       AlertEngine's own seeding does and for the same reason: the persisted Firing bit
                       stops a second rising edge, but _lastPgCpuAlert is in-memory, so an empty clock plus
                       a still-breaching condition would deliver the standing-condition reminder on the
                       first post-restart pass. Doing this on only one of the two engines would be the
                       shared-seam half-fix this whole issue is about, in miniature. */
                    if (seeded.Value.State.Firing)
                    {
                        _lastPgCpuAlert[key] = now;
                    }
                }
            }

            var priorRecord = _pgCpuPersistence.TryGetValue(key, out var cached)
                ? cached
                : AlertPersistenceRecord.Initial;

            /* The BATCH of readings this pass has not counted yet, oldest first — not just the latest one.
               Performance Insights is sampled at a 60-second period while pg_cpu_utilization is a
               five-minute collector, so roughly five samples arrive together; counting only the newest
               would discard four in five and make CpuBreachSamples take three batches (~15 minutes)
               instead of three minutes. See DarlingPgCpuUtilizationReader.GetSamplesSinceAsync. */
            /* #12100: a self-hosted target has no Performance Insights rows. Its host CPU comes from pg_host_stats (the system_stats
               extension), read into the same sample shape: the host's busy percent is a share of every processor it has, so it stands in
               the capacity column and the gate thresholds it as it does an ACU percent. Aurora keeps pg_cpu_utilization. */
            var hostCpu = PgCpuUsesHostStats(runtime.Target);
            /* #12299: an Azure server's rows are Azure Monitor readings, banded on the reading itself (no ACU figure exists there). */
            var cpuSource = PgCpuSource(runtime.Target);
            /* #12274: a plain RDS instance reads Performance Insights like Aurora but publishes no ACU figure and has no serverless
               allocation, so it skips the 60-minute history floor below. It is NOT provisioned by definition: IsAwsRds also parses Aurora
               endpoints and the Aurora probe answers "not Aurora" on any error, so a Serverless v2 target can look plain. The stored samples
               stay the authority (a row with an ACU figure in the week says serverless), and a cluster endpoint is Aurora by its name. */
            var plainRds = !hostCpu && !runtime.Target.IsAurora && !PgHostIsRdsClusterEndpoint(runtime.ConnectionString);
            var samplesRead = hostCpu
                ? DarlingPgHostStatsReader.GetCpuSamplesSinceAsync(
                    _postgres, runtime.ServerId, priorRecord.LastObservedSampleUtc, now, cancellationToken)
                : DarlingPgCpuUtilizationReader.GetSamplesSinceAsync(
                    _postgres, runtime.ServerId, priorRecord.LastObservedSampleUtc, now, cancellationToken);
            var samples = await samplesRead;
            readClock.Restart();

            var record = priorRecord;

            /* AT MOST ONE EDGE PER PASS. The loop stops at the first Fire or Resolve and leaves the rest of
               the batch for the next sweep, 30 seconds later (s_alertSweepInterval) — not the collector's
               five minutes, which is what makes this cheap.

               This is a STRUCTURAL fix rather than a guard, and it replaces one. Accumulating the batch's
               edges into flags and deciding at the end loses information, and it lost it twice: a fire and
               a resolve for the same incident flattened into "both happened", and then — the review catch —
               a pre-existing incident's resolve overwritten by a later, unrelated fire in the same batch,
               so the operator never heard that the incident they had open was over. Two instances, one
               category: a SEQUENCE of edges compressed into a summary. Stopping at the first edge makes the
               category unreachable instead of guarding its members, and it makes this pass the same shape as
               AlertEngine's SQL Server twin, where one sweep is one observation and the fire and resolve
               arms are mutually exclusive by construction.

               The cost is stated rather than hidden: after a restart or a collector gap, a whole excursion
               can arrive as a fire and then a resolve one sweep apart. That is what happened — the condition
               did hold for CpuBreachSamples samples and did then clear — and reporting both is the only
               option that cannot drop an edge, which is the property that failed twice. In steady state the
               30-second sweep sees each sample on its own and this never arises. */
            var outcome = PersistenceOutcome.None;

            /* #7082: whether this target is KNOWN to be provisioned, asked at most once a pass and only when a minute with no
               capacity figure makes it matter. It is read HERE, before the loop, so a failed read fails the pass (counted
               below, the batch retried next sweep) before any sample has moved the gate, and never turns a minute into a
               breach. The standing-condition arm further down reads it lazily when only the latest reading lacks a figure. */
            var knownProvisionedMemo = await PgCpuBatchKnownProvisionedAsync(
                samples,
                () => DarlingPgCpuUtilizationReader.IsKnownProvisionedAsync(
                    _postgres, runtime.ServerId, now, waiveHistoryFloor: plainRds, cancellationToken: cancellationToken),
                cpuSource);
            readClock.Restart();
            async Task<bool> KnownProvisionedAsync()
            {
                if (knownProvisionedMemo is { } known)
                {
                    return known;
                }

                var provisioned = await DarlingPgCpuUtilizationReader.IsKnownProvisionedAsync(
                    _postgres, runtime.ServerId, now, waiveHistoryFloor: plainRds, cancellationToken: cancellationToken);
                readClock.Restart();
                knownProvisionedMemo = provisioned;
                return provisioned;
            }

            DarlingPgCpuUtilizationReader.CpuSample? lastCounted = null;
            double? lastCapacityPercent = null;

            foreach (var sample in samples)
            {
                /* #3281: percent of the CONFIGURED ACU ceiling, which is what the threshold means, reached
                   through the SAME shared decision the two fleet cards band on. Always the Performance
                   Insights arm, because this evaluator exists only for PostgreSQL targets.

                   Read out into a local rather than compared inline: a lifted `double? >= int` is quietly
                   false on null, and "no capacity sample" deserves to be a named state rather than an
                   arithmetic accident. */
                var capacityPercent = FleetCpuProvenance.CpuBandInputPercent(
                    sample.CpuPercent, sample.AcuUtilizationPercent, cpuSource);

                /* NO CAPACITY FIGURE FREEZES THE GATE for a target not known to be provisioned: never a breach, never a
                   clear. A serverless instance has minutes Performance Insights returned a CPU point and no ACU point for
                   (RdsCpuIngestor.BuildSamples), and its instance CPU is percent of a moving allocation, so counting such a
                   minute as a breach is the #3281 noise and as a clear would resolve an open incident on a reading never
                   taken. A target KNOWN to be provisioned (#7082, KnownProvisionedAsync) publishes no capacity figure at
                   all, so there instance CPU alone is the saturation figure and the minute breaches or clears on it.

                   `continue` rather than `break` because this is not an EDGE: ending the pass here would let one
                   capacity-less minute stall the batch. The skipped sample is not revisited once a later sample in the
                   batch counts (the watermark advances past it), and nothing is lost: the gate counts breaches of a
                   capacity threshold, which this minute has no figure for. */
                var gateInput = PgCpuGateInput(
                    capacityPercent, sample.CpuPercent, alertSettings.CpuThresholdPercent,
                    knownProvisioned: !capacityPercent.HasValue && knownProvisionedMemo == true);
                if (gateInput is not { } breached)
                {
                    continue;
                }

                /* #7082: a sample breaches only when instance CPU is ALSO at or over the bar. Serverless v2 holds
                   capacity for memory, so capacity at the ceiling with the instance at 1% to 14% CPU is not CPU
                   load (the field review: 73 of the sampled pages had instance CPU under 20%). Every sample this
                   gate reads carries instance CPU (the read requires cpu_percent IS NOT NULL), so there is no
                   "target without an instance CPU source" arm here; a target with no Performance Insights rows
                   has no samples and never reaches the gate. #9501: a sample at the ceiling with low CPU is not
                   dropped, it feeds the separate "Capacity at ceiling" gate (EvaluatePgCapacityCeilingAsync), which
                   needs it to hold for several samples before it says anything. This gate writes no row for it. */
                var evaluation = AlertPersistenceGate.Evaluate(
                    record.State,
                    breached,
                    AlertEngine.CpuBreachSamples,
                    AlertEngine.CpuClearSamples);

                record = new AlertPersistenceRecord(evaluation.State, sample.SampleTimeUtc);
                lastCounted = sample;
                lastCapacityPercent = capacityPercent;

                if (evaluation.Outcome != PersistenceOutcome.None)
                {
                    outcome = evaluation.Outcome;
                    break;
                }
            }

            if (!record.Equals(priorRecord))
            {
                _pgCpuPersistence[key] = record;
                await stateStore.SaveAlertPersistenceAsync(key, metricName, record);
                readClock.Restart();
            }

            var cooldown = TimeSpan.FromMinutes(Math.Max(1, _alertCooldownMinutes));

            /* THE REMINDER'S LEVEL IS THE LATEST KNOWN READING, not only a reading new to this pass — the
               two are different questions and only the gate cares about newness.

               The batch is empty on most sweeps by design: the sweep is 30 seconds and pg_cpu_utilization
               is a five-minute collector, so about nine sweeps in ten see no new sample. Deriving
               `breaching` from the batch alone therefore skipped the standing-condition reminder on those
               sweeps, which capped its cadence at the COLLECTOR interval instead of the configured
               cooldown. Masked at the default 15-minute cooldown, silent at any cooldown shorter than five
               minutes, and a parity break with AlertEngine.CheckCpuAsync — which computes `breaching`
               unconditionally from the latest reading every sweep — of exactly the kind the comment below
               claims does not exist. Review catch; the pre-batch code had this property for free because it
               re-read the latest reading every sweep, and the batch rewrite dropped it on this engine only.

               So: fall back to that same single-latest read when the batch brought nothing, and use it for
               the reminder decision ONLY. It never advances the gate and never moves the observed-sample
               watermark, because it is not a new observation — it is the answer to "is the condition still
               standing". At most one store read per sweep either way, which is what the pre-batch code
               cost. And it is the read with the 15-minute freshness bound, so a collector that stops does
               not leave the reminder firing forever on an hours-old reading. */
            if (lastCounted is null && record.State.Firing)
            {
                var standing = hostCpu
                    ? null
                    : await DarlingPgCpuUtilizationReader.GetLatestAsync(_postgres, runtime.ServerId, now, cancellationToken);
                readClock.Restart();
                var standingHost = hostCpu
                    ? await DarlingPgHostStatsReader.GetLatestCpuAsync(_postgres, runtime.ServerId, now, cancellationToken)
                    : null;
                readClock.Restart();
                if (standingHost is not null)
                {
                    lastCapacityPercent = standingHost.AcuUtilizationPercent;
                    lastCounted = standingHost;
                }
                else if (standing is not null)
                {
                    lastCapacityPercent = FleetCpuProvenance.CpuBandInputPercent(
                        standing.CpuPercent, standing.AcuUtilizationPercent, cpuSource);
                    lastCounted = new DarlingPgCpuUtilizationReader.CpuSample(
                        standing.SampleTimeUtc, standing.CpuPercent, standing.AcuUtilizationPercent,
                        standing.ServerlessCapacityAcu, standing.MaxConfiguredAcu,
                        /* The gate's own reads carry no memory (LatestCpuSql selects none); stated, not defaulted. */
                        Memory: null);
                }
            }

            bool breaching = lastCounted is not null
                && PgCpuSampleBreaches(
                    lastCapacityPercent, lastCounted.CpuPercent, alertSettings.CpuThresholdPercent,
                    knownProvisioned: !lastCapacityPercent.HasValue
                        && lastCounted.CpuPercent >= alertSettings.CpuThresholdPercent
                        && await KnownProvisionedAsync());
            readClock.Restart();

            if (record.State.Firing && breaching)
            {
                /* The rising edge is cooldown-gated like every other fire, matching AlertEngine's SQL
                   Server twin exactly. #3282 changed what counts as an incident, deliberately not how the
                   cooldown works, and an engine-specific bypass here would make one threshold mean two
                   things across the two engines — the parity #2719 chose these metric names for. The gate
                   has already imposed CpuBreachSamples samples of delay, and a fire/resolve/fire cycle
                   needs CpuBreachSamples + CpuClearSamples samples, which at the ~60-second sample cadence
                   is about the default cooldown anyway. */
                var cooldownElapsed = !LastFiredStamp.TryGet(_lastPgCpuAlert, key, now, out var last)
                    || now - last >= cooldown;
                if (!cooldownElapsed)
                {
                    return;
                }

                _lastPgCpuAlert[key] = now;

                var mute = JudgeMute(new AlertMuteContext
                {
                    ServerName = snapshot.ServerName,
                    ServerId = snapshot.ServerId,
                    MetricName = metricName,
                });

                /* The ACU line only when both halves were sampled: "N of M ACU" with either missing
                   would be a fabricated pair, and the percentage above already carries the answer. */
                var reading = lastCounted!;
                var allocation = reading.ServerlessCapacityAcu.HasValue && reading.MaxConfiguredAcu.HasValue
                    ? $"  Allocated: {reading.ServerlessCapacityAcu:0.#} of {reading.MaxConfiguredAcu:0.#} ACU\n"
                    : string.Empty;

                /* #3653 (A8e, the PostgreSQL host): GRADE the fire from the reading it fired on. Until now
                   this arm passed Severity: null, so every PostgreSQL High CPU row rendered amber by NAME
                   (#3635's replay arm) — a 100%-of-ceiling fire indistinguishable from an 80% one while the
                   fleet card beside it was red — after #3660 gave the SQL Server twin its tier. The grade is
                   the CPU health band's own classifier (ServerHealthClassifier.CpuSeverity) handed the same
                   two figures the card is handed, on the Performance Insights arm, so it bands the SAME
                   capacity percent this gate thresholded (CpuBandInputPercent decides which figure inside
                   the classifier, exactly as it did for `capacityPercent` above) and lands Critical at the
                   band's 95% bar — the card's ladder, not a new number; GradePgCpuFire says what that bar is
                   and is not. The context stays null: this host has exactly one deliverer, and it folds the
                   outcome's tier into the persisted context (#2090, DarlingAlertDeliverer.SendAndRecordAsync)
                   before the row is written — the path every Tier-0 and Poison Wait fire in this file already
                   rides — so the history grids and get_alert_history read the tier this fire wore. */
                /* #12274: a plain RDS fire is graded on its own reading, the figure the card bands it on. "Plain" here is the same
                   decision the gate made: not Aurora by probe or endpoint, and the stored samples show no ACU figure. */
                var grade = GradePgCpuFire(
                    reading.CpuPercent,
                    FleetCpuProvenance.CapacityInputPercent(
                        reading.AcuUtilizationPercent, reading.CpuPercent, cpuSource,
                        isAurora: !plainRds || knownProvisionedMemo != true),
                    cpuSource);

                var delivery = await _alertDeliverer.DeliverAndReportAsync(
                    new AlertOutcome(
                        key,
                        snapshot.ServerName,
                        metricName,
                        $"{(lastCapacityPercent ?? reading.CpuPercent):F0}%",
                        $"{alertSettings.CpuThresholdPercent}%",
                        Context: AlertSampleAge.Stamp(null, "CPU", reading.SampleTimeUtc, now),
                        /* Both figures, each labelled with what it is a fraction OF — the whole defect
                           #3281 names is a reader taking one for the other. The sustained-for line is
                           #3282's: without it a reader cannot tell this from the single-sample alert that
                           used to arrive here, and "it has been this way for three samples" is most of
                           what makes the message worth acting on. */
                        DetailText: hostCpu
                            ? $"  Host CPU: {reading.CpuPercent:F0}% busy across every processor (system_stats, a short two-sample reading)\n"
                                + $"  Threshold: {alertSettings.CpuThresholdPercent}%\n"
                                + $"  Sustained: {AlertEngine.CpuBreachSamples} consecutive samples"
                            : cpuSource == FleetCpuSource.AzureMonitor
                            ? AzureMonitorCpuAlertText.Detail(reading.CpuPercent, alertSettings.CpuThresholdPercent, AlertEngine.CpuBreachSamples)
                            : lastCapacityPercent.HasValue
                            ? $"  Capacity: {lastCapacityPercent.Value:F0}% {FleetCpuProvenance.CapacityDenominator}\n"
                                + allocation
                                + $"  Instance CPU: {reading.CpuPercent:F0}% of currently allocated capacity (also at or over the threshold)\n"
                                + $"  Threshold: {alertSettings.CpuThresholdPercent}% on both\n"
                                + $"  Sustained: {AlertEngine.CpuBreachSamples} consecutive samples"
                            /* #7082: a sample with no capacity figure (a provisioned instance): instance CPU only. */
                            : $"  Instance CPU: {reading.CpuPercent:F0}% of allocated capacity (no capacity figure for this instance)\n"
                                + $"  Threshold: {alertSettings.CpuThresholdPercent}%\n"
                                + $"  Sustained: {AlertEngine.CpuBreachSamples} consecutive samples",
                        NumericCurrentValue: lastCapacityPercent ?? reading.CpuPercent,
                        NumericThresholdValue: alertSettings.CpuThresholdPercent,
                        Muted: mute.Muted, Hold: mute.Hold,
                        Severity: grade,
                        ShortMessage: hostCpu
                            ? $"Host CPU at {reading.CpuPercent:F0}% (threshold: {alertSettings.CpuThresholdPercent}%)"
                            : cpuSource == FleetCpuSource.AzureMonitor
                            ? AzureMonitorCpuAlertText.Short(reading.CpuPercent, alertSettings.CpuThresholdPercent)
                            : lastCapacityPercent.HasValue
                            ? $"Capacity at {lastCapacityPercent.Value:F0}% {FleetCpuProvenance.CapacityDenominator} "
                                + $"(threshold: {alertSettings.CpuThresholdPercent}%)"
                            : $"Instance CPU at {reading.CpuPercent:F0}% (threshold: {alertSettings.CpuThresholdPercent}%)"),
                    cancellationToken);
                readClock.Restart();

                /* #4795: only the cooldown stamp moved before the send. The gate's record (Firing, the
                   streak, the observed-sample watermark) was saved above from the samples, not from the
                   delivery, and it stays Firing, so the retry sweep reaches this same arm as a standing
                   condition and fires once the back-dated stamp opens. Nothing else to put back. */
                AfterPgFire(metricName, _lastPgCpuAlert, key, now, cooldown, delivery);
            }
            else if (outcome == PersistenceOutcome.Resolve)
            {
                /* The falling edge is the gate's, after CpuClearSamples consecutive clears, rather than the
                   first sample under the bar. It still says which of the two happened rather than claiming
                   a recovery it did not measure. A minute with no capacity reading reaches this arm only on a
                   target known to be provisioned (see the loop); on any other target it freezes the gate, so a subject
                   whose capacity readings stopped arriving never reaches it, and the text then names instance CPU. */
                await NotifyPgResolutionAsync(key, snapshot.ServerName, metricName, OpenEngineAlerts.CpuResolvedTitle,
                    cpuSource == FleetCpuSource.AzureMonitor && lastCounted is not null
                        ? AzureMonitorCpuAlertText.Resolved(snapshot.ServerName, lastCounted.CpuPercent)
                        : lastCapacityPercent.HasValue
                        ? $"{snapshot.ServerName}: capacity back to {lastCapacityPercent.Value:F0}% "
                            + FleetCpuProvenance.CapacityDenominator
                        : lastCounted is not null
                            ? $"{snapshot.ServerName}: instance CPU back to {lastCounted.CpuPercent:F0}%"
                            : $"{snapshot.ServerName}: no current CPU reading, so the alert is cleared");
            }
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "[{Server}] PostgreSQL CPU alert evaluation failed after {ElapsedMs} ms: {Message}",
                runtime.Config.DisplayName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures.RecordReadFailure(snapshot.ServerKey, "PostgreSQL CPU alert read", readClock.ElapsedMilliseconds);
        }
    }

    /// <summary>
    /// The rolling-1-hour-window Postgres Deadlocks alert (#2711), reusing <see cref="RollingCountAlertGate"/>
    /// (shared with SQL Server's AlertEngine — see the field doc comment on <see cref="_lastPgDeadlockAlert"/>)
    /// so a deadlock already reported cannot re-fire merely because it is still inside the window, and a new
    /// one arriving mid-cooldown is not lost.
    /// <para>Metric names are the EXACT SQL Server strings ("Deadlocks Detected"/"Deadlocks Cleared") rather
    /// than Postgres-prefixed ones — deliberately, for parity: a mute rule, a history filter, or a dashboard
    /// built against "Deadlocks Detected" should not have to know or care which engine a server runs, and
    /// server_id never collides across engines so there is no ambiguity in doing so.</para>
    /// <para>#3444 (V122): the count threshold is <see cref="DarlingAlertSettings.PgDeadlockCountThreshold"/>
    /// — the clamped settings read, deliberately NOT SQL Server's
    /// <see cref="DarlingAlertSettings.DeadlockCountThreshold"/>, whose calibration does not travel across
    /// engines (the V122 rung says why). <see cref="DarlingAlertSettings.DeadlockEnabled"/> gates the check,
    /// the same treatment <see cref="EvaluatePgLongRunningQueryAsync"/> gives its own shared switch: whether
    /// the condition is worth alerting on at all is one preference covering both engines, and the volume at
    /// which it is worth a page is per-engine.</para>
    /// </summary>
    private async Task EvaluatePgDeadlocksAsync(
        ServerRuntime runtime, AlertServerSnapshot snapshot, DarlingConfig config, CancellationToken cancellationToken)
    {
        if (_postgres is null || _alertDeliverer is null)
        {
            return;
        }

        var alertSettings = new DarlingAlertSettings(config, _logger);

        if (!alertSettings.DeadlockEnabled)
        {
            return;
        }

        const string metricName = OpenEngineAlerts.DeadlocksDetectedMetric;
        var key = snapshot.ServerKey;
        var stateStore = new PgAlertStateStore(_postgres, _logger);

        var readClock = Stopwatch.StartNew();
        try
        {
            /* #2716: seed the watermark from the same config_edge_trigger_watermarks row
               AlertEngine's own SQL Server "Deadlocks Detected" twin reads/writes — the parity metric
               name #2711 deliberately chose means no new column or row shape is needed, only a read
               before trusting an in-memory zero. Once per key, mirroring AlertEngine's
               EnsureWatermarksSeededAsync/_seededSteps. */
            /* #7295: the watermark half of the seed is done only when its load worked, a row or no row. A load that fails throws
               into the catch below: this pass counts and pages nothing from a watermark of 0 that a page may already have been
               carried past, and the next pass loads it again. Nothing in memory has moved by then, so the load is still the first one.
               The pairs half is done only when the read returned a list. A failed read is tried again on the next sweep, and until
               it succeeds the replace hook writes nothing (below), so the stored pairs a restart should have found are not
               overwritten by a set that never loaded them. The pairs half never skips a pass, so it has no cap. The watermark half
               does skip, so its third failed read in a row seeds it empty (SeedLoadCap) and the pass carries on, and a state table that
               stays unreadable cannot hold deadlock pages back for good. */
            var watermarkSeeded = _pgDeadlockWatermarkSeeded.ContainsKey(key);
            if (!watermarkSeeded || !_pgDeadlockPairsSeeded.ContainsKey(key))
            {
                var seeded = await SeedPgDeadlockStateAsync(
                    stateStore, key, metricName,
                    _pgDeadlockUnannouncedNew.GetOrAdd(key, _ => new HashSet<string>(StringComparer.Ordinal)),
                    waiting =>
                    {
                        var restored = _pgDeadlockRestoredForGate.GetOrAdd(key, _ => new HashSet<string>(StringComparer.Ordinal));
                        lock (restored)
                        {
                            restored.UnionWith(waiting);
                        }
                    },
                    loadWatermark: !watermarkSeeded,
                    seedWatermarkEmptyAfterFailure: ex => _seedLoadCap.RecordFailedLoad(
                        _logger, nameof(PgAlertStateStore), key, "deadlock count watermark", ex,
                        "PostgreSQL deadlock watermark seed", readClock.ElapsedMilliseconds));
                readClock.Restart();
                _pgDeadlockWatermarkSeeded.TryAdd(key, true);
                if (seeded.PairsRead)
                {
                    _pgDeadlockPairsSeeded.TryAdd(key, true);
                }

                if (seeded.Watermark.HasValue)
                {
                    _lastAlertedPgDeadlockCount[key] = seeded.Watermark.Value;
                }
            }

            var now = DateTime.UtcNow;
            var windowStart = now.AddHours(-AlertEngine.RollingCountWindowHours);

            /* Already deduplicated by deadlock_hash (GROUP BY in DarlingPgDeadlockReader's own SQL) and
               windowed on occurred_at, not collection_time — see that reader's doc comment for why
               collection_time would put a report in the wrong window and move it every cycle. */
            var rows = await DarlingPgDeadlockReader.GetDeadlocksAsync(
                _postgres, runtime.ServerId, windowStart, now, limit: PgDeadlockReadLimit, cancellationToken);
            readClock.Restart();
            var count = rows.Count;

            var cooldown = TimeSpan.FromMinutes(Math.Max(1, _alertCooldownMinutes));
            var watermark = _lastAlertedPgDeadlockCount.TryGetValue(key, out var wm) ? wm : 0;
            var cooldownElapsed = !LastFiredStamp.TryGet(_lastPgDeadlockAlert, key, now, out var last) || now - last >= cooldown;

            /* #3444: read ONCE, then handed to the gate and the delivered message alike, so the two cannot
               quote different numbers when a store reload swaps config.Alerts mid-evaluation. The rate tiers
               the fire is GRADED on (#3653, below) are read at the same spot for the same reason. */
            var threshold = _thresholdOverrides.ResolveWire(
                DarlingThresholdKeys.PgDeadlockCount, snapshot.ServerKey, null, alertSettings.PgDeadlockCountThreshold);
            var rateTiers = alertSettings.DeadlockRateThresholds;

            /* #7082: count every report's statement pair into the 30-day signature store (each report once), then
               decide whether a fire pages. It pages when the server had PgDeadlockPageReports or more distinct reports in
               the hour, or when a pair is new to the store (not seen in 30 days) and not yet announced by a page.
               Anything else is a known pair at a low rate: it is held (one digest row) and does not page. A store
               failure pages (a gate that cannot read its counts must not silence the alert). */
            var patterns = await CountPgDeadlockPatternsAsync(key, runtime.ServerId, rows, now, cancellationToken);
            readClock.Restart();
            var pageWorthy = PgDeadlockPagesNow(count, patterns.NewKeys.Count, patterns.StoreOk);

            /* #7295: a restored pair whose page never went out is paged by running the gate from 0, because the watermark in
               memory or in the saved row may already sit at this count. That is true only of a pair this count kept. A restored
               pair that left the hour is dropped, no page is owed for it, and lowering the watermark for it would page the hour's
               reports again, those a page already carried, once the cooldown ran out. The watermark stays where the seed found it. */
            if (patterns.RestoredPairKept)
            {
                watermark = 0;
            }

            /* A hold does not use the page cooldown (it never stamps it), so it is decided with the cooldown open: every
               new report of a known pair writes its own held row, even right after a page. */
            var decision = RollingCountAlertGate.Evaluate(
                count, threshold, watermark, cooldownElapsed || !pageWorthy, suppressed: false);
            _lastAlertedPgDeadlockCount[key] = decision.Watermark;
            if (decision.Watermark != watermark)
            {
                /* On-change only (#1145's own contract) — persist AFTER the in-memory update so a
                   store failure never desyncs the two; the in-memory watermark still gates this
                   process even if the write is lost, same posture as every other watermark save
                   in this codebase. */
                await stateStore.SaveEdgeTriggerWatermarkAsync(key, metricName, decision.Watermark);
                readClock.Restart();
            }

            var wasActive = _activePgDeadlockAlert.TryGetValue(key, out var activeBefore) && activeBefore;
            _activePgDeadlockAlert[key] = decision.Active;

            if (decision.Fire)
            {
                if (pageWorthy)
                {
                    _lastPgDeadlockAlert[key] = now;
                }

                var mute = JudgeMute(new AlertMuteContext
                {
                    ServerName = snapshot.ServerName,
                    ServerId = snapshot.ServerId,
                    MetricName = metricName,
                });

                var deadlockDetail = BuildPgDeadlockDetailText(rows, patterns);
                var heldDeadlock = pageWorthy
                    ? null
                    : new AlertHold(
                        $"known deadlock pair, {count} {(count == 1 ? "report" : "reports")} in the last hour "
                        + $"(pages at {PgDeadlockPageReports} reports or a new pair): "
                        + PgDeadlockPairText(rows.Count > 0 ? patterns.KeyOf(rows[0]) : null));

                /* #3653 (A8e, the PostgreSQL host): GRADE the fire the gate already decided on, exactly as
                   #3660 graded the SQL Server twin — the same AlertEngine.GradeDeadlockFire, on the same
                   count over the same window, against the same store-tunable pair. Until now this arm passed
                   Severity: null, so every PostgreSQL Deadlocks Detected row rendered red by NAME (#3635's
                   replay arm): one deadlock and a storm wore one colour. The count IS the hourly rate here
                   (the window is AlertEngine.RollingCountWindowHours, one hour, the same constant the
                   grader divides by), so Critical lands at deadlock_critical_per_hour (shipped 20/hr —
                   #3368's measured tier, inside the empty interval of 14,448 production server-hours) and
                   Warning everywhere else; the band's Healthy maps to Warning too, because the count knob
                   above already decided this fire was asked for and a delivered alert is never rendered as
                   nothing. The tiers are DarlingAlertSettings.DeadlockRateThresholds — the V120 knobs the
                   PostgreSQL fleet card bands this same server on since #3638 — not the shipped Default, so
                   an operator who moved the card's Critical tier sees the alert row move with it.

                   The instrument is the alert's own, deliberately: the deduped pg_deadlocks report count
                   the message quotes, not the pg_stat_database.deadlocks difference the card bands on.
                   Grading a row on a number it does not display would be a second card/alert
                   disagreement in place of the one this ends, and the counter is not in hand here — it is
                   the fleet reader's own read (FleetPgDeadlockSql), so reusing it would cost one more
                   alert-path store read per PostgreSQL server per sweep for a number the row cannot show.
                   The two instruments differ when the log capture misses what the server counted, in
                   which case the row is graded on the smaller, honest number. One stated edge: the read
                   above caps at 50 distinct reports, so the count — and therefore the grade — saturates
                   there; a Critical tier raised past 50/hr is unreachable on this host (the shipped 20 is
                   well under it, and the message quotes the same capped count, so grade and text agree).

                   The tier rides the outcome only, like every graded fire in this file (the Tier-0 trio and
                   Poison Wait pass finding.Severity the same way): this host's one deliverer folds it into
                   the persisted context (#2090) before the row is written, which is what #3635's grids and
                   get_alert_history read. The SQL engine sets both because it serves two SKUs' deliverers;
                   this host serves one. */
                var delivery = await _alertDeliverer.DeliverAndReportAsync(
                    new AlertOutcome(
                        key,
                        snapshot.ServerName,
                        metricName,
                        count.ToString(CultureInfo.InvariantCulture),
                        threshold.ToString(CultureInfo.InvariantCulture),
                        Context: AlertSampleAge.Stamp(
                            new AlertContext
                            {
                                Incidents = rows.Select(BuildPgDeadlockIncident).ToList(),
                            },
                            "deadlock", AlertSampleAge.Newest(rows.Select(r => r.OccurredAtUtc)), now),
                        DetailText: deadlockDetail,
                        NumericCurrentValue: count,
                        NumericThresholdValue: threshold,
                        Muted: mute.Muted,
                        Severity: AlertEngine.GradeDeadlockFire(count, rateTiers),
                        ShortMessage: $"{count} {(count == 1 ? "deadlock" : "deadlocks")} in the last hour",
                        /* A mute rule's digest action (#7083) holds the row the same as a known pair does. */
                        Hold: mute.Hold ?? heldDeadlock),
                    cancellationToken);
                readClock.Restart();

                if (!pageWorthy)
                {
                    /* A held row is not a page: no cooldown stamp, no failed-send backoff, no unannounced-pair reset. */
                    return;
                }

                /* #4795: the cooldown stamp above and the count watermark (moved to this count by the gate,
                   and saved, before the send) were both written ahead of delivery. A send that reached no
                   channel gets the stamp back-dated, and the watermark goes back to the value it had before
                   this fire, in memory and in the saved row: the retry sweep then sees the count above the
                   watermark and fires again at the same count, instead of waiting for the count to rise.
                   The SQL Server twin does the same (#4752). */
                if (!FailedSendBackoff.EveryChannelFailed(delivery))
                {
                    /* The pairs this page carried are announced; a failed send keeps them for the retry sweep. */
                    _pgDeadlockUnannouncedNew.TryRemove(key, out _);
                    /* #7295: the saved row is cleared only once the stored pairs have been read into memory. While the seed read is
                       still failing, a fresh pair can page, and clearing then would delete a restart's saved pair that the retry has
                       not yet loaded, so its page would be lost. The replace hook holds back the same way. */
                    if (_pgDeadlockPairsSeeded.ContainsKey(key))
                    {
                        await stateStore.ClearUnannouncedPairsAsync(key);
                    }

                    readClock.Restart();
                }

                if (AfterPgFire(metricName, _lastPgDeadlockAlert, key, now, cooldown, delivery))
                {
                    var unannouncedWatermark = PgUnannouncedWatermark(watermark, count);
                    _lastAlertedPgDeadlockCount[key] = unannouncedWatermark;
                    if (unannouncedWatermark != decision.Watermark)
                    {
                        await stateStore.SaveEdgeTriggerWatermarkAsync(key, metricName, unannouncedWatermark);
                        readClock.Restart();
                    }
                }
            }
            else if (!decision.Active && wasActive)
            {
                await NotifyPgResolutionAsync(key, snapshot.ServerName, metricName, OpenEngineAlerts.DeadlocksClearedTitle,
                    $"{snapshot.ServerName}: No deadlocks in the last hour");
            }
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "[{Server}] PostgreSQL deadlock alert evaluation failed after {ElapsedMs} ms: {Message}",
                runtime.Config.DisplayName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures.RecordReadFailure(snapshot.ServerKey, "PostgreSQL deadlock alert read", readClock.ElapsedMilliseconds);
        }
    }

    /// <summary>The distinct deadlock reports in the last hour at which a PostgreSQL Deadlocks Detected fire pages whatever
    /// its pair (#7082). Below it a known pair is held.</summary>
    internal const int PgDeadlockPageReports = 5;

    /// <summary>How many distinct reports one sweep's read of the hour returns, newest first (#7188). A read that returns
    /// this many may have left older reports of the hour out.</summary>
    internal const int PgDeadlockReadLimit = 50;

    /// <summary>
    /// The page-or-hold rule for a PostgreSQL deadlock fire (#7082): page at <see cref="PgDeadlockPageReports"/> or more
    /// distinct reports in the hour, or when a statement pair is new (not in the 30-day store) and not yet announced, or
    /// when the store could not be read. Otherwise the fire is held.
    /// </summary>
    internal static bool PgDeadlockPagesNow(int distinctReportsInHour, int unannouncedNewPairs, bool storeOk) =>
        !storeOk || unannouncedNewPairs > 0 || distinctReportsInHour >= PgDeadlockPageReports;

    /// <summary>What counting a sweep's deadlock reports found: each report's pattern key, the pairs still new and
    /// unannounced, and whether the store could be read.</summary>
    internal sealed class PgDeadlockPatterns
    {
        public Dictionary<string, PgDeadlockSignature.Key> ByReport { get; } = new(StringComparer.Ordinal);

        public IReadOnlyCollection<string> NewKeys { get; init; } = Array.Empty<string>();

        public bool StoreOk { get; init; } = true;

        /// <summary>True when a pair the seed put back (<c>restoredForGate</c>) is still waiting after this count dropped the
        /// pairs whose reports left the hour. Only then does the watermark go to 0 so that the gate fires for it (#7295).</summary>
        public bool RestoredPairKept { get; init; }

        public PgDeadlockSignature.Key? KeyOf(DarlingPgDeadlockReader.PgDeadlockRow row) =>
            ByReport.TryGetValue(row.DeadlockHash, out var key) ? key : null;
    }

    /// <summary>
    /// Counts the reports of this sweep that were not counted yet into the 30-day signature store under their
    /// <c>pg:</c> pattern key (#7082), and answers every report's key plus the pairs that are new and not yet announced by
    /// a page. A report is counted once for the life of the process (a restart re-counts the hour's reports, which adds to
    /// counts but cannot make a known pair new, so the pairs still waiting for their page are saved (and forgotten when dropped) and put back at start by
    /// <see cref="SeedPgDeadlockStateAsync"/>, #7295). A store failure leaves the reports uncounted for the next sweep and
    /// answers <c>StoreOk = false</c>, which pages.
    /// </summary>
    private Task<PgDeadlockPatterns> CountPgDeadlockPatternsAsync(
        string serverKey, int serverId, IReadOnlyList<DarlingPgDeadlockReader.PgDeadlockRow> rows, DateTime now,
        CancellationToken cancellationToken) =>
        CountPgDeadlockPatternsAsync(
            new DeadlockSignatureStore(_postgres!, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds),
            _pgDeadlockCounted.GetOrAdd(serverKey, _ => new Dictionary<string, DateTime>(StringComparer.Ordinal)),
            _pgDeadlockUnannouncedNew.GetOrAdd(serverKey, _ => new HashSet<string>(StringComparer.Ordinal)),
            fresh => _deadlockRollup?.NoteNewSignatures(serverKey, fresh),
            _logger, serverKey, serverId, rows, now,
            (waiting, _) => _pgDeadlockPairsSeeded.ContainsKey(serverKey)
                ? new PgAlertStateStore(_postgres!, _logger).ReplaceUnannouncedPairsAsync(serverKey, waiting)
                : Task.CompletedTask,
            cancellationToken,
            _pgDeadlockRestoredForGate.GetOrAdd(serverKey, _ => new HashSet<string>(StringComparer.Ordinal)));

    /// <summary>
    /// The counting itself, with its state handed in so it runs against a real signature store without a worker. The
    /// pairs that are new are also handed to <paramref name="noteNewForAgentGate"/> (#6005): the agent gate that decides
    /// whether a delivered page opens an investigation request reads the same store, and the PostgreSQL path writes
    /// <c>pg:</c> rows into it, so a first-ever pair would otherwise look like a repeat to the gate and lose its request.
    /// </summary>
    internal static Task<PgDeadlockPatterns> CountPgDeadlockPatternsAsync(
        DeadlockSignatureStore store, Dictionary<string, DateTime> counted, HashSet<string> unannounced,
        Action<IReadOnlyCollection<string>>? noteNewForAgentGate, ILogger logger,
        string serverKey, int serverId, IReadOnlyList<DarlingPgDeadlockReader.PgDeadlockRow> rows, DateTime now,
        CancellationToken cancellationToken) =>
        CountPgDeadlockPatternsAsync(
            store, counted, unannounced, noteNewForAgentGate, logger, serverKey, serverId, rows, now,
            persistUnannounced: null, cancellationToken);

    /// <summary>What the seed found: the saved count watermark (null leaves the one in memory as it is, because no row is saved or because it was not asked for), and whether the pairs read worked.</summary>
    internal readonly record struct PgDeadlockSeed(int? Watermark, bool PairsRead);

    /// <summary>
    /// Loads what a restart must not lose, once per server (#2716, #7295): the saved count watermark, and the pairs that were
    /// new and not yet announced by a page, which are put back into <paramref name="unannounced"/>. The signature store
    /// already counts those pairs, so the next count would not find them new. Answers the saved watermark, or null to leave
    /// the one in memory as it is. A pair waiting for its page does not change that answer. The saved watermark may already
    /// have been moved to this count by the fire whose page never went out, and the gate would not fire again at the same
    /// count, so the gate must run from 0 for such a pair. The seed cannot tell whether the pair still has a report in the
    /// hour, so that choice is the first count's (<see cref="PgDeadlockPatterns.RestoredPairKept"/>). Lowered here, a pair
    /// whose reports have left the hour would still lower the watermark, and the reports a page already carried would be
    /// paged a second time.
    /// The restored pairs are also handed to <paramref name="noteNewForAgentGate"/>: the agent gate reads new pairs from
    /// memory that a restart emptied, and the next count finds them known, so without it the rescued page would open no
    /// investigation request. The worker passes a callback that holds them until the first count has dropped the pairs whose
    /// reports left the hour (see the count's <c>restoredForGate</c>), so the gate is never told about a pair no page carries.
    /// When a retry finds pairs in memory that the stored set lacks (counted while the read was failing), the whole set is
    /// written back once.
    /// <para><c>PairsRead</c> is false when the pairs read failed, so the caller tries again on the next sweep with
    /// <paramref name="loadWatermark"/> false. That call answers no watermark: the first call already took the saved watermark's
    /// turn, and the count has moved since.</para>
    /// <para>A watermark load that fails throws (#7295), before anything is restored, and the caller does not count that sweep. It
    /// calls again with <paramref name="loadWatermark"/> still true, so the saved watermark is loaded as it would be after a clean
    /// restart. Answering null for a failed load would have taken the retry for an empty store, and the pass would have run from a
    /// watermark of 0.</para>
    /// <para><paramref name="seedWatermarkEmptyAfterFailure"/> bounds that retry (<see cref="SeedLoadCap"/>): it gets the failed
    /// load's exception and answers true on the failure that reaches the cap. The watermark is then answered as null, the same as a
    /// store with no row, and the pairs are read as usual. Null (the default) never seeds empty.</para>
    /// </summary>
    internal static async Task<PgDeadlockSeed> SeedPgDeadlockStateAsync(
        PgAlertStateStore stateStore, string serverKey, string metricName, HashSet<string> unannounced,
        Action<IReadOnlyCollection<string>>? noteNewForAgentGate, bool loadWatermark = true,
        Func<Exception, bool>? seedWatermarkEmptyAfterFailure = null)
    {
        int? watermark = null;
        if (loadWatermark)
        {
            try
            {
                watermark = await stateStore.LoadEdgeTriggerWatermarkAsync(serverKey, metricName);
            }
            catch (Exception ex) when (ex is not OperationCanceledException && seedWatermarkEmptyAfterFailure is not null)
            {
                if (!seedWatermarkEmptyAfterFailure(ex))
                {
                    throw;
                }
            }
        }

        var waiting = await stateStore.LoadUnannouncedPairsAsync(serverKey);
        if (waiting is null)
        {
            return new PgDeadlockSeed(watermark, false);
        }

        string[] memory;
        lock (unannounced)
        {
            unannounced.UnionWith(waiting);
            memory = unannounced.ToArray();
        }

        /* A retry after a failed read can find pairs in memory that the stored set lacks: a fresh pair counted while the read
           was failing was not saved (the replace hook writes nothing until the read works), and its page may not have been
           delivered. The count that follows adds nothing new, so nothing else would save it, and a restart would then lose it.
           Written once, here, with the whole set. */
        if (memory.Any(pair => !waiting.Contains(pair, StringComparer.Ordinal)))
        {
            await stateStore.ReplaceUnannouncedPairsAsync(serverKey, memory);
        }

        if (waiting.Count == 0)
        {
            return new PgDeadlockSeed(watermark, true);
        }

        noteNewForAgentGate?.Invoke(waiting);
        return new PgDeadlockSeed(watermark, true);
    }

    /// <summary>
    /// The counting with a way to save the pairs still waiting for a page (#7295). <paramref name="persistUnannounced"/> gets
    /// the whole set of unannounced pairs (empty when the last one was dropped) whenever the count changed it, by a new pair
    /// or by a drop (#7188). It runs before the page is decided, so a restart between the count and the page still finds the
    /// waiting pairs, and never finds one that was dropped. It must not throw: the store's own method logs and swallows.
    /// </summary>
    internal static async Task<PgDeadlockPatterns> CountPgDeadlockPatternsAsync(
        DeadlockSignatureStore store, Dictionary<string, DateTime> counted, HashSet<string> unannounced,
        Action<IReadOnlyCollection<string>>? noteNewForAgentGate, ILogger logger,
        string serverKey, int serverId, IReadOnlyList<DarlingPgDeadlockReader.PgDeadlockRow> rows, DateTime now,
        Func<IReadOnlyCollection<string>, CancellationToken, Task>? persistUnannounced,
        CancellationToken cancellationToken, HashSet<string>? restoredForGate = null)
    {
        var byReport = new Dictionary<string, PgDeadlockSignature.Key>(StringComparer.Ordinal);
        foreach (var row in rows)
        {
            byReport[row.DeadlockHash] = PgDeadlockSignature.For(row.GraphText, row.ParticipantCount, row.LockModes, row.Resources);
        }

        var pending = new Dictionary<string, int>(StringComparer.Ordinal);
        List<string> pendingReports;
        lock (counted)
        {
            foreach (var stale in counted.Keys.Where(k => !byReport.ContainsKey(k)).ToList())
            {
                counted.Remove(stale);
            }

            pendingReports = byReport.Keys.Where(k => !counted.ContainsKey(k)).ToList();
        }

        foreach (var report in pendingReports)
        {
            var value = byReport[report].Value;
            pending[value] = pending.GetValueOrDefault(value) + 1;
        }

        var storeOk = true;
        var setChanged = false;
        if (pending.Count > 0)
        {
            try
            {
                var fresh = await store.AddAsync(serverId, pending, DateOnly.FromDateTime(now), cancellationToken);
                lock (counted)
                {
                    foreach (var report in pendingReports)
                    {
                        counted[report] = now;
                    }
                }

                if (fresh.Count > 0)
                {
                    lock (unannounced)
                    {
                        unannounced.UnionWith(fresh);
                    }

                    setChanged = true;
                    noteNewForAgentGate?.Invoke(fresh);
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                storeOk = false;
                logger.LogDebug(
                    "[{Server}] PostgreSQL deadlock pattern count failed, the deadlock alert pages on its count alone: {Message}",
                    serverKey, ex.Message);
            }
        }

        string[] newKeys;
        var keptRestored = Array.Empty<string>();
        lock (unannounced)
        {
            /* #7188: a pair whose reports have all left the hour's rows can no longer be announced by a page that
               carries them. Left in the set, it would turn a later held known-pair fire into a page with nothing new
               to show. A store failure above added nothing, and this sweep's fresh pairs are in the rows, so only
               stale pairs are dropped. The rows are the newest PgDeadlockReadLimit reports of the hour, so they are
               the whole hour only while fewer than that came back. A full read may have left older reports of the
               hour out, and a pair missing from it can still be inside the hour: the sweep then drops nothing (such a
               sweep pages on its report count anyway, and the page clears the set). */
            if (rows.Count < PgDeadlockReadLimit)
            {
                var current = byReport.Values.Select(key => key.Value).ToHashSet(StringComparer.Ordinal);
                setChanged |= unannounced.RemoveWhere(pair => !current.Contains(pair)) > 0;
            }

            newKeys = unannounced.ToArray();
            if (restoredForGate is not null)
            {
                lock (restoredForGate)
                {
                    keptRestored = restoredForGate.Where(unannounced.Contains).ToArray();
                    restoredForGate.Clear();
                }
            }
        }

        /* A pair a seed put back is told to the agent gate only if it survived the drop above. One whose reports all left the hour
           while the service was down is forgotten here: left in the rollup's set it would read as new to a later page about other pairs. */
        if (keptRestored.Length > 0)
        {
            noteNewForAgentGate?.Invoke(keptRestored);
        }

        /* #7295: the saved set follows the in-memory one, both ways. A pair that came out new is saved before the page is
           decided, so a restart between the count and the page still finds it waiting. A pair dropped just above leaves the
           saved set too (#7188): the seed would otherwise put it back at the next start, lower the count watermark for a pair
           nothing can announce, and tell the agent gate it is new. Only a change is written, and an empty set clears. */
        if (setChanged && persistUnannounced is not null)
        {
            await persistUnannounced(newKeys, cancellationToken);
        }

        var patterns = new PgDeadlockPatterns { NewKeys = newKeys, StoreOk = storeOk, RestoredPairKept = keptRestored.Length > 0 };
        foreach (var (report, key) in byReport)
        {
            patterns.ByReport[report] = key;
        }

        return patterns;
    }

    /// <summary>One statement pair (or the lock-shape fallback) as a single line, each statement cut the way the other
    /// deadlock texts cut theirs (<see cref="AlertContextBuilders.TruncateText"/>; the collector has already replaced the
    /// literals).</summary>
    internal static string PgDeadlockPairText(PgDeadlockSignature.Key? key) =>
        key is not { Statements.Count: > 0 } k
            ? "(no statements in the report, grouped by lock shape)"
            : string.Join(" / ", k.Statements.Select(statement => AlertContextBuilders.TruncateText(statement)));

    /// <summary>
    /// The deadlock alert's detail text (#7082): the statement pairs in the last hour, most reports first, three at most,
    /// each with its report count. Held rows carry it too, so the daily digest can name the pair and the count. Null when
    /// there are no rows.
    /// </summary>
    internal static string? BuildPgDeadlockDetailText(
        IReadOnlyList<DarlingPgDeadlockReader.PgDeadlockRow> rows, PgDeadlockPatterns patterns)
    {
        if (rows.Count == 0)
        {
            return null;
        }

        var groups = rows
            .Select(r => patterns.KeyOf(r))
            .Where(k => k is not null)
            .GroupBy(k => k!.Value.Value, StringComparer.Ordinal)
            .Select(g => (Key: g.First()!.Value, Count: g.Count()))
            .OrderByDescending(g => g.Count)
            .ToList();
        var lines = groups.Take(3).Select(g =>
            string.Create(CultureInfo.InvariantCulture,
                $"  Statement pair ({g.Count} {(g.Count == 1 ? "report" : "reports")}): {PgDeadlockPairText(g.Key)}")
            + (patterns.NewKeys.Contains(g.Key.Value) ? " (new in 30 days)" : string.Empty));
        var text = string.Join("\n", lines);
        return groups.Count > 3
            ? text + string.Create(CultureInfo.InvariantCulture, $"\n  and {groups.Count - 3} more statement pairs")
            : text;
    }

    /// <summary>
    /// The held Poison Wait Warnings to write a digest row for this sweep (#7082), each with its newest collection
    /// time: one per episode. A Warning the two-window hold holds back is returned the first sweep it is seen and the
    /// subject is marked in <paramref name="episodes"/>, so later sweeps of the same episode return nothing. A subject that
    /// is neither held nor paging (under the Warning bar in the current window) ends its episode, so the next one writes
    /// its own row. A subject that pages keeps its mark: a dip in the earlier window mid-episode is not a new episode.
    /// </summary>
    internal static List<(PostgresAlertEvaluator.Finding Finding, DateTime NewestCollection)> TakeHeldPoisonWarnings(
        IReadOnlyList<PostgresPoisonWaitAlertInfo> rows, string serverKey, string metricName,
        ConcurrentDictionary<string, bool> episodes, ISet<string> pagingSubjects)
    {
        var toWrite = new List<(PostgresAlertEvaluator.Finding, DateTime)>();
        var heldNow = new HashSet<string>(StringComparer.Ordinal);
        foreach (var row in rows)
        {
            var held = PostgresAlertEvaluator.EvaluateHeldPoisonWait(row);
            if (held is null)
            {
                continue;
            }

            var heldKey = string.Create(CultureInfo.InvariantCulture, $"{serverKey}|{held.MetricName}|{held.Subject}");
            heldNow.Add(heldKey);
            if (episodes.TryAdd(heldKey, true))
            {
                toWrite.Add((held, row.NewestCollectionTime));
            }
        }

        var prefix = string.Create(CultureInfo.InvariantCulture, $"{serverKey}|{metricName}|");
        foreach (var episode in episodes.Keys)
        {
            if (episode.StartsWith(prefix, StringComparison.Ordinal)
                && !heldNow.Contains(episode)
                && !pagingSubjects.Contains(episode[prefix.Length..]))
            {
                episodes.TryRemove(episode, out _);
            }
        }

        return toWrite;
    }

    /// <summary>A sample at the capacity ceiling whose instance CPU is under the bar (#7082, #9501): not CPU load, so not a High CPU
    /// breach, and the one condition the "Capacity at ceiling" gate counts. A sample with no capacity figure never counts.</summary>
    internal static bool PgCapacityCeilingBreaches(double? capacityPercent, double instanceCpuPercent, int thresholdPercent) =>
        capacityPercent.HasValue && capacityPercent.Value >= thresholdPercent && instanceCpuPercent < thresholdPercent;

    /// <summary>
    /// The tier a PostgreSQL "Blocking Detected" fire wears (#3653, A8e): Warning, and ONLY Warning — stated
    /// at the fire site rather than left to <c>AlertSeverity.ForMetric</c>'s by-name arm, so the persisted row
    /// says what it fired at and the name decides only for rows written before it did (#3635).
    ///
    /// <para><b>No Critical tier, on purpose, because no measured bar exists to grade one on.</b> The rule
    /// #3660 applied to tempdb Space: existing measured bars only, no new constants without lineage. The
    /// candidates were checked and declined. The SQL Server blocking health band's tiers (#3596) were measured
    /// in <i>reports per server-hour</i> on engine-recorded evidence; this alert counts distinct root blockers
    /// SEEN in a once-a-minute sample of <c>pg_stat_activity</c>, so a waiter present in three consecutive
    /// captures is one wait observed three times, not three reports — the very denominator mismatch that keeps
    /// the PostgreSQL blocking health band (#7616) from banding on a wait count: it bands the share of captures that saw
    /// blocking instead. The operator's <c>PgBlockingCountThreshold</c> is a fire bar, not a tier. And the sampled-shape
    /// distribution an honest PostgreSQL alert tier would be cut from (share of captures holding a waiter; longest
    /// observed wait) has not been taken — #3539's residue on #3653 names it, and #3601's <c>lock_wait</c>
    /// log events (one line per wait past <c>deadlock_timeout</c>) as the event-grain source a report-rate
    /// tier would read. When that measurement exists it lands here as a second tier with nothing else to
    /// unpick; until then a distinct-blocker count over the operator's bar is a Warning, honestly labelled.
    /// The SQL Server twin (<c>AlertEngine.CheckBlockingAsync</c>) still fires with no tier at all; that
    /// site is the shared engine's and outside this host.</para>
    /// </summary>
    internal const AlertSeverityLevel PgBlockingFireSeverity = AlertSeverityLevel.Warning;

    /// <summary>
    /// The rolling-1-hour-window Postgres Blocking alert (#2711). Counts DISTINCT root blockers, not raw
    /// chain rows — <see cref="DarlingPgBlockingReader.GetPgBlockingChainsDedupedByRootAsync"/> (#2714) already
    /// dedupes by root INSIDE the query, before its own LIMIT, so a single persistent blocker sampled every
    /// cycle for an hour cannot crowd a distinct root out of the row budget the way the raw, severity-ordered
    /// <see cref="DarlingPgBlockingReader.GetPgBlockingChainsAsync"/> could. <see cref="WorstPgBlockingChainPerRoot"/>
    /// below still runs — see its own doc comment for why a second, C#-side dedup remains worth keeping even
    /// though the query no longer needs it to arrive at "one row per root". Same <see cref="RollingCountAlertGate"/>
    /// reuse and parity-named metrics as <see cref="EvaluatePgDeadlocksAsync"/> — see its doc comment for why —
    /// and the same #3444 settings treatment: <see cref="DarlingAlertSettings.PgBlockingCountThreshold"/> is the
    /// count gate, under <see cref="DarlingAlertSettings.BlockingEnabled"/>.
    /// <para>Fires at <see cref="PgBlockingFireSeverity"/> — an explicit Warning, and only Warning (#3653);
    /// that constant's doc says why no Critical tier exists here.</para>
    /// </summary>
    private async Task EvaluatePgBlockingAsync(
        ServerRuntime runtime, AlertServerSnapshot snapshot, DarlingConfig config, CancellationToken cancellationToken)
    {
        if (_postgres is null || _alertDeliverer is null)
        {
            return;
        }

        var alertSettings = new DarlingAlertSettings(config, _logger);

        if (!alertSettings.BlockingEnabled)
        {
            return;
        }

        const string metricName = OpenEngineAlerts.BlockingDetectedMetric;
        var key = snapshot.ServerKey;
        var stateStore = new PgAlertStateStore(_postgres, _logger);

        var readClock = Stopwatch.StartNew();
        try
        {
            /* #2716: same restart-survival seed as EvaluatePgDeadlocksAsync — see its comment. #7295: the server is marked
               seeded only after a load that worked, a row or no row. A load that fails throws into the catch below, so this pass
               pages nothing from a watermark of 0 that a page may already have been carried past, and the next pass loads again. The third
               failed read in a row seeds an empty watermark instead (SeedLoadCap), so a state table that stays unreadable cannot
               hold this alert back for good. */
            if (!_pgBlockingWatermarkSeeded.ContainsKey(key))
            {
                var seeded = await _seedLoadCap.LoadOrSeedEmptyAsync(
                    () => stateStore.LoadEdgeTriggerWatermarkAsync(key, metricName),
                    _logger, nameof(PgAlertStateStore), key, "blocking count watermark", "PostgreSQL blocking watermark seed");
                readClock.Restart();
                if (_pgBlockingWatermarkSeeded.TryAdd(key, true) && seeded.HasValue)
                {
                    _lastAlertedPgBlockingCount[key] = seeded.Value;
                }
            }

            var now = DateTime.UtcNow;
            var windowStart = now.AddHours(-AlertEngine.RollingCountWindowHours);

            /* #2714: deduped-by-root BEFORE the row-count LIMIT, not the raw severity-ordered read — a
               single severe root sampled repeatedly across the rolling window could otherwise occupy the
               entire LIMIT budget with repeat samples of itself, pushing a second, genuinely distinct root
               out of the top N before WorstPgBlockingChainPerRoot below ever saw it. That method's own
               per-root dedup is kept regardless, as a no-op safety net now that SQL already hands it one
               row per root — never the only thing standing between a real distinct root and an undercount. */
            var rows = await DarlingPgBlockingReader.GetPgBlockingChainsDedupedByRootAsync(
                _postgres, runtime.ServerId, windowStart, now, limit: 100, cancellationToken);
            readClock.Restart();

            var worstPerRoot = WorstPgBlockingChainPerRoot(rows);
            var count = worstPerRoot.Count;

            var cooldown = TimeSpan.FromMinutes(Math.Max(1, _alertCooldownMinutes));
            var watermark = _lastAlertedPgBlockingCount.TryGetValue(key, out var wm) ? wm : 0;
            var cooldownElapsed = !LastFiredStamp.TryGet(_lastPgBlockingAlert, key, now, out var last) || now - last >= cooldown;

            /* #3444: read ONCE, for the reason EvaluatePgDeadlocksAsync gives at the same spot. */
            var threshold = _thresholdOverrides.ResolveWire(
                DarlingThresholdKeys.PgBlockingCount, snapshot.ServerKey, null, alertSettings.PgBlockingCountThreshold);

            /* #7083: the same page rule as the SQL Server path. A root's event is its chain's worst victim wait;
               the wait bar is the shared blockingWaitSecondsThreshold (and its per-server override). */
            var waitBarSeconds = _thresholdOverrides.ResolveWire(
                "blocking.wait_threshold_seconds", snapshot.ServerKey, null, alertSettings.BlockingWaitSecondsThreshold);
            var worstWaitMs = worstPerRoot.Count == 0 ? 0 : worstPerRoot.Max(r => r.WorstVictimWaitMs);
            var wasActiveBefore = _activePgBlockingAlert.TryGetValue(key, out var activeNow) && activeNow;
            var decision = BlockingPageRule.Evaluate(
                count, threshold, worstWaitMs, waitBarSeconds, watermark, cooldownElapsed, suppressed: false, wasActiveBefore);
            _lastAlertedPgBlockingCount[key] = decision.Watermark;
            if (decision.Watermark != watermark)
            {
                await stateStore.SaveEdgeTriggerWatermarkAsync(key, metricName, decision.Watermark);
                readClock.Restart();
            }

            var wasActive = wasActiveBefore;
            _activePgBlockingAlert[key] = decision.Active;

            if (decision.Fire)
            {
                _lastPgBlockingAlert[key] = now;

                var mute = JudgeMute(new AlertMuteContext
                {
                    ServerName = snapshot.ServerName,
                    ServerId = snapshot.ServerId,
                    MetricName = metricName,
                });

                /* #3653 (A8e, the PostgreSQL host): an explicit tier in place of Severity: null, so the row
                   carries what it fired at (through the deliverer's #2090 fold, as the deadlock arm above
                   explains) rather than leaving #3635's by-name replay arm to imply it. Warning, and only
                   Warning — PgBlockingFireSeverity's doc says which bars were considered and why none
                   qualifies as a Critical tier tonight. */
                var pgBlockingContext = AlertSampleAge.Stamp(
                    BuildPgBlockingContext(worstPerRoot),
                    "blocking capture", AlertSampleAge.Newest(worstPerRoot.Select(r => r.CapturedAt)), now);
                var delivery = await _alertDeliverer.DeliverAndReportAsync(
                    new AlertOutcome(
                        key,
                        snapshot.ServerName,
                        metricName,
                        count.ToString(CultureInfo.InvariantCulture),
                        threshold.ToString(CultureInfo.InvariantCulture),
                        Context: pgBlockingContext,
                        DetailText: AlertContextBuilders.ContextToDetailText(pgBlockingContext),
                        NumericCurrentValue: count,
                        NumericThresholdValue: threshold,
                        Muted: mute.Muted, Hold: mute.Hold,
                        Severity: PgBlockingFireSeverity,
                        ShortMessage: $"{count} blocking {(count == 1 ? "session" : "sessions")}"),
                    cancellationToken);
                readClock.Restart();

                /* #4795: the deadlock arm explains it — the stamp is back-dated and the count watermark put
                   back to its pre-fire value (in memory and saved) when no channel delivered, so the retry
                   sweep fires again at the same count. */
                if (AfterPgFire(metricName, _lastPgBlockingAlert, key, now, cooldown, delivery))
                {
                    var unannouncedWatermark = PgUnannouncedWatermark(watermark, count);
                    _lastAlertedPgBlockingCount[key] = unannouncedWatermark;
                    if (unannouncedWatermark != decision.Watermark)
                    {
                        await stateStore.SaveEdgeTriggerWatermarkAsync(key, metricName, unannouncedWatermark);
                        readClock.Restart();
                    }
                }
            }
            else if (!decision.Active && wasActive)
            {
                await NotifyPgResolutionAsync(key, snapshot.ServerName, metricName, OpenEngineAlerts.BlockingClearedTitle,
                    BlockingPageRule.ClearedMessage(snapshot.ServerName, threshold, waitBarSeconds));
                readClock.Restart();
            }
            else if (BlockingPageRule.IsHeldBack(count, threshold, worstWaitMs, waitBarSeconds, wasActive, suppressed: false))
            {
                /* #7083 part 2: the count reached the bar and nothing pages. One held row for the digest per cooldown, and only when the window holds a
                   capture newer than the last held row's (one burst is one row), on its own stamp (never _lastPgBlockingAlert), with no escalation tier, so a real page right after goes out at once. A mute rule
                   still wins: a muted server gets no digest line. */
                var holdMute = JudgeMute(new AlertMuteContext
                {
                    ServerName = snapshot.ServerName,
                    ServerId = snapshot.ServerId,
                    MetricName = metricName,
                });
                if (!holdMute.Muted
                    && BlockingPageRule.TryHold(_lastPgBlockingHold, _lastPgBlockingHoldObservation, key, now, cooldown,
                        worstPerRoot.Max(r => r.CapturedAt), count, threshold, worstWaitMs, waitBarSeconds, wasActive, suppressed: false))
                {
                    await _alertDeliverer.DeliverAndReportAsync(
                        PgBlockingHoldOutcome(key, snapshot.ServerName, worstPerRoot, threshold, now), cancellationToken);
                    readClock.Restart();
                }
            }
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "[{Server}] PostgreSQL blocking alert evaluation failed after {ElapsedMs} ms: {Message}",
                runtime.Config.DisplayName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures.RecordReadFailure(snapshot.ServerKey, "PostgreSQL blocking alert read", readClock.ElapsedMilliseconds);
        }
    }

    /// <summary>
    /// #7083 part 2: the held Blocking Detected fire of the PostgreSQL path. The count of root blockers reached the bar and
    /// no page is due, so the row goes to the digest: "N root blockers, worst wait X s, longest chain Y", where the chain
    /// is the deepest <c>MaxDepth</c> among the roots. Pure, so a test can read what would be recorded.
    /// </summary>
    internal static AlertOutcome PgBlockingHoldOutcome(
        string key, string serverName, IReadOnlyList<DarlingPgBlockingReader.PgBlockingChainRow> worstPerRoot,
        int threshold, DateTime now)
    {
        var count = worstPerRoot.Count;
        var worstWaitMs = count == 0 ? 0 : worstPerRoot.Max(r => r.WorstVictimWaitMs);
        var chain = count == 0 ? 0 : worstPerRoot.Max(r => r.MaxDepth);
        var reason = BlockingPageRule.HoldReason(count, worstWaitMs, chain, rootBlockers: true);
        var context = AlertSampleAge.Stamp(
            BuildPgBlockingContext(worstPerRoot),
            "blocking capture", AlertSampleAge.Newest(worstPerRoot.Select(r => r.CapturedAt)), now);
        return new AlertOutcome(
            key, serverName, "Blocking Detected",
            count.ToString(CultureInfo.InvariantCulture),
            threshold.ToString(CultureInfo.InvariantCulture),
            Context: context,
            DetailText: AlertContextBuilders.ContextToDetailText(context),
            NumericCurrentValue: count,
            NumericThresholdValue: threshold,
            Muted: false,
            Severity: PgBlockingFireSeverity,
            ShortMessage: reason,
            Hold: new AlertHold(reason));
    }

    /// <summary>
    /// How far back "the most recent capture" is allowed to reach before it stops counting as "now", for the
    /// Postgres Long-Running Query alert (#2711). See
    /// <see cref="DarlingPgSessionStatesReader.GetCurrentLongRunningSessionsAsync"/>'s doc comment for why this
    /// is the fleet's own staleness convention rather than a tight multiple of the collector's 1-minute
    /// configured cadence. Derived rather than copied (#2794): a recency bound tighter than the fleet's
    /// staleness definition would make this alert silently never fire on exactly the servers whose stretched
    /// sweeps most need it.
    /// </summary>
    private const int PgLongRunningQueryRecencyMinutes = ServerHealthThresholds.CollectionStoppedMinutesDefault;

    /// <summary>
    /// The tier a PostgreSQL "Long-Running Query" fire wears (#3653, A8e): Warning, and ONLY Warning, stated
    /// at the fire site for the reason <see cref="PgBlockingFireSeverity"/> gives.
    ///
    /// <para><b>No Critical tier, because nothing measured supports one.</b> The only bar this alert has is
    /// the operator's <c>LongRunningQueryThresholdMinutes</c>, a fire bar — "N times the threshold" would be
    /// a folklore multiplier with no lineage, the constant the repo's rule refuses. The measured evidence
    /// that exists (the SQL Server twin's population, one production store class, #3653 A5) points the other
    /// way: 191 distinct sessions over 30 minutes in seven days, the p90 seen in 6,192 snapshots — permanent
    /// background requests, which is why that row shapes the alert's rollout as opt-out coverage rather
    /// than a gate; a duration tier cut from such a population would grade the background as the emergency,
    /// and no PostgreSQL distribution has been taken at all. No health band exists for the condition on
    /// either engine to borrow a ladder from. The SQL Server twin
    /// (<c>AlertEngine.CheckLongRunningQueriesAsync</c>) still fires with no tier at all; that site is the
    /// shared engine's and outside this host.</para>
    /// </summary>
    internal const AlertSeverityLevel PgLongRunningQueryFireSeverity = AlertSeverityLevel.Warning;

    /// <summary>
    /// The live-state Postgres Long-Running Query alert (#2711): fires when the most recent
    /// <c>pg_session_states</c> capture shows any session whose CURRENT query has run past
    /// <see cref="IAlertEngineSettings.LongRunningQueryThresholdMinutes"/> — the SAME configured threshold SQL
    /// Server's <c>AlertEngine.CheckLongRunningQueriesAsync</c> uses, read live off <paramref name="config"/>
    /// rather than a separate Postgres-only constant, so changing the one setting changes behavior for both
    /// engines the way one shared "how long is too long" preference should.
    ///
    /// <para><b>Boolean state + cooldown, not <see cref="RollingCountAlertGate"/>.</b> Unlike Deadlocks/Blocking
    /// above, this is not a rolling count of discrete past events — it is "is a condition true right now",
    /// exactly the shape AlertEngine's own SQL Server check already uses (an active flag plus a cooldown
    /// timestamp). Reusing the rolling-count gate here would answer a question this alert does not ask.</para>
    ///
    /// <para>The short message identifies the longest session by pid/database/command tag, since
    /// <c>pg_session_states</c> deliberately stores no query text (see the collector's class remarks). The card
    /// names each session shown (#8970, <see cref="BuildPgLongRunningSessionItems"/>), with its statement from the
    /// statement store at the level <c>mcp.dataDetail</c> serves. The read leaves the managed-platform maintenance
    /// database out (<see cref="DarlingPgSessionStatesReader.ManagedMaintenanceDatabase"/>).</para>
    ///
    /// <para><b>The noise opt-outs ride the SAME switches SQL Server's read takes</b> (#3539): the shared
    /// <c>longRunningQueryExcludeBackups</c> drops the dump/restore utilities' sessions, and the shared
    /// <c>excludedDatabases</c> list rides INTO the read as the <c>candidates</c> CTE's third flag, ahead of
    /// the row cap (#3742 — until then it was applied in C# after <c>LIMIT</c>, on this read and on both SQL
    /// Server reads, so an excluded database's sessions consumed the page and the alert came back short or
    /// empty while matches existed; #3772 fixed the SQL Server twins, this the PostgreSQL one). The
    /// unconditional ones — non-client backends (autovacuum, walsender), the
    /// VACUUM/ANALYZE/REINDEX/CLUSTER statements, idle-in-transaction — live in the read's SQL; see
    /// <see cref="DarlingPgSessionStatesReader.CurrentLongRunningSessionsSqlTemplate"/> for each one's SQL
    /// Server sibling and for why the three remaining SQL Server switches have no honest reading here. What
    /// is still reported carries its <c>command_tag</c> on the incident line, so a <c>CREATE</c> that is an
    /// index build reads as what it is rather than being dropped on a guess — the annotate-never-suppress
    /// posture SQL Server's Agent-job name (#3497) takes on its card.</para>
    ///
    /// <para><b>The opt-out knob rides INTO the read here too (#3743, closing #3653 A5 Q5's stated gap).</b>
    /// <c>longRunningQueryExcludedProgramNamePrefixes</c> / <c>longRunningQueryExcludedLogins</c> — the SAME
    /// settings row the SQL Server twin reads, since V135 — are normalised into a
    /// <see cref="LongRunningQueryExclusions"/> on every sweep and translated by the shared
    /// <see cref="LongRunningQueryExclusions.BuildSqlPredicates"/> over <c>application_name</c> (the
    /// <c>program_name</c> twin) and <c>username</c> (<c>pg_stat_activity.usename</c>, the <c>login_name</c>
    /// twin), so an entry means one thing on both engines: prefix for programs, whole name for logins,
    /// case-insensitive, no wildcard grammar. Applied ahead of the row cap for the reason the knob's type
    /// summary gives — a permanent ETL or replication worker under a service role is the longest-running
    /// session by construction and would otherwise fill the five-row page every sweep. Before #3743 the
    /// setting was visible, editable and read back on a PostgreSQL target and did nothing there. The knob is
    /// passed as rendered text and operands rather than as the record because the storage assembly the reader
    /// lives in does not reference the alerting assembly; the translation is still spelled once, in the
    /// builder. The seeded defaults name SQL Server internals (<c>SQLAgent - TSQL JobStep</c>, the two
    /// <c>NT AUTHORITY</c> logins) and match nothing on PostgreSQL by construction — correct, and the
    /// <c>[]</c>-excludes-nothing rule holds; whether this engine wants seeds of its own is a production read
    /// for the monitor seat, not a guess made here.</para>
    ///
    /// <para>The knob's receipt renders on the PostgreSQL incident's context exactly as the SQL Server twin
    /// renders it — <see cref="AlertContextBuilders.BuildLongRunningQueryExclusionItem"/>, same labels
    /// (<c>Excluded Count</c> / <c>Excluded By Program Prefix</c> / <c>Excluded By Login</c>), appended to
    /// <c>Details</c> only when the knob is SET, so an operator who cleared both lists does not read
    /// "Excluded: 0" on every card. Annotation, never suppression: the fire is decided on the rows the read
    /// returned, and the item can only add a line. The database list's receipt (#3742) is the SQL Server
    /// twin's second item, <see cref="AlertContextBuilders.BuildLongRunningQueryExcludedDatabasesItem"/>,
    /// appended after the knob's under the same rule — only when the list is SET, rendered even at 0 then —
    /// so a page that is short because the list removed the longest sessions says so.</para>
    ///
    /// <para>Fires at <see cref="PgLongRunningQueryFireSeverity"/> — an explicit Warning, and only Warning
    /// (#3653); that constant's doc says why no Critical tier exists here.</para>
    /// </summary>
    private async Task EvaluatePgLongRunningQueryAsync(
        ServerRuntime runtime, AlertServerSnapshot snapshot, DarlingConfig config, CancellationToken cancellationToken)
    {
        if (_postgres is null || _alertDeliverer is null)
        {
            return;
        }

        var alertSettings = new DarlingAlertSettings(config, _logger);

        if (!alertSettings.LongRunningQueryEnabled)
        {
            return;
        }

        const string metricName = "Long-Running Query";
        var key = snapshot.ServerKey;

        var readClock = Stopwatch.StartNew();
        try
        {
            var thresholdMinutes = alertSettings.LongRunningQueryThresholdMinutes;
            var now = DateTime.UtcNow;

            /* #3743: the opt-out knob, normalised from the same two settings lists AlertEngine's SQL Server
               arm normalises (trim, blanks dropped, case-insensitive dedupe) and translated ONCE by the shared
               builder over this engine's columns; the reader takes the rendered text and its operands,
               numbered from the reader's own first free ordinal. #3742: the shared excludedDatabases list goes
               through the SAME builder call (its five-argument overload, over database_name, operands after the
               login operands) so all three arms are one text in one binding order — the SQL Server twin's call
               in DarlingAlertReadAdapter, over this reader's column constants. An empty knob and an empty list
               render as three FALSE arms and the read's rows are exactly the pre-#3743 rows. */
            var exclusions = LongRunningQueryExclusions.From(
                alertSettings.LongRunningQueryExcludedProgramNamePrefixes, alertSettings.LongRunningQueryExcludedLogins);
            var exclusionSql = exclusions.BuildSqlPredicates(
                DarlingPgSessionStatesReader.ExclusionProgramNameColumn,
                DarlingPgSessionStatesReader.ExclusionLoginNameColumn,
                DarlingPgSessionStatesReader.ExclusionDatabaseNameColumn,
                alertSettings.ExcludedDatabases,
                DarlingPgSessionStatesReader.ExclusionFirstParameterOrdinal);

            var read = await DarlingPgSessionStatesReader.GetCurrentLongRunningSessionsAsync(
                _postgres, runtime.ServerId, thresholdMs: thresholdMinutes * 60_000L, now,
                PgLongRunningQueryRecencyMinutes, limit: alertSettings.LongRunningQueryMaxResults,
                excludeBackups: alertSettings.LongRunningQueryExcludeBackups,
                programPrefixPredicate: exclusionSql.ProgramPrefixPredicate,
                loginPredicate: exclusionSql.LoginPredicate,
                databasePredicate: exclusionSql.DatabasePredicate,
                exclusionOperands: exclusionSql.Operands,
                cancellationToken);
            var rows = read.Sessions;
            readClock.Restart();

            var cooldown = TimeSpan.FromMinutes(Math.Max(1, _alertCooldownMinutes));
            var wasActive = _activePgLongRunningQueryAlert.TryGetValue(key, out var activeBefore) && activeBefore;
            _activePgLongRunningQueryAlert[key] = rows.Count > 0;

            if (rows.Count > 0)
            {
                /* #7086: the page must come from a capture the collector took within the larger of its last two cycles and 10 minutes. The table
                   is an exception table and the read's recency bound is the fleet's staleness bound (30 minutes), so a
                   16-minute-old capture used to page again for a query that had long since ended. The cadence is the
                   effective schedule's (an override applies), never a constant. A stale sample leaves the cooldown stamp
                   alone, so the first fresh capture that still shows the query pages. */
                var collectorMinutes = CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(
                    StoreConfigProvider.ResolveSchedule("pg_session_states", runtime.ServerId, _scheduleOverrides).FrequencyMinutes);
                if (IsPgLongRunningSampleStale(rows[0].NewestSampleUtc, now, collectorMinutes))
                {
                    return;
                }

                var cooldownElapsed = !LastFiredStamp.TryGet(_lastPgLongRunningQueryAlert, key, now, out var last) || now - last >= cooldown;
                if (!cooldownElapsed)
                {
                    return;
                }

                _lastPgLongRunningQueryAlert[key] = now;

                var worst = rows[0];
                var elapsedMinutes = worst.QueryDurationMs / 60_000;

                /* #7086: the longest query's statement rides the detail text, at the level mcp.dataDetail serves (an
                   unrecognized value runs at the strictest, as the MCP host does). */
                var dataDetailMode = McpDataDetailModes.TryParse(config.Mcp.DataDetail, out McpDataDetail dataDetail)
                    ? dataDetail
                    : McpDataDetail.MetadataOnly;
                /* #8970: the card names each session it shows (the display cap the SQL Server card uses), and each
                   shown session carries its statement at the level mcp.dataDetail serves. The statement annotates
                   the page and never decides it: a failed lookup costs that session its Query line and nothing
                   else. Each lookup is its own counted read, with its own clock, so a fault here records this
                   lookup's elapsed and not the capture read's. */
                var sessions = rows.ToList();
                if (dataDetailMode != McpDataDetail.MetadataOnly)
                {
                    for (var i = 0; i < Math.Min(AlertContextBuilders.LongRunningQueryDisplayCap, sessions.Count); i++)
                    {
                        if (sessions[i].QueryId is not { } shownQueryId)
                        {
                            continue;
                        }

                        var statementReadClock = Stopwatch.StartNew();
                        try
                        {
                            var statementText = await DarlingPgSessionStatesReader.GetStatementTextAsync(
                                _postgres, runtime.ServerId, shownQueryId, cancellationToken);
                            sessions[i] = sessions[i] with { StatementText = statementText };
                        }
                        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                        {
                            throw;
                        }
                        catch (Exception ex)
                        {
                            _logger.LogWarning("[{Server}] Long-Running Query statement lookup failed after {ElapsedMs} ms, the page goes without it: {Message}",
                                runtime.Config.DisplayName, statementReadClock.ElapsedMilliseconds, ex.Message);
                            _readFailures.RecordReadFailure(
                                snapshot.ServerKey, "PostgreSQL long-running-query statement lookup", statementReadClock.ElapsedMilliseconds);
                        }

                        readClock.Restart();
                    }
                }

                var longRunningContext = AlertSampleAge.Stamp(
                    new AlertContext
                    {
                        /* #3743: the knob's receipt, the SQL Server twin's item verbatim (same builder, same
                           labels) and under the same rule — only when the knob is SET; a cleared knob has no
                           footnote. #3742: the database list's receipt beside it, the twin's second item, only
                           when the list is SET. See the method summary. */
                        Details = BuildPgLongRunningQueryExclusionDetails(
                            exclusions, read.ExcludedByProgramPrefix, read.ExcludedByLogin,
                            alertSettings.ExcludedDatabases, read.ExcludedByDatabase),
                    },
                    /* #5642, ruling 6: the capture these rows were read from, counted once at fire time. The
                       same label the SQL Server twin uses for its snapshot. */
                    "query snapshot", AlertSampleAge.Newest(rows.Select(r => r.NewestSampleUtc ?? default)), now);
                AddPgLongRunningSessionItems(longRunningContext!, sessions, dataDetailMode);

                var mute = JudgeMute(new AlertMuteContext
                {
                    ServerName = snapshot.ServerName,
                    ServerId = snapshot.ServerId,
                    MetricName = metricName,
                    DatabaseName = worst.DatabaseName,
                });

                /* #3653 (A8e, the PostgreSQL host): an explicit tier in place of Severity: null, for the
                   reason the blocking arm above gives. Warning, and only Warning —
                   PgLongRunningQueryFireSeverity's doc says why. */
                var delivery = await _alertDeliverer.DeliverAndReportAsync(
                    new AlertOutcome(
                        key,
                        snapshot.ServerName,
                        metricName,
                        AlertContextBuilders.FormatLongRunningQueryValue(rows.Count, elapsedMinutes),
                        $"{thresholdMinutes}m",
                        Context: longRunningContext,
                        DetailText: AlertContextBuilders.ContextToDetailText(longRunningContext),
                        NumericCurrentValue: elapsedMinutes,
                        NumericThresholdValue: thresholdMinutes,
                        Muted: mute.Muted, Hold: mute.Hold,
                        Severity: PgLongRunningQueryFireSeverity,
                        ShortMessage: $"pid {worst.Pid} running {elapsedMinutes}m: {worst.CommandTag ?? "(unknown)"}"
                            + (worst.DatabaseName is null ? "" : $" on {worst.DatabaseName}")),
                    cancellationToken);
                readClock.Restart();

                /* #4795: a live-state check with no count watermark and no collection-time marker, so the
                   cooldown stamp is the only thing the fire moved. A send that reached no channel gets it
                   back-dated, and the next sweep that still sees a long-running query fires again. */
                AfterPgFire(metricName, _lastPgLongRunningQueryAlert, key, now, cooldown, delivery);
            }
            else if (wasActive)
            {
                await NotifyPgResolutionAsync(key, snapshot.ServerName, metricName, "Long-Running Queries Cleared",
                    $"{snapshot.ServerName}: No queries over threshold");
            }
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "[{Server}] PostgreSQL long-running-query alert evaluation failed after {ElapsedMs} ms: {Message}",
                runtime.Config.DisplayName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures.RecordReadFailure(snapshot.ServerKey, "PostgreSQL long-running-query alert read", readClock.ElapsedMilliseconds);
        }
    }

    /// <summary>
    /// The dedup key for a PostgreSQL Tier 0 or Poison Wait incident, keyed on the subject (a database, a slot,
    /// a wait event). The bare subject was the key before, with no server in it: two servers with a database
    /// named <c>app</c> past the wraparound line, or two Aurora instances in one <c>IPC:BufferIo</c> episode,
    /// sent one PagerDuty dedup_key, so the second page merged into the first incident and the first server's
    /// Cleared resolved it while the other still breached. This hashes the server in, as every SQL Server
    /// incident does, and the metric name is the incident type so a slot and a database that share a name stay
    /// apart. The history cooldown seed reads the same key (<see cref="PgSubjectDedupKey"/>).
    /// </summary>
    internal static AlertIncident BuildPgSubjectIncident(
        string fingerprintServerName, string metricName, string subject, string displayObject) =>
        AlertFingerprint.ForKey(fingerprintServerName, metricName, subject, new[] { displayObject })
        ?? new AlertIncident(subject, new[] { displayObject });

    /// <summary>The dedup key <see cref="BuildPgSubjectIncident"/> fires with, for the cooldown history seed.</summary>
    internal static string PgSubjectDedupKey(string fingerprintServerName, string metricName, string subject) =>
        BuildPgSubjectIncident(fingerprintServerName, metricName, subject, subject).DedupKey;

    /// <summary>
    /// Pure mapping, pulled out of <see cref="EvaluatePgLongRunningQueryAsync"/> for the same testability
    /// reason as <see cref="BuildPgDeadlockIncident"/>. Dedup key is the synthetic backend id (stable across
    /// samples of the same backend, unlike a reused pid), matching <see cref="BuildPgBlockingIncident"/>'s
    /// convention for the same underlying identity.
    /// </summary>
    internal static AlertIncident BuildPgLongRunningQueryIncident(
        DarlingPgSessionStatesReader.LongRunningSessionRow row) =>
        new(
            row.BackendId.ToString(CultureInfo.InvariantCulture),
            new[]
            {
                $"pid {row.Pid} running {row.QueryDurationMs / 60_000}m ({row.CommandTag ?? "(unknown)"})",
            },
            Database: row.DatabaseName);

    /// <summary>How many of the collector's own cycles old a <c>pg_session_states</c> capture may be and still page the
    /// Long-Running Query alert (#7086).</summary>
    internal const int PgLongRunningSampleMaxCycles = 2;

    /// <summary>The least age, in minutes, a capture must reach before it counts as stale (#7086). At the default 1-minute
    /// cadence two cycles is 2 minutes, which a sweep running a few minutes behind under load would cross on a query that is
    /// still running. The bar is the larger of two cycles and this floor, so that sweep still pages and the field case (a
    /// 16-minute-old capture) does not.</summary>
    internal const int PgLongRunningSampleFloorMinutes = 10;

    /// <summary>
    /// True when the capture a Long-Running Query page would be built from is older than the larger of
    /// <see cref="PgLongRunningSampleMaxCycles"/> cycles of the collector's effective cadence and
    /// <see cref="PgLongRunningSampleFloorMinutes"/> minutes (#7086). A row with no
    /// capture time is not stale: nothing says how old it is, and the read's own recency bound already held it.
    /// </summary>
    internal static bool IsPgLongRunningSampleStale(DateTime? newestSampleUtc, DateTime nowUtc, int collectorIntervalMinutes) =>
        newestSampleUtc is { } sample
        && nowUtc - sample > TimeSpan.FromMinutes(Math.Max(
            (double)PgLongRunningSampleMaxCycles * Math.Max(1, collectorIntervalMinutes), PgLongRunningSampleFloorMinutes));

    /// <summary>
    /// Puts the session items (<see cref="BuildPgLongRunningSessionItems"/>) first on the Long-Running Query card, sets
    /// the card's incidents and sets the card's delivered headline (#10433). The card shows the first
    /// <see cref="AlertContextBuilders.LongRunningQueryDisplayCap"/> of <paramref name="sessions"/> (the SQL Server card's
    /// cap) and its incidents come from those same sessions (#10448), as the SQL Server card's do
    /// (<see cref="AlertContextBuilders.BuildLongRunningQueryContext"/>). An incident for a session the card does not show
    /// would fire a card that names no session: the delivery filter holds back the shown sessions that are inside their
    /// cooldown, so a fourth session would leave the card with no session block and a headline taken from a held-back one.
    /// The engine's headline counts every session over threshold (all of <paramref name="sessions"/>). When the delivery
    /// filter holds an incident back it drops that session's item and asks the headline function for the value over the
    /// items it kept.
    /// </summary>
    internal static void AddPgLongRunningSessionItems(
        AlertContext context,
        IReadOnlyList<DarlingPgSessionStatesReader.LongRunningSessionRow> sessions,
        McpDataDetail mode)
    {
        var shown = sessions.Take(AlertContextBuilders.LongRunningQueryDisplayCap).ToList();
        context.Incidents = shown.Select(BuildPgLongRunningQueryIncident).ToList();
        context.Details.InsertRange(0, BuildPgLongRunningSessionItems(shown, mode));
        context.CurrentValueForDelivery = AlertContextBuilders.LongRunningQueryDeliveredValue(sessions.Count);
    }

    /// <summary>
    /// The Long-Running Query card's session items (#8970): one per session shown, in the SQL Server card's layout
    /// (<see cref="AlertContextBuilders.BuildLongRunningQueryContext"/>): a heading with the session and its
    /// duration, then the database (when named), the program (<c>application_name</c>, when set) and the
    /// statement through <see cref="AlertContextBuilders.TruncateStatement"/>. The heading says <c>pid</c>
    /// because PostgreSQL's session id is the backend pid. <c>full</c> prints the stored text, <c>maskLiterals</c>
    /// prints it through <see cref="McpDataDetailMasker.MaskLiterals"/>, <c>metadataOnly</c> leaves the statement
    /// out. A session with no stored text, or at a level that withholds it, still gets its item without a Query
    /// field: the page names the session either way.
    /// </summary>
    internal static List<AlertDetailItem> BuildPgLongRunningSessionItems(
        IReadOnlyList<DarlingPgSessionStatesReader.LongRunningSessionRow> sessions, McpDataDetail mode)
    {
        ArgumentNullException.ThrowIfNull(sessions);
        var items = new List<AlertDetailItem>();
        foreach (var session in sessions)
        {
            var seconds = session.QueryDurationMs / 1000;
            var item = new AlertDetailItem
            {
                Heading = $"Session pid {session.Pid}: {seconds / 60}m {seconds % 60}s",
                Fields = new(),
                /* #10433: the session's own incident (BuildPgLongRunningQueryIncident keys on the backend id), so the
                   delivery filter drops this block with the incident when its cooldown holds it back. */
                OwnerDedupKey = session.BackendId.ToString(CultureInfo.InvariantCulture),
                ElapsedSeconds = seconds, /* #10433: the delivered headline reads it off the delivered items */
            };

            if (!string.IsNullOrEmpty(session.DatabaseName))
            {
                item.Fields.Add(("Database", session.DatabaseName));
            }

            if (!string.IsNullOrEmpty(session.ApplicationName))
            {
                item.Fields.Add(("Program", session.ApplicationName));
            }

            if (mode != McpDataDetail.MetadataOnly && !string.IsNullOrWhiteSpace(session.StatementText))
            {
                var text = mode == McpDataDetail.MaskLiterals ? McpDataDetailMasker.MaskLiterals(session.StatementText) : session.StatementText;
                item.Fields.Add(("Query", AlertContextBuilders.TruncateStatement(text)));
            }

            items.Add(item);
        }

        return items;
    }

    /// <summary>
    /// The PostgreSQL Long-Running Query card's exclusion receipts (#3743, #3742), pulled out of
    /// <see cref="EvaluatePgLongRunningQueryAsync"/> for testability like the incident mapping above: the
    /// SQL Server twin's <see cref="AlertContextBuilders.BuildLongRunningQueryExclusionItem"/> as the card's
    /// first detail item when the knob is set, and NO item when both lists are empty — <c>AlertEngine</c>'s
    /// rule, for its reason (an operator who said "evaluate everything" does not want "Excluded: 0" on
    /// every card); then the twin's <see cref="AlertContextBuilders.BuildLongRunningQueryExcludedDatabasesItem"/>
    /// when the shared <c>excludedDatabases</c> list is set, rendered even at 0 then, and absent when it is
    /// empty (the default), so a fresh install's card is unchanged. Two items rather than one because the two
    /// settings are different instruments with different owners (the builder's doc says why the knob's count
    /// stays the knob's). The counts are the read's, taken ahead of the cap over the same capture as the rows,
    /// and the two items' numbers sum to the sessions the page does not show.
    /// </summary>
    internal static List<AlertDetailItem> BuildPgLongRunningQueryExclusionDetails(
        LongRunningQueryExclusions exclusions, int excludedByProgramPrefix, int excludedByLogin,
        IReadOnlyList<string> excludedDatabases, int excludedByDatabase)
    {
        ArgumentNullException.ThrowIfNull(exclusions);
        ArgumentNullException.ThrowIfNull(excludedDatabases);
        var details = new List<AlertDetailItem>();
        if (!exclusions.IsEmpty)
        {
            details.Add(AlertContextBuilders.BuildLongRunningQueryExclusionItem(exclusions, excludedByProgramPrefix, excludedByLogin));
        }

        if (excludedDatabases.Count > 0)
        {
            details.Add(AlertContextBuilders.BuildLongRunningQueryExcludedDatabasesItem(excludedDatabases, excludedByDatabase));
        }

        return details;
    }

    /// <summary>
    /// The one history read a High CPU pass makes for the provisioned-instance signal (#7082), taken before the loop over
    /// the batch: null, with no read, when every sample carries a capacity figure (nothing then depends on the answer),
    /// otherwise the answer of <paramref name="isKnownProvisionedAsync"/>. A read that throws throws here, ahead of any
    /// sample moving the gate, so a failed read fails the whole pass instead of part of it.
    /// </summary>
    internal static async Task<bool?> PgCpuBatchKnownProvisionedAsync(
        IReadOnlyList<DarlingPgCpuUtilizationReader.CpuSample> samples, Func<Task<bool>> isKnownProvisionedAsync,
        FleetCpuSource source = FleetCpuSource.PerformanceInsights)
    {
        ArgumentNullException.ThrowIfNull(samples);
        ArgumentNullException.ThrowIfNull(isKnownProvisionedAsync);

        foreach (var sample in samples)
        {
            if (!FleetCpuProvenance.CpuBandInputPercent(
                    sample.CpuPercent, sample.AcuUtilizationPercent, source).HasValue)
            {
                return await isKnownProvisionedAsync();
            }
        }

        return null;
    }

    /// <summary>
    /// What one stored sample contributes to the High CPU persistence gate (#7082): true is a breach, false a clear, and
    /// null leaves the minute out (the gate neither counts a breach nor a clear). A minute with no capacity figure is
    /// left out unless the target is <paramref name="knownProvisioned"/>, because on a serverless instance such a minute
    /// reads instance CPU as percent of a moving allocation (#3281).
    /// </summary>
    internal static bool? PgCpuGateInput(
        double? capacityPercent, double instanceCpuPercent, int thresholdPercent, bool knownProvisioned) =>
        !capacityPercent.HasValue && !knownProvisioned
            ? null
            : PgCpuSampleBreaches(capacityPercent, instanceCpuPercent, thresholdPercent, knownProvisioned);

    /// <summary>
    /// The High CPU breach test for one PostgreSQL sample (#7082): capacity use (percent of the configured ACU
    /// ceiling) AND instance CPU both at or over the bar, on the same sample. A sample with no capacity figure breaches on
    /// instance CPU alone only when <paramref name="knownProvisioned"/> (the target's stored samples show no capacity
    /// figure at all, see <see cref="DarlingPgCpuUtilizationReader.IsKnownProvisionedAsync"/>). Otherwise it does not
    /// breach: on a serverless instance a minute with no ACU point reads instance CPU as percent of a moving allocation.
    /// </summary>
    internal static bool PgCpuSampleBreaches(
        double? capacityPercent, double instanceCpuPercent, int thresholdPercent, bool knownProvisioned = false) =>
        instanceCpuPercent >= thresholdPercent
        && (capacityPercent.HasValue ? capacityPercent.Value >= thresholdPercent : knownProvisioned);

    /// <summary>
    /// The Postgres Poison Wait analogue (#2711): fires when a poison wait event — the IPC
    /// BtreePage/BufferIo pair, chosen from the issue's own fleet research — accumulated enough wait time
    /// across <see cref="PostgresAlertEvaluator.PoisonWaitWindowMinutes"/> to average at least
    /// <see cref="PostgresAlertEvaluator.PoisonWaitWarningAvgWaiters"/> backend(s) continuously stuck.
    ///
    /// <para><b>Gated on the SAME <see cref="IAlertEngineSettings.PoisonWaitEnabled"/> switch SQL Server's
    /// <c>AlertEngine.CheckPoisonWaitsAsync</c> honors</b> — the #2711 Long-Running Query precedent: one
    /// "poison wait alerts on/off" preference, both engines. <c>PoisonWaitThresholdMs</c> is deliberately
    /// NOT reused: it is an avg-ms-per-wait bar, and the issue's research shows the Postgres poison events
    /// average 1-2 ms per wait at six-figure volumes — a shape that bar can never see. The Postgres
    /// threshold is a constant on <see cref="PostgresAlertEvaluator"/> for this first cut: add
    /// configuration when someone actually wants a different number, not speculatively. The
    /// <see cref="EvaluatePgDeadlocksAsync"/>/<see cref="EvaluatePgBlockingAsync"/> count gates started
    /// under that same rule and graduated to settings when #3444 named the operator who wanted one; this
    /// threshold graduates the same way on the same evidence, not before.</para>
    ///
    /// <para><b>Cooldown + active flag + the #2704 unrefreshed-source-row guard, per SUBJECT.</b> This is
    /// an accumulation check like its SQL Server twin, so it inherits that method's exact state kit (see
    /// the field block's doc comment), keyed per server|metric|subject per #1140 — the two poison events
    /// are different incidents. The cooldown seeds from history once per key (#2716), and the seed also
    /// floors the collection-time guard, so a restart cannot re-fire on a window the previous process
    /// already reported.</para>
    ///
    /// <para>On a non-Aurora target the read returns no rows — the cumulative wait counters are
    /// Aurora-only — and no rows is silence, the honest empty. Extending the poison definition to
    /// self-hosted targets via <c>pg_wait_sampling</c> needs its own calibration (sampled counts, not
    /// accumulated time) and its own fleet evidence first.</para>
    ///
    /// <para><b>The Cleared edge requires an OBSERVED window (#3653) — the contract
    /// <c>AlertEngine.CheckPoisonWaitsAsync</c> adopted in #3593, ported.</b> Unwatched is not quiet: a
    /// collector that stops delivering must not make this host announce "Poison Waits Cleared", which is
    /// exactly what the pre-#3653 arm did — every active subject cleared the moment the read came back empty.
    /// On SQL Server the rows are their own witness (THREADPOOL lands a row every cycle); on PostgreSQL they
    /// are not, because since #2694 the <c>pg_wait_stats</c> collector skips an event whose waits delta is
    /// zero — a quiet event and a dead collector both read as "no row for that subject". So the read carries
    /// the collector's own <c>collection_log</c> SUCCESS count over the same window
    /// (<see cref="PostgresPoisonWaitWindow.Observed"/>, the #3537 xmin-horizon witness), and a standing
    /// subject clears only when the window was looked at and the subject is no longer over the bar — which
    /// includes the subject having written NO row (quiet, on an observed window). An unobserved window holds
    /// every active flag where it is and says so once at Debug per server (the #3282 rule for a CPU reading
    /// that stops arriving); the next observed window either re-fires or clears on evidence.</para>
    /// </summary>
    private async Task EvaluatePgPoisonWaitAsync(
        ServerRuntime runtime, AlertServerSnapshot snapshot, DarlingConfig config, CancellationToken cancellationToken)
    {
        if (_postgres is null || _alertDeliverer is null)
        {
            return;
        }

        var alertSettings = new DarlingAlertSettings(config, _logger);
        if (!alertSettings.PoisonWaitEnabled)
        {
            return;
        }

        const string metricName = PostgresAlertEvaluator.PoisonWaitMetric;
        var serverKey = snapshot.ServerKey;

        var readClock = Stopwatch.StartNew();
        try
        {
            var adapter = new DarlingPostgresAlertReadAdapter(_postgres);
            var window = await adapter.GetPoisonWaitPressureAsync(runtime.ServerId, cancellationToken);
            readClock.Restart();
            var rows = window.Waits;
            var findings = PostgresAlertEvaluator.EvaluatePoisonWaits(rows);

            var now = DateTime.UtcNow;
            var cooldown = TimeSpan.FromMinutes(Math.Max(1, _alertCooldownMinutes));

            /* Matched back by the evaluator's own subject builder so the guard below cannot drift from
               the findings it protects. */
            var newestCollectionBySubject = new Dictionary<string, DateTime>(StringComparer.Ordinal);
            foreach (var row in rows)
            {
                newestCollectionBySubject[PostgresAlertEvaluator.PoisonWaitSubject(row)] = row.NewestCollectionTime;
            }

            var firingSubjects = new HashSet<string>(StringComparer.Ordinal);

            foreach (var finding in findings)
            {
                firingSubjects.Add(finding.Subject);

                var cooldownKey = string.Create(
                    CultureInfo.InvariantCulture,
                    $"{serverKey}|{finding.MetricName}|{finding.Subject}");

                /* The condition is TRUE regardless of whether this pass delivers — the active flag tracks
                   the condition, not the delivery, or a fire suppressed by cooldown would produce a
                   phantom Cleared next sweep. */
                _activePgPoisonWaitAlert[cooldownKey] = true;

                /* #2716: seed the cooldown from history once per key — PgSubjectDedupKey is the #1140 dedup
                   fingerprint this alert fires with, so GetLastAlertTimeAsync's #1154 filter reconstructs
                   the per-subject stamp. The same seed floors the #2704 guard: rows collected before the
                   last recorded fire were already reported by whichever process fired it. */
                if (!_lastPgPoisonWaitAlert.ContainsKey(cooldownKey)
                    && _historyStore is not null
                    && _pgPoisonWaitCooldownSeeded.TryAdd(cooldownKey, true))
                {
                    var seeded = await _historyStore.GetLastAlertTimeAsync(
                        serverKey, finding.MetricName,
                        dedupKey: PgSubjectDedupKey(snapshot.FingerprintServerName, finding.MetricName, finding.Subject));
                    readClock.Restart();
                    if (seeded.HasValue)
                    {
                        /* #4732: a recorded fire ahead of the clock (it stepped back across the restart) seeds as
                           this sweep's reading, for the cooldown and for the collection floor beside it. The
                           floor would otherwise hold a real collection back until the clock passed the step. */
                        var seededStamp = LastFiredStamp.Settle(seeded.Value, now);
                        _lastPgPoisonWaitAlert[cooldownKey] = seededStamp;
                        _lastPgPoisonWaitCollectionTime[cooldownKey] = seededStamp;
                    }
                }

                /* #2704: only a collection_time newer than the one last fired on counts as a fresh
                   observation. The collector's delivered cadence and the alert cooldown are independent
                   clocks — a cooldown-elapsed re-read of the SAME still-uncollected row is the identical
                   accumulation surfacing twice, not a new observation of a standing condition. */
                var newestCollection = newestCollectionBySubject.TryGetValue(finding.Subject, out var nc)
                    ? nc
                    : DateTime.MinValue;
                /* Whether a time was recorded, and which, is kept for #4795: a fire that reaches no channel
                   puts it back. */
                var hadPriorCollection = _lastPgPoisonWaitCollectionTime.TryGetValue(cooldownKey, out var lastCollection);
                var hasFreshCollection = !hadPriorCollection || newestCollection > lastCollection;
                if (!hasFreshCollection)
                {
                    continue;
                }

                if (LastFiredStamp.TryGet(_lastPgPoisonWaitAlert, cooldownKey, now, out var last) && now - last < cooldown)
                {
                    continue;
                }

                /* Stamped even when muted, mirroring AlertEngine: a muted alert still consumes its
                   cooldown, so unmuting does not produce a backlog. */
                _lastPgPoisonWaitAlert[cooldownKey] = now;
                _lastPgPoisonWaitCollectionTime[cooldownKey] = newestCollection;

                var mute = JudgeMute(new AlertMuteContext
                {
                    ServerName = snapshot.ServerName,
                    ServerId = snapshot.ServerId,
                    MetricName = finding.MetricName,
                    /* WaitType, not DatabaseName: wait events are instance-wide, and the SQL Server twin's
                       mute rules key on the wait type — the parity metric name only helps if the mute
                       dimension matches too. */
                    WaitType = finding.Subject,
                });

                /* #7082: the top wait events and the statements waiting on this one, so a reader can judge the
                   page. Read only for a page that is about to go out (after the cooldown and fresh-row gates),
                   and a failed read costs the text, never the page. */
                string? poisonDetailText = null;
                var poisonRow = rows.FirstOrDefault(r =>
                    string.Equals(PostgresAlertEvaluator.PoisonWaitSubject(r), finding.Subject, StringComparison.Ordinal));
                if (poisonRow is not null)
                {
                    try
                    {
                        var poisonDetail = await adapter.GetPoisonWaitDetailAsync(
                            runtime.ServerId, poisonRow.WaitType, poisonRow.WaitEvent,
                            McpDataDetailModes.Resolve(config.Mcp?.DataDetail), cancellationToken);
                        poisonDetailText = PostgresAlertEvaluator.BuildPoisonWaitDetailText(poisonDetail, finding.Subject);
                    }
                    catch (Exception detailEx) when (detailEx is not OperationCanceledException)
                    {
                        _logger.LogDebug(
                            "[{Server}] PostgreSQL poison wait detail read failed, sending the alert without it: {Message}",
                            runtime.Config.DisplayName, detailEx.Message);                    }

                    readClock.Restart();
                }

                var delivery = await _alertDeliverer.DeliverAndReportAsync(
                    new AlertOutcome(
                        serverKey,
                        snapshot.ServerName,
                        finding.MetricName,
                        finding.CurrentValue,
                        finding.ThresholdValue,
                        /* The subject as the #1140 incident fingerprint, identity only — same shape and
                           reasoning as the Tier 0 delivery loop above. */
                        Context: AlertSampleAge.Stamp(
                            new AlertContext
                            {
                            Incidents = new List<AlertIncident>
                            {
                                BuildPgSubjectIncident(snapshot.FingerprintServerName, finding.MetricName, finding.Subject, finding.CurrentValue),
                            },
                            /* #4223: the wait type as structured data, the same string the mute context
                               below already keys on (WaitType = finding.Subject) — an alert-notebook reader
                               can branch on it without parsing the subject back out of the incident. */
                            WaitType = finding.Subject,
                            },
                            "wait stats",
                            newestCollectionBySubject.TryGetValue(finding.Subject, out var newestWaitCollection) ? newestWaitCollection : null,
                            now),
                        DetailText: poisonDetailText,
                        finding.NumericCurrentValue,
                        finding.NumericThresholdValue,
                        Muted: mute.Muted,
                        Severity: finding.Severity,
                        ShortMessage: finding.ShortMessage,
                        Hold: mute.Hold),
                    cancellationToken);
                readClock.Restart();

                /* #4795: two markers were written before the send, the cooldown stamp and the collection time
                   this fire counted. A send that reached no channel gets the stamp back-dated, and the
                   collection time goes back to what it was (or to no entry, when this was the first fire for
                   the subject): otherwise the retry sweep reads the same collection as already reported and
                   never fires on it, which is the #2704 guard doing its job on a fire nobody received. */
                if (AfterPgFire(finding.MetricName, _lastPgPoisonWaitAlert, cooldownKey, now, cooldown, delivery))
                {
                    RestorePgPoisonCollectionTime(_lastPgPoisonWaitCollectionTime, cooldownKey, hadPriorCollection ? lastCollection : null);
                }
            }

            /* #7082 (digest): a Warning the two-window hold is holding back writes ONE held row per episode, so the
               daily digest can say it happened. It never pages, never stamps the page cooldown and never sets the active
               flag (so it never produces a Cleared). An episode ends when the subject is under the Warning bar in the
               current window (neither held nor paging); the next episode then writes its own row. A subject that pages
               later in the same episode keeps its flag, so a dip in the earlier window mid-episode does not write a
               second row. Only an observed window ends an episode: collector silence is not the server going quiet. */
            if (window.Observed)
            {
                foreach (var (held, newestCollection) in TakeHeldPoisonWarnings(
                             rows, serverKey, metricName, _heldPgPoisonWaitEpisode, firingSubjects))
                {
                    var heldMuted = _isAlertMuted?.Invoke(new AlertMuteContext
                    {
                        ServerName = snapshot.ServerName,
                        ServerId = snapshot.ServerId,
                        MetricName = held.MetricName,
                        WaitType = held.Subject,
                    }) ?? false;

                    await _alertDeliverer.DeliverAndReportAsync(
                        new AlertOutcome(
                            serverKey,
                            snapshot.ServerName,
                            held.MetricName,
                            held.CurrentValue,
                            held.ThresholdValue,
                            Context: AlertSampleAge.Stamp(
                                new AlertContext
                                {
                                    Incidents = new List<AlertIncident>
                                    {
                                        BuildPgSubjectIncident(snapshot.FingerprintServerName, held.MetricName, held.Subject, held.CurrentValue),
                                    },
                                    WaitType = held.Subject,
                                },
                                "wait stats", newestCollection, now),
                            DetailText: null,
                            held.NumericCurrentValue,
                            held.NumericThresholdValue,
                            Muted: heldMuted,
                            held.Severity,
                            held.ShortMessage,
                            Hold: new AlertHold(
                                $"{held.Subject} over the Warning bar for under {PostgresAlertEvaluator.PoisonWaitWindowMinutes * 2} minutes "
                                + $"({held.CurrentValue}), pages once it holds for two windows")),
                        cancellationToken);
                    readClock.Restart();
                }
            }

            /* The Cleared edge, per subject: previously active, no longer over the bar, ON AN OBSERVED WINDOW
               (#3653 — see the method's doc comment). Late by up to one window (the rolling sums age out
               rather than reset), which is accepted — a Cleared that arrives a few minutes conservative
               beats one that flaps with each sweep. An UNOBSERVED window — no collector run logged and no
               row stored inside it — is collector silence, not the server going quiet: every active flag
               holds, and the hold is logged once per server (Debug: the collector's own Collection Stopped
               self-alert is the loud channel for a dead collector; this line only explains why a Cleared
               the operator might expect has not arrived). The once-flag resets on the next observed
               window so a second outage logs again. */
            var activePrefix = string.Create(
                CultureInfo.InvariantCulture, $"{serverKey}|{metricName}|");
            if (!window.Observed)
            {
                if (_activePgPoisonWaitAlert.Any(e => e.Value && e.Key.StartsWith(activePrefix, StringComparison.Ordinal))
                    && _pgPoisonWaitHoldLogged.TryAdd(serverKey, true))
                {
                    _logger.LogDebug(
                        "[{Server}] PostgreSQL poison wait window unobserved: no pg_wait_stats collector run logged and no row stored in the last {WindowMinutes} min — holding the standing alert(s) rather than announcing Cleared on collector silence (#3653)",
                        runtime.Config.DisplayName, PostgresAlertEvaluator.PoisonWaitWindowMinutes);
                }

                return;
            }

            _pgPoisonWaitHoldLogged.TryRemove(serverKey, out _);

            foreach (var entry in _activePgPoisonWaitAlert)
            {
                if (!entry.Value
                    || !entry.Key.StartsWith(activePrefix, StringComparison.Ordinal))
                {
                    continue;
                }

                var subject = entry.Key[activePrefix.Length..];
                if (firingSubjects.Contains(subject))
                {
                    continue;
                }

                _activePgPoisonWaitAlert[entry.Key] = false;
                await NotifyPgResolutionAsync(serverKey, snapshot.ServerName, metricName, "Poison Waits Cleared",
                    $"{snapshot.ServerName}: {subject} accumulated wait back below threshold");
                readClock.Restart();
            }
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "[{Server}] PostgreSQL poison wait alert evaluation failed after {ElapsedMs} ms: {Message}",
                runtime.Config.DisplayName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures.RecordReadFailure(snapshot.ServerKey, "PostgreSQL poison wait alert read", readClock.ElapsedMilliseconds);
        }
    }

    /// <summary>
    /// Writes a Postgres Deadlocks/Blocking resolution the same way <see cref="BuildAlertEngine"/>'s
    /// <c>resolutionCallback</c> does for the SQL Server families: a log line via
    /// <see cref="AlertFiringLog.Resolved"/> and a history row via
    /// <see cref="DarlingSelfAlertEvaluator.BuildResolutionRecord"/>, written by <see cref="_alertDeliverer"/>'s
    /// resolution send (#5825), which also posts the clear where the delivered fire went when the store sends resolutions. Best-effort: a history-write failure here must
    /// not be allowed to look like the alert itself failed, since the condition genuinely did clear.
    /// </summary>
    private async Task NotifyPgResolutionAsync(
        string serverKey, string serverName, string metricName, string title, string message)
    {
        /* title, not metricName: AlertFiringLog deliberately uses different strings for Fired ("Deadlocks
           Detected") vs Resolved ("Deadlocks Cleared") so the pair is distinguishable without reading the
           log level — every other call site (the resolutionCallback closure above,
           DarlingSelfAlertEvaluator) passes the title-like value here. */
        _logger.LogInformation("{Line}", AlertFiringLog.Resolved(serverName, title, message));

        if (_historyStore is null)
        {
            return;
        }

        try
        {
            var resolution = new AlertResolution(serverKey, serverName, metricName, title, message);
            /* #5825: through the deliverer, so a delivered fire's clear goes where the fire went. */
            if (_alertDeliverer is not null)
            {
                await _alertDeliverer.DeliverResolutionAsync(resolution);
            }
            else
            {
                await _historyStore.RecordAlertAsync(DarlingSelfAlertEvaluator.BuildResolutionRecord(resolution));
            }
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: a history WRITE, not a condition read. */
            _logger.LogWarning("Could not record Postgres alert resolution for {Server}/{Metric}: {Message}",
                serverName, metricName, ex.Message);
        }
    }

    /// <summary>#12274: what one standing-alert family's read came back with: whether it answered, the capture time it was judged on, and the findings it produced.</summary>
    internal sealed record PgStandingRead(PostgresReadStatus Status, DateTime? NewestSampleUtc, IReadOnlyList<PostgresAlertEvaluator.Finding> Findings);

    /// <summary>
    /// #12274: the subjects whose standing alert a read clears. Only an answered read clears: a read with no sample (the collector stored nothing inside the freshness window)
    /// freezes every standing alert where it stands, because silence is not health (#3653). An answered read clears each standing subject that has no finding now.
    /// </summary>
    internal static List<string> PgStandingToClear(
        IEnumerable<string> standingSubjects, PostgresReadStatus status, IReadOnlyCollection<string> firingSubjects) =>
        status != PostgresReadStatus.Ok
            ? new List<string>()
            : standingSubjects.Where(subject => !firingSubjects.Contains(subject)).ToList();

    /// <summary>
    /// #12287: runs the persistence gate over one answered read of a standing-alert family and returns the subjects whose incident is open after it. A subject breaching now advances
    /// its streak toward <paramref name="breachSamples"/>, a subject not breaching advances its clear streak toward <paramref name="clearSamples"/>, and an open subject stays open through
    /// the clear streak, so one dip under the line neither closes it nor sends a cleared notice. The streak moves once per collection: a sweep that reads the same sample instant again counts nothing
    /// (the sweep is 30 seconds and the collector a minute). A subject with no streak and no open incident is dropped from the state.
    /// </summary>
    internal static HashSet<string> PgGateObserve(
        ConcurrentDictionary<string, (PersistenceState State, DateTime? LastSampleUtc)> gateState, string prefix, DateTime? sampleUtc,
        IReadOnlySet<string> breachingSubjects, int breachSamples, int clearSamples)
    {
        var subjects = new HashSet<string>(breachingSubjects, StringComparer.Ordinal);
        foreach (var key in gateState.Keys)
        {
            if (key.StartsWith(prefix, StringComparison.Ordinal))
            {
                subjects.Add(key[prefix.Length..]);
            }
        }

        var open = new HashSet<string>(StringComparer.Ordinal);
        foreach (var subject in subjects)
        {
            var key = prefix + subject;
            var (state, last) = gateState.TryGetValue(key, out var prior) ? prior : (PersistenceState.Initial, (DateTime?)null);
            if (sampleUtc is null || last != sampleUtc)
            {
                state = AlertPersistenceGate.Evaluate(state, breachingSubjects.Contains(subject), breachSamples, clearSamples).State;
                last = sampleUtc ?? last;
            }

            if (state.Firing)
            {
                open.Add(subject);
            }

            if (state.Firing || state.ConsecutiveBreaches > 0)
            {
                gateState[key] = (state, last);
            }
            else
            {
                gateState.TryRemove(key, out _);
            }
        }

        return open;
    }

    /// <summary>
    /// #12274: the connection saturation, idle in transaction, replication lag and low storage alerts, each read as <c>{Status, NewestSampleUtc, values}</c> and judged by
    /// <see cref="PostgresAlertEvaluator"/>. Their own pass beside the Tier 0 group, because they are standing alerts with a cleared notice, which that group does not send.
    /// </summary>
    private async Task EvaluatePgConnectionAlertsAsync(
        ServerRuntime runtime, AlertServerSnapshot snapshot, DarlingConfig config, CancellationToken cancellationToken)
    {
        if (_postgres is null || _alertDeliverer is null)
        {
            return;
        }

        var adapter = new DarlingPostgresAlertReadAdapter(_postgres);

        await EvaluatePgStandingFamilyAsync(
            runtime, snapshot, PostgresAlertEvaluator.ConnectionSaturationMetric, PostgresAlertEvaluator.ConnectionSaturationClearedTitle,
            "PostgreSQL connection saturation alert read",
            _ => $"{snapshot.ServerName}: connections are back under {PostgresAlertEvaluator.ConnectionWarningPercent:0}% of the usable ceiling",
            async () =>
            {
                var read = await adapter.GetConnectionSaturationAsync(runtime.ServerId, cancellationToken);
                /* #12287: the count is judged the way the idle read is: a sample older than the larger of two cycles of the collector's effective cadence and ten minutes is no sample,
                   so a stopped collector neither re-pages on its last breaching sample at every cooldown nor clears a standing alert. */
                var collectorMinutes = CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(
                    StoreConfigProvider.ResolveSchedule("pg_database_stats", runtime.ServerId, _scheduleOverrides).FrequencyMinutes);
                if (read.Status == PostgresReadStatus.Ok && IsPgLongRunningSampleStale(read.NewestSampleUtc, DateTime.UtcNow, collectorMinutes))
                {
                    read = read with { Status = PostgresReadStatus.NoSample };
                }

                var finding = PostgresAlertEvaluator.EvaluateConnectionSaturation(read);
                return new PgStandingRead(read.Status, read.NewestSampleUtc, finding is null ? [] : [finding]);
            },
            cancellationToken,
            (PostgresAlertEvaluator.ConnectionSaturationBreachSamples, PostgresAlertEvaluator.ConnectionSaturationClearSamples));

        await EvaluatePgStandingFamilyAsync(
            runtime, snapshot, PostgresAlertEvaluator.IdleInTransactionMetric, PostgresAlertEvaluator.IdleInTransactionClearedTitle,
            "PostgreSQL idle in transaction alert read",
            database => $"{snapshot.ServerName}: no session in {database} has been idle in a transaction past {PostgresAlertEvaluator.IdleInTransactionMinutes} minutes while holding back the vacuum horizon",
            async () =>
            {
                var read = await adapter.GetIdleInTransactionAsync(runtime.ServerId, cancellationToken);
                /* The capture is an exception capture, so it is judged the way the Long-Running Query page judges its own: a capture older than the larger of
                   two cycles of the collector's effective cadence and ten minutes is no sample, and a standing alert stays standing. */
                var collectorMinutes = CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(
                    StoreConfigProvider.ResolveSchedule("pg_session_states", runtime.ServerId, _scheduleOverrides).FrequencyMinutes);
                if (read.Status == PostgresReadStatus.Ok && IsPgLongRunningSampleStale(read.NewestSampleUtc, DateTime.UtcNow, collectorMinutes))
                {
                    read = read with { Status = PostgresReadStatus.NoSample };
                }

                return new PgStandingRead(read.Status, read.NewestSampleUtc, PostgresAlertEvaluator.EvaluateIdleInTransaction(read));
            },
            cancellationToken);

        await EvaluatePgStandingFamilyAsync(
            runtime, snapshot, PostgresAlertEvaluator.ReplicationLagMetric, PostgresAlertEvaluator.ReplicationLagClearedTitle,
            "PostgreSQL replication lag alert read",
            standby => $"{snapshot.ServerName}: {standby} is no longer behind on both WAL bytes and replay age, and is in the newest samples again",
            async () =>
            {
                var collectorMinutes = CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(
                    StoreConfigProvider.ResolveSchedule("pg_replication_stats", runtime.ServerId, _scheduleOverrides).FrequencyMinutes);
                var read = await adapter.GetReplicationLagAsync(runtime.ServerId, collectorMinutes, cancellationToken);
                /* #12303: the run is judged the way the other two families judge theirs: older than the larger of two cycles of the collector's own cadence and ten minutes is no sample, so a stopped
                   collector neither re-pages on its last breaching sample at each cooldown nor clears a standing alert. */
                if (read.Status == PostgresReadStatus.Ok && IsPgLongRunningSampleStale(read.NewestSampleUtc, DateTime.UtcNow, collectorMinutes))
                {
                    read = read with { Status = PostgresReadStatus.NoSample };
                }

                return new PgStandingRead(read.Status, read.NewestSampleUtc, PostgresAlertEvaluator.EvaluateReplicationLag(read));
            },
            cancellationToken,
            (PostgresAlertEvaluator.ReplicationLagBreachSamples, PostgresAlertEvaluator.ReplicationLagClearSamples));

        /* #12274: the Low Disk switch turns the PostgreSQL storage alert off with the SQL Server one, and a standing alert stays where it stands, as High CPU does. The bars are the shared
           Low Disk knobs as resolved for this server, so a per-server override of the SQL Server alert holds here too. */
        var alertSettings = new DarlingAlertSettings(config, _logger);
        if (alertSettings.LowDiskEnabled)
        {
            var bars = new PostgresStorageBars(
                _thresholdOverrides.Resolve(AlertThresholdKey.LowDiskThresholdPercent, snapshot.ServerKey, null, alertSettings.LowDiskThresholdPercent),
                _thresholdOverrides.Resolve(AlertThresholdKey.LowDiskThresholdGb, snapshot.ServerKey, null, alertSettings.LowDiskThresholdGb),
                _thresholdOverrides.Resolve(AlertThresholdKey.DiskCriticalFreePercent, snapshot.ServerKey, null, alertSettings.DiskCriticalFreePercent),
                _thresholdOverrides.Resolve(AlertThresholdKey.DiskCriticalFreeGb, snapshot.ServerKey, null, alertSettings.DiskCriticalFreeGb),
                alertSettings.ExcludedVolumes);

            await EvaluatePgStandingFamilyAsync(
                runtime, snapshot, PostgresAlertEvaluator.StorageLowMetric, PostgresAlertEvaluator.StorageLowClearedTitle,
                "PostgreSQL low storage alert read",
                volume => $"{snapshot.ServerName}: {volume} is back above the Low Disk bars",
                async () =>
                {
                    var read = await adapter.GetStorageAsync(runtime.ServerId, cancellationToken);
                    return new PgStandingRead(read.Status, read.NewestSampleUtc, PostgresAlertEvaluator.EvaluateStorage(read, bars));
                },
                cancellationToken,
                (PostgresAlertEvaluator.StorageBreachSamples, PostgresAlertEvaluator.StorageClearSamples));
        }
    }

    /// <summary>
    /// #12274: one standing-alert family. An answered read fires each finding (a cooldown per subject and severity, so a climb from Warning to Critical pages at once), remembers
    /// the subject as standing, and sends a cleared notice for each standing subject the read no longer shows. A read with no sample does neither (<see cref="PgStandingToClear"/>).
    /// The standing set is in memory, as the Long-Running Query alert's active flag is: after a restart a condition that cleared during the restart sends no notice.
    /// </summary>
    private async Task EvaluatePgStandingFamilyAsync(
        ServerRuntime runtime, AlertServerSnapshot snapshot, string metricName, string clearedTitle, string alertReadName,
        Func<string, string> clearedMessage, Func<Task<PgStandingRead>> read, CancellationToken cancellationToken,
        (int BreachSamples, int ClearSamples)? gate = null)
    {
        var readClock = Stopwatch.StartNew();
        try
        {
            var result = await read();
            readClock.Restart();
            if (result.Status != PostgresReadStatus.Ok)
            {
                return;
            }

            var now = DateTime.UtcNow;
            var cooldown = TimeSpan.FromMinutes(Math.Max(1, _alertCooldownMinutes));
            var prefix = string.Create(CultureInfo.InvariantCulture, $"{snapshot.ServerKey}|{metricName}|");

            var firing = result.Findings.Select(f => f.Subject).ToHashSet(StringComparer.Ordinal);
            IReadOnlyList<PostgresAlertEvaluator.Finding> findings = result.Findings;
            if (gate is { } persistence)
            {
                /* #12287: a presence-shaped condition pages at K consecutive collections and closes after the clear count, so one breaching sample pages nothing and one dip clears nothing. */
                var gateOpen = PgGateObserve(
                    _pgStandingGate, string.Create(CultureInfo.InvariantCulture, $"{snapshot.ServerKey}|{metricName}|"), result.NewestSampleUtc,
                    firing, persistence.BreachSamples, persistence.ClearSamples);
                findings = result.Findings.Where(f => gateOpen.Contains(f.Subject)).ToList();
                firing = gateOpen;
            }

            var standing = _pgStandingSubjects.Keys
                .Where(k => k.StartsWith(prefix, StringComparison.Ordinal))
                .Select(k => k[prefix.Length..])
                .ToList();
            foreach (var subject in PgStandingToClear(standing, result.Status, firing))
            {
                _pgStandingSubjects.TryRemove(prefix + subject, out _);
                await NotifyPgResolutionAsync(snapshot.ServerKey, snapshot.ServerName, metricName, clearedTitle, clearedMessage(subject));
                readClock.Restart();
            }

            foreach (var finding in findings)
            {
                _pgStandingSubjects[prefix + finding.Subject] = true;

                var cooldownKey = string.Create(CultureInfo.InvariantCulture, $"{prefix}{finding.Subject}|{finding.Severity}");
                if (LastFiredStamp.TryGet(_lastPgStandingAlert, cooldownKey, now, out var last) && now - last < cooldown)
                {
                    continue;
                }

                _lastPgStandingAlert[cooldownKey] = now;

                var mute = JudgeMute(new AlertMuteContext
                {
                    ServerName = snapshot.ServerName,
                    ServerId = snapshot.ServerId,
                    MetricName = finding.MetricName,
                    DatabaseName = metricName == PostgresAlertEvaluator.IdleInTransactionMetric ? finding.Subject : null,
                });

                var delivery = await _alertDeliverer!.DeliverAndReportAsync(
                    new AlertOutcome(
                        snapshot.ServerKey,
                        snapshot.ServerName,
                        finding.MetricName,
                        finding.CurrentValue,
                        finding.ThresholdValue,
                        Context: AlertSampleAge.Stamp(
                            new AlertContext
                            {
                                Incidents = new List<AlertIncident>
                                {
                                    BuildPgSubjectIncident(snapshot.FingerprintServerName, finding.MetricName, finding.Subject, finding.Subject),
                                },
                            },
                            "collection", result.NewestSampleUtc, now),
                        DetailText: null,
                        finding.NumericCurrentValue,
                        finding.NumericThresholdValue,
                        Muted: mute.Muted,
                        Severity: finding.Severity,
                        ShortMessage: finding.ShortMessage,
                        Hold: mute.Hold),
                    cancellationToken);
                readClock.Restart();

                /* #4795: a send that reached no channel gets its cooldown stamp back-dated, so the next sweep that still sees the condition fires it again. */
                AfterPgFire(finding.MetricName, _lastPgStandingAlert, cooldownKey, now, cooldown, delivery);
            }
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "[{Server}] {Label} alert evaluation failed after {ElapsedMs} ms: {Message}",
                runtime.Config.DisplayName, alertReadName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures.RecordReadFailure(snapshot.ServerKey, alertReadName, readClock.ElapsedMilliseconds);
        }
    }

    /// <summary>#9501: the first and the latest sample of the capacity-at-ceiling run being held, for the alert's detail.
    /// <paramref name="StartedInThisProcess"/> is true only when the run began in this process from a held count of zero, so
    /// <paramref name="Start"/> is the real start. The run is kept in memory and the saved record holds only a count, so after a
    /// restart in the middle of a held run <paramref name="Start"/> is the first sample this process saw, and the detail says
    /// "since at least" for it.</summary>
    internal sealed record PgCapacityRun(
        DarlingPgCpuUtilizationReader.CpuSample Start, DarlingPgCpuUtilizationReader.CpuSample Latest, bool StartedInThisProcess);

    /// <summary>
    /// The "Capacity at ceiling" alert (#9501), for a serverless PostgreSQL target whose capacity sits at or over the bar while instance
    /// CPU stays under it. Serverless v2 scales on memory and buffer cache as well as CPU, so a touch of the ceiling for a minute or
    /// two is routine and says nothing, and one that holds is real pressure that no High CPU page covers. It replaces the held High
    /// CPU digest row #7082 wrote for every single such sample.
    ///
    /// <para>It is a gate of its own over the same samples <see cref="EvaluatePgCpuAsync"/> reads: its own persisted record under
    /// <see cref="AlertEngine.PgCapacityCeilingMetric"/>, its own observed-sample watermark, its own cooldown stamp, five
    /// consecutive samples to open (<see cref="AlertEngine.PgCapacityCeilingSamples"/>) and <see cref="AlertEngine.CpuClearSamples"/> to
    /// clear. A sample with capacity and instance CPU both at the bar is the High CPU gate's, and counts here as a sample that is not
    /// held. A sample with no capacity figure neither counts toward the five nor clears an open alert (the same freeze the High CPU
    /// gate applies to a serverless minute with no ACU point). It rides <see cref="DarlingAlertSettings.CpuEnabled"/> and
    /// <see cref="DarlingAlertSettings.CpuThresholdPercent"/>, the two knobs the High CPU alert reads, and goes through the same
    /// deliverer, so mute rules, routes and the agent route apply to it by its own name.</para>
    ///
    /// <para>Opening takes memory evidence as well (#10160): the five held samples AND free plus cached memory at the end of the
    /// held run under half of its start (<see cref="PgCapacityMemoryEvidence"/>). A target that scales for buffer cache with memory
    /// still free or cached is not under pressure. With no memory figure at either end the five samples alone open it. When the five
    /// hold and memory is steady nothing opens, the held count stays at the threshold, and each further held sample tests memory
    /// again, so a halving later in the same run opens it. Clearing is unchanged.</para>
    /// </summary>
    private async Task EvaluatePgCapacityCeilingAsync(
        ServerRuntime runtime, AlertServerSnapshot snapshot, DarlingConfig config, CancellationToken cancellationToken)
    {
        if (_postgres is null || _alertDeliverer is null)
        {
            return;
        }

        var alertSettings = new DarlingAlertSettings(config, _logger);

        if (!alertSettings.CpuEnabled)
        {
            /* Turning the feature off is not capacity recovering: the gate stays as it stands, as it does for High CPU. */
            return;
        }

        const string metricName = AlertEngine.PgCapacityCeilingMetric;
        var key = snapshot.ServerKey;
        var stateStore = new PgAlertStateStore(_postgres, _logger);

        var readClock = Stopwatch.StartNew();
        try
        {
            var now = DateTime.UtcNow;

            /* Seeded once per key from the saved record, the way EvaluatePgCpuAsync does (#3282, #7295): a restart must not forget an
               open alert and announce it again, and a load that cannot read the store throws into the catch below and is retried. */
            if (!_pgCapacityPersistenceSeeded.ContainsKey(key))
            {
                var seeded = await _seedLoadCap.LoadOrSeedEmptyAsync(
                    () => stateStore.LoadAlertPersistenceAsync(key, metricName),
                    _logger, nameof(PgAlertStateStore), key, "capacity at ceiling persistence record", "PostgreSQL capacity at ceiling persistence seed");
                readClock.Restart();
                _pgCapacityPersistenceSeeded[key] = true;
                if (seeded.HasValue)
                {
                    _pgCapacityPersistence[key] = seeded.Value;
                    if (seeded.Value.State.Firing)
                    {
                        _lastPgCapacityAlert[key] = now;
                    }
                }
            }

            var priorRecord = _pgCapacityPersistence.TryGetValue(key, out var cached)
                ? cached
                : AlertPersistenceRecord.Initial;

            var samples = await DarlingPgCpuUtilizationReader.GetSamplesSinceAsync(
                _postgres, runtime.ServerId, priorRecord.LastObservedSampleUtc, now, cancellationToken);
            readClock.Restart();

            var record = priorRecord;
            var outcome = PersistenceOutcome.None;
            DarlingPgCpuUtilizationReader.CpuSample? lastCounted = null;
            double? lastCapacityPercent = null;
            _pgCapacityRun.TryGetValue(key, out var run);

            /* At most one edge per pass, the shape EvaluatePgCpuAsync has: the loop stops at the first Fire or Resolve and the rest of
               the batch waits for the next sweep, so a fire and a resolve are never folded into one. */
            foreach (var sample in samples)
            {
                var capacityPercent = FleetCpuProvenance.CpuBandInputPercent(
                    sample.CpuPercent, sample.AcuUtilizationPercent, FleetCpuSource.PerformanceInsights);

                /* No capacity figure: not held, not a clear, and the gate state stays as it is. `continue`, not `break`, because this
                   is not an edge. The watermark still moves past the sample, in memory only, so a target that never reports a capacity
                   figure (a provisioned one has no ACU) does not read the same batch again on every sweep. */
                if (!capacityPercent.HasValue)
                {
                    record = new AlertPersistenceRecord(record.State, sample.SampleTimeUtc);
                    continue;
                }

                var held = PgCapacityCeilingBreaches(capacityPercent, sample.CpuPercent, alertSettings.CpuThresholdPercent);
                var evaluation = AlertPersistenceGate.Evaluate(
                    record.State, held, AlertEngine.PgCapacityCeilingSamples, AlertEngine.CpuClearSamples);

                /* The run follows the gate. A held sample starts or continues it. A sample that is not held ends it only while the
                   gate is not firing: a one-sample dip under an open alert leaves the alert open (it takes CpuClearSamples to
                   resolve), so the run keeps its start and its memory figures, and the next held sample continues it. */
                run = held
                    ? new PgCapacityRun(
                        run?.Start ?? sample, sample,
                        /* A run found in memory keeps its flag. A new one is exact only when the gate held no count before this sample
                           and is not already open (an open alert with no run in memory began before this process saw it). */
                        run?.StartedInThisProcess ?? (!record.State.Firing && record.State.ConsecutiveBreaches == 0))
                    : evaluation.State.Firing ? run : null;

                /* #10160: five held samples are the way in, and memory evidence over the held run is the other half. A target that
                   scales for buffer cache keeps most memory free or cached and is not under pressure, so a Fire edge with steady
                   memory opens nothing. The count stays at the threshold with the alert not open: the run stays held, and each
                   later held sample meets the gate's Fire edge again and re-tests memory, so a halving that arrives within the same
                   run opens it. A sample that is not held resets the count to zero, as it does for any other gate. */
                if (evaluation.Outcome == PersistenceOutcome.Fire && !PgCapacityMemoryEvidence(run!))
                {
                    evaluation = new PersistenceEvaluation(evaluation.State with { Firing = false }, PersistenceOutcome.None);
                }

                record = new AlertPersistenceRecord(evaluation.State, sample.SampleTimeUtc);
                lastCounted = sample;
                lastCapacityPercent = capacityPercent;

                if (evaluation.Outcome != PersistenceOutcome.None)
                {
                    outcome = evaluation.Outcome;
                    break;
                }
            }

            if (run is null)
            {
                _pgCapacityRun.TryRemove(key, out _);
            }
            else
            {
                _pgCapacityRun[key] = run;
            }

            if (!record.Equals(priorRecord))
            {
                _pgCapacityPersistence[key] = record;

                /* A pass that only moved the watermark past samples with no capacity figure leaves the saved record alone: nothing in
                   the state changed, and a restart that reads those samples again counts none of them. */
                if (lastCounted is not null)
                {
                    await stateStore.SaveAlertPersistenceAsync(key, metricName, record);
                    readClock.Restart();
                }
            }

            var cooldown = TimeSpan.FromMinutes(Math.Max(1, _alertCooldownMinutes));

            /* The standing condition, as for High CPU: most sweeps see no new sample, so an open alert's reminder (and a retry after a
               failed send) asks the latest reading whether the ceiling still holds. It never moves the gate or the watermark. */
            if (lastCounted is null && record.State.Firing)
            {
                var standing = await DarlingPgCpuUtilizationReader.GetLatestAsync(
                    _postgres, runtime.ServerId, now, cancellationToken);
                readClock.Restart();
                if (standing is not null)
                {
                    lastCapacityPercent = FleetCpuProvenance.CpuBandInputPercent(
                        standing.CpuPercent, standing.AcuUtilizationPercent, FleetCpuSource.PerformanceInsights);
                    lastCounted = new DarlingPgCpuUtilizationReader.CpuSample(
                        standing.SampleTimeUtc, standing.CpuPercent, standing.AcuUtilizationPercent,
                        standing.ServerlessCapacityAcu, standing.MaxConfiguredAcu,
                        /* The single-latest read carries no memory (LatestCpuSql selects none); stated, not defaulted. */
                        Memory: null);
                }
            }

            var holding = lastCounted is not null
                && PgCapacityCeilingBreaches(lastCapacityPercent, lastCounted.CpuPercent, alertSettings.CpuThresholdPercent);

            if (record.State.Firing && holding)
            {
                var cooldownElapsed = !LastFiredStamp.TryGet(_lastPgCapacityAlert, key, now, out var last)
                    || now - last >= cooldown;
                if (!cooldownElapsed)
                {
                    return;
                }

                _lastPgCapacityAlert[key] = now;

                var mute = JudgeMute(new AlertMuteContext
                {
                    ServerName = snapshot.ServerName,
                    ServerId = snapshot.ServerId,
                    MetricName = metricName,
                });

                var reading = lastCounted!;
                var capacity = lastCapacityPercent!.Value;
                var heldRun = run ?? new PgCapacityRun(reading, reading, StartedInThisProcess: false);
                var delivery = await _alertDeliverer.DeliverAndReportAsync(
                    new AlertOutcome(
                        key,
                        snapshot.ServerName,
                        metricName,
                        $"{capacity:F0}%",
                        $"{alertSettings.CpuThresholdPercent}%",
                        Context: AlertSampleAge.Stamp(null, "CPU", reading.SampleTimeUtc, now),
                        DetailText: BuildPgCapacityCeilingDetail(
                            heldRun, capacity, alertSettings.CpuThresholdPercent, AlertEngine.PgCapacityCeilingSamples),
                        NumericCurrentValue: capacity,
                        NumericThresholdValue: alertSettings.CpuThresholdPercent,
                        Muted: mute.Muted, Hold: mute.Hold,
                        Severity: AlertSeverityLevel.Warning,
                        ShortMessage:
                            $"Capacity held at {capacity:F0}% {FleetCpuProvenance.CapacityDenominator} with instance CPU at "
                            + $"{reading.CpuPercent:F0}% (threshold: {alertSettings.CpuThresholdPercent}%)"),
                    cancellationToken);
                readClock.Restart();

                /* Only the cooldown stamp moved before the send; the record stays Firing, so a send that failed on every channel is
                   retried on a later sweep through this same arm (#4795). */
                AfterPgFire(metricName, _lastPgCapacityAlert, key, now, cooldown, delivery);
            }
            else if (outcome == PersistenceOutcome.Resolve)
            {
                await NotifyPgResolutionAsync(key, snapshot.ServerName, metricName, AlertFamily.CapacityAtCeilingClearedTitle,
                    $"{snapshot.ServerName}: capacity is no longer held at the ceiling with low instance CPU");
            }
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "[{Server}] PostgreSQL capacity at ceiling alert evaluation failed after {ElapsedMs} ms: {Message}",
                runtime.Config.DisplayName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures.RecordReadFailure(snapshot.ServerKey, "PostgreSQL capacity at ceiling alert read", readClock.ElapsedMilliseconds);
        }
    }

    /// <summary>The detail text of a "Capacity at ceiling" alert (#9501): capacity and the ACU pair and instance CPU of the latest
    /// sample, then free plus cached memory at the start of the held run and at its end. The ACU line shows only when both halves
    /// were sampled and the memory line only when both samples carry both figures, so no line states a figure that was not measured.
    /// "Free plus cached" is what the store holds (<c>memory_free_bytes</c> and <c>memory_cached_bytes</c>); it does not hold the
    /// CloudWatch FreeableMemory metric.</summary>
    internal static string BuildPgCapacityCeilingDetail(PgCapacityRun run, double capacityPercent, int thresholdPercent, int heldSamples)
    {
        var latest = run.Latest;
        var text = new System.Text.StringBuilder();
        text.Append(CultureInfo.InvariantCulture, $"  Capacity: {capacityPercent:F0}% {FleetCpuProvenance.CapacityDenominator}\n");
        if (latest.ServerlessCapacityAcu.HasValue && latest.MaxConfiguredAcu.HasValue)
        {
            text.Append(CultureInfo.InvariantCulture, $"  Allocated: {latest.ServerlessCapacityAcu:0.#} ACU of a {latest.MaxConfiguredAcu:0.#} ACU maximum\n");
        }

        text.Append(CultureInfo.InvariantCulture, $"  Instance CPU: {latest.CpuPercent:F0}% of currently allocated capacity (under the threshold)\n");
        if (PgFreePlusCachedBytes(run.Start.Memory) is { } startBytes && PgFreePlusCachedBytes(latest.Memory) is { } endBytes)
        {
            text.Append(CultureInfo.InvariantCulture,
                $"  Free plus cached memory: {FormatPgGiB(startBytes)} at the start of the run, {FormatPgGiB(endBytes)} now\n");
        }

        text.Append(CultureInfo.InvariantCulture, $"  Threshold: {thresholdPercent}% on capacity\n");
        text.Append(CultureInfo.InvariantCulture,
            $"  Held: {heldSamples} or more consecutive samples, since {(run.StartedInThisProcess ? "" : "at least ")}{run.Start.SampleTimeUtc:HH:mm} UTC");
        return text.ToString();
    }

    /// <summary>#10160: the memory half of the "Capacity at ceiling" opening rule. True when free plus cached memory at the end of
    /// the held run is less than half of what it was at the start (exactly half is not enough). True as well when either end has no
    /// figure, so a target that carries no memory samples opens on the five samples alone, as it did before.</summary>
    internal static bool PgCapacityMemoryEvidence(PgCapacityRun run) =>
        PgFreePlusCachedBytes(run.Start.Memory) is { } startBytes && PgFreePlusCachedBytes(run.Latest.Memory) is { } endBytes
            ? endBytes * 2 < startBytes
            : true;

    /// <summary>Free plus cached host memory of one sample, or null when either figure was not measured: half of the pair would
    /// read as a smaller number than the host has.</summary>
    internal static long? PgFreePlusCachedBytes(DarlingPgCpuUtilizationReader.HostMemory? memory) =>
        memory is { FreeBytes: { } free, CachedBytes: { } cached } ? free + cached : null;

    private static string FormatPgGiB(long bytes) =>
        string.Create(CultureInfo.InvariantCulture, $"{bytes / 1073741824.0:0.0} GiB");

    /// <summary>
    /// Pure mapping, pulled out of <see cref="EvaluatePgDeadlocksAsync"/> so it is testable without a
    /// Postgres connection or an <see cref="IAlertDeliverer"/> fake — the same "pure, testable seam"
    /// reasoning <see cref="CadencePhaseOffset"/> already gets in this file. One <see cref="AlertIncident"/>
    /// per distinct deadlock (rows arrive pre-deduplicated by <c>deadlock_hash</c>, see
    /// <see cref="DarlingPgDeadlockReader.GetDeadlocksAsync"/>'s own doc comment), falling back to pid +
    /// participant count when the victim's statement text was not resolvable (permissions, or a graph
    /// shape the log parser did not recognise).
    /// </summary>
    internal static AlertIncident BuildPgDeadlockIncident(DarlingPgDeadlockReader.PgDeadlockRow row) =>
        new(
            row.DeadlockHash,
            new[]
            {
                /* AlertContextBuilders.TruncateText, not the raw statement: every other query-text field
                   this codebase puts on an AlertIncident (Blocked Query/Blocking Query/Victim SQL/Query,
                   AlertContextBuilders.cs:80,82,165,491,561) goes through it first, and deadlock victim
                   statements are commonly multi-line formatted DML with no SQL-Server-style length cap —
                   without this, a multi-line statement breaks the one-line-per-incident rendering and an
                   unbounded one can bloat the stored context past what Slack/Teams will accept. */
                string.IsNullOrWhiteSpace(row.VictimStatement)
                    ? $"victim pid {row.VictimPid}, {row.ParticipantCount} {(row.ParticipantCount == 1 ? "participant" : "participants")}"
                    : AlertContextBuilders.TruncateText(row.VictimStatement!),
            });

    /// <summary>
    /// Which root blocker each captured chain belongs to, worst sample first per root — pulled out of
    /// <see cref="EvaluatePgBlockingAsync"/> for the same testability reason as
    /// <see cref="BuildPgDeadlockIncident"/>.
    /// <para><see cref="EvaluatePgBlockingAsync"/> feeds this from
    /// <see cref="DarlingPgBlockingReader.GetPgBlockingChainsDedupedByRootAsync"/> (#2714), which already
    /// dedupes by root INSIDE the query, ordered worst-first (widest chain, then deepest, then most recent) —
    /// see that method's own doc comment. So the rows arriving here are typically already at most one per
    /// root, and this method's own
    /// "keep the FIRST row seen per root" dedup is now a no-op safety net rather than the only thing standing
    /// between a real distinct root and an undercount — kept because the sentinel-identity handling below
    /// (<c>RootBackendId == 0</c>) is still load-bearing regardless of which reader supplies the rows, and
    /// because nothing stops a future call site from wiring this to the raw, non-deduped
    /// <see cref="DarlingPgBlockingReader.GetPgBlockingChainsAsync"/> again (guarded by
    /// <c>EvaluatePgBlockingAsync_CallsTheDedupedByRootReader_NotTheRawOne</c>).</para>
    /// <para><b><c>RootBackendId == 0</c> is the vanished-blocker sentinel, and it needs its OWN identity to
    /// dedupe against, not the raw backend id.</b> <c>PgBlockingCollector</c> writes
    /// <c>coalesce(blocker.backend_id, 0)</c> when the root's own row had already left
    /// <c>pg_stat_activity</c> by capture time, so every genuinely different vanished-root incident shares
    /// the literal value 0 — <c>DarlingPgBlockingReader</c>'s own <c>recurrence</c> CTE excludes
    /// <c>blocking_backend_id &lt;&gt; 0</c> for the identical reason. Two failure modes sit on either side
    /// of this, and both were caught by review before shipping:
    /// <list type="bullet">
    /// <item>Grouping by the raw <c>RootBackendId</c> (as if 0 were a real id) collapses two UNRELATED
    /// vanished-root incidents into one entry and merges their fingerprints — an undercount.</item>
    /// <item>Never deduping sentinel rows at all re-introduces the #1091/#2704/#2708 re-fire class for
    /// exactly this case: the SAME persisting vanished-root block, sampled every sweep, would add a new
    /// list entry every cycle, so <see cref="RollingCountAlertGate"/>'s watermark keeps climbing and the
    /// alert re-fires every cooldown for one ongoing incident.</item>
    /// </list>
    /// The fix is <c>RootPid</c> as the sentinel case's dedup identity — the same value
    /// <see cref="BuildPgBlockingIncident"/> already folds into that case's <c>DedupKey</c> — which narrows
    /// the risk to pid reuse inside one rolling 1-hour window, far smaller than either failure mode
    /// above.</para>
    /// </summary>
    internal static List<DarlingPgBlockingReader.PgBlockingChainRow> WorstPgBlockingChainPerRoot(
        IReadOnlyList<DarlingPgBlockingReader.PgBlockingChainRow> rows)
    {
        var result = new List<DarlingPgBlockingReader.PgBlockingChainRow>();
        var seenRealBackendIds = new HashSet<long>();
        var seenSentinelPids = new HashSet<int>();

        foreach (var row in rows)
        {
            /* Never deduping the sentinel at all (an earlier version of this method) traded one bug for
               another: the SAME persisting vanished-root block, sampled every sweep, would then add a NEW
               list entry every cycle — RollingCountAlertGate's watermark keeps climbing as long as the
               count keeps climbing, re-firing "Blocking Detected" every cooldown for what is one ongoing
               incident (exactly the #1091/#2704/#2708 class this whole design exists to be immune to,
               reintroduced specifically for this case). Deduping the sentinel by RootPid instead is the
               narrower, correct trade: BuildPgBlockingIncident already treats RootPid as the sentinel
               case's usable identity (it is folded into that case's DedupKey below), and pid reuse inside
               one rolling 1-hour window is a far smaller risk than guaranteed re-alerting on every sweep
               for any persisting vanished-root block. */
            var isNew = row.RootBackendId == 0
                ? seenSentinelPids.Add(row.RootPid)
                : seenRealBackendIds.Add(row.RootBackendId);

            if (isNew)
            {
                result.Add(row);
            }
        }

        return result;
    }

    /// <summary>
    /// Pure mapping, pulled out of <see cref="EvaluatePgBlockingAsync"/> for the same testability reason as
    /// <see cref="BuildPgDeadlockIncident"/>. The dedup key is the root's synthetic backend identity (stable
    /// across samples of the same backend, unlike a reused pid — see the collector's own doc comment), not
    /// the pid alone.
    /// </summary>
    internal static AlertIncident BuildPgBlockingIncident(DarlingPgBlockingReader.PgBlockingChainRow row) =>
        new(
            /* The vanished-blocker sentinel (RootBackendId == 0, see WorstPgBlockingChainPerRoot's doc
               comment) needs a DedupKey too, not just a place in the list: IncidentCooldown.BuildKeys
               (PerformanceMonitor.Notifications/IncidentCooldown.cs) does incidents.Select(i =>
               i.DedupKey).Distinct() to build one cooldown key per fingerprint, so two genuinely distinct
               sentinel incidents both keyed "0" would collapse into one cooldown slot downstream — an
               unrelated PRIOR vanished-root incident's cooldown silently suppressing a genuinely NEW one's
               delivery, even though WorstPgBlockingChainPerRoot correctly kept both as separate list
               entries. Folding in RootPid and CapturedAt makes the sentinel case's key unique per incident
               the same way a real backend id already is on its own. */
            row.RootBackendId == 0
                ? string.Create(CultureInfo.InvariantCulture, $"0-pid{row.RootPid}-{row.CapturedAt:O}")
                : row.RootBackendId.ToString(CultureInfo.InvariantCulture),
            new[]
            {
                $"root pid {row.RootPid} blocking {row.TotalVictims} {(row.TotalVictims == 1 ? "session" : "sessions")}"
                    + (row.Databases.Length > 0 ? $" in [{string.Join(", ", row.Databases)}]" : string.Empty)
                    /* AlertContextBuilders.TruncateText — same reasoning as BuildPgDeadlockIncident's
                       VictimStatement: root queries are commonly multi-line and otherwise unbounded. */
                    + (string.IsNullOrWhiteSpace(row.RootQuery)
                        ? string.Empty
                        : $": {AlertContextBuilders.TruncateText(row.RootQuery!)}"),
            },
            WaitRange: row.WorstVictimWaitMs > 0
                ? (row.WorstVictimWaitMs / 1000.0).ToString("F1", CultureInfo.InvariantCulture) + "s"
                : null,
            /* #7083: the blocker's statement, the worst victim's statement and (above) the victim's wait, under the
               labels the SQL Server blocking incident uses, so the per-event card, the history row, the sensitive
               statement filter (it judges DetailFields) and the MCP dataDetail masker (it keys on these labels) treat
               them the same way. The root line in InvolvedObjects is kept as it was. */
            DetailFields: BuildPgBlockingDetailFields(row),
            Database: row.Databases.Length > 0 ? row.Databases[0] : null);

    private static List<AlertIncidentField> BuildPgBlockingDetailFields(DarlingPgBlockingReader.PgBlockingChainRow row)
    {
        var fields = new List<AlertIncidentField>();
        if (row.Databases.Length > 0)
        {
            fields.Add(new AlertIncidentField("Database", row.Databases[0]));
        }

        if (!string.IsNullOrWhiteSpace(row.WorstVictimQuery))
        {
            fields.Add(new AlertIncidentField("Blocked Query", AlertContextBuilders.TruncateText(row.WorstVictimQuery!)));
        }

        if (!string.IsNullOrWhiteSpace(row.RootQuery))
        {
            fields.Add(new AlertIncidentField("Blocking Query", AlertContextBuilders.TruncateText(row.RootQuery!)));
        }

        return fields;
    }

    /// <summary>
    /// The PostgreSQL "Blocking Detected" context (#7083): one self-contained detail item per root blocker (the first
    /// ten, like the SQL Server builder, then a "+N more" line), each carrying the database, the worst victim's
    /// statement, the blocker's statement and the victim's wait, so the detail text names them. <c>Incidents</c> holds the
    /// shown roots only, as the SQL Server card's do (<see cref="AlertContextBuilders.BuildBlockingContext"/>) and as the
    /// Long-Running Query card's do (<see cref="AddPgLongRunningSessionItems"/>), because the per-fingerprint cooldown
    /// and the delivery filter key on them (#10448). A root beyond the tenth has no detail item, so an incident for it
    /// would approve a card on its own while the filter drops the held-back shown roots, leaving a card that names
    /// nothing but "+N more". The "Blocking chain n of N" headings and the "+N more" line count every root, and the
    /// alert's headline value is the root count the caller passes to the engine, not <c>Incidents.Count</c>.
    /// </summary>
    internal static AlertContext BuildPgBlockingContext(IReadOnlyList<DarlingPgBlockingReader.PgBlockingChainRow> worstPerRoot)
    {
        const int maxShown = 10;
        var total = worstPerRoot.Count;
        var shown = worstPerRoot.Take(maxShown).Select(BuildPgBlockingIncident).ToList();
        var context = new AlertContext { Incidents = shown };
        for (var n = 0; n < shown.Count; n++)
        {
            context.Details.Add(AlertIncidentRenderer.BuildItem(
                shown[n],
                total == 1 ? "Blocking chain" : $"Blocking chain {n + 1} of {total}",
                includeDetailFields: true));
        }

        if (total > maxShown)
        {
            var more = total - maxShown;
            context.Details.Add(new AlertDetailItem
            {
                Heading = $"+{more} more distinct blocking {(more == 1 ? "chain" : "chains")}",
                Fields = new(),
            });
        }

        return context;
    }

    /// <summary>
    /// The newest collected CPU sample for one server, the read that gates CPU alerting. $1 server_id.
    ///
    /// <para><b>Ordered on <c>collection_time</c>, the hypertable's own partition column.</b>
    /// <c>TimescaleSupport.CreateHypertableSql</c> partitions every collector table on its
    /// <c>PrefixTimeColumnName</c>, and <c>CpuUtilizationCollector</c> does not override the
    /// <c>collection_time</c> default, so <c>sample_time</c> is an ordinary payload column carrying neither
    /// an index nor partition affinity. Ordering on the dimension is what earns TimescaleDB's ORDERED
    /// ChunkAppend: it walks chunks newest-first and stops at the first one that yields a row, so every older
    /// chunk plans as <c>never executed</c> and the read costs the same against thirty chunks as against one,
    /// compressed chunks included. Ordering on <c>sample_time</c> instead appends every chunk and top-N sorts
    /// the server's whole retained history to return a single row — 47,752 rows and 839 buffers at thirty
    /// one-day chunks, once per server per alert tick.</para>
    ///
    /// <para><b>The <c>sample_time</c> tiebreak is load-bearing, not decoration.</b> One poll writes up to 60
    /// ring-buffer samples under a single <c>collection_time</c>, and without it the read returns whichever of
    /// them the index reaches first — measured 59 minutes stale. The batch with the newest
    /// <c>collection_time</c> is always the one holding the newest <c>sample_time</c>, because the collector's
    /// watermark IS <c>sample_time</c>, so a poll only ever inserts samples above the previous high-water
    /// mark.</para>
    ///
    /// <para><b>No time predicate, deliberately.</b> <c>sample_time</c> is the monitored server's LOCAL wall
    /// clock on the ring-buffer arm and UTC on the Azure SQL DB arm — two frames in one column, pinned in both
    /// directions by <c>CollectorTimestampFrameTests</c>. So <c>sample_time &gt; now() - INTERVAL '...'</c>
    /// compares two different clocks and returns ZERO rows for every server behind the store's, which reads as
    /// "this server has no CPU data" rather than as an error: no exception, no log line, CPU alerting simply
    /// stops. <c>collection_time</c> IS naive UTC and a bound on it would be frame-correct, but it buys nothing
    /// here — ordered append already touches one chunk — and costs two failure modes of its own. It drops a
    /// server that has stopped reporting out of alerting entirely, and a bare <c>now()</c> is a
    /// <c>timestamptz</c> whose comparison against a naive column is re-framed by the STORE session's own
    /// TimeZone (measured: a 1-hour window becomes 4 hours on an <c>America/New_York</c> store, and would
    /// invert east of UTC). An ORDER BY carries no clock frame at all. Internal so the shape and the
    /// same-row-across-offsets behaviour are both pinned by test.</para>
    ///
    /// <para><b>The one-chunk claim holds only for a server with a recent row (#6968).</b> A server whose newest row is old, or that
    /// has none, makes the ordered append visit every chunk between that row and now, and each visited chunk costs a run-time plan
    /// (measured 1,300 buffers for a server five days stale and 4,400 for one with no rows, at 21 daily chunks). So after the first
    /// read of a server the alert pass reads <see cref="LatestCpuSinceSql"/> instead: the same statement bounded below by a
    /// <c>collection_time</c> the previous read returned (<see cref="NewestRowFloor"/>). The bound is a value off the column
    /// itself, so the objections above do not apply: no store clock, no re-framing, and a server that stopped reporting still returns its
    /// last row. This text and <see cref="LatestCpuSinceSql"/> keep the same ORDER BY.</para>
    ///
    /// <para><b>Both stamps, and the UTC twin is the identity where the row has one (#3744; V134, #3653
    /// item 13).</b> Since that rung every row carries the same instant in UTC (<c>sample_time_utc</c>) beside
    /// the local stamp, and the windowed CPU reads prefer it. This read projects both, and
    /// <see cref="ReadLatestCpuAsync"/> hands the gate <c>sample_time_utc ?? sample_time</c> as the CPU alert
    /// gate's OBSERVATION IDENTITY (#3282): the stored UTC instant on every row written since the rung, the
    /// local stamp on a pre-rung row (the twin is NULL there; nothing was backfilled, for the reason V134
    /// gives). #3730 left this read on the local stamp on purpose and wrote the trap down: the gate then
    /// compared identities by <c>&gt;</c>, so a frame that changed once at the upgrade would have read every
    /// first post-rung UTC instant as OLDER than the last local one on every server EAST of UTC and frozen
    /// CPU alerting for one offset's worth of hours, and counted one stale sample as fresh west of it. The same
    /// <c>&gt;</c> was also why the gate went blind for the repeated hour after every autumn fall-back on a
    /// non-UTC server — the local clock runs backwards and every new sample read as stale. #3744 changed the
    /// gate's test to EQUALITY (<c>AlertEngine.ObservePersistenceAsync</c> says why order was the wrong test):
    /// a different instant is a different sample whichever clock stamped it, so the frame switch costs at most
    /// one extra count of one sample per server, once, and the identity can be the honest UTC instant.</para>
    ///
    /// <para><b>The ORDER BY stays on the local stamp.</b> The tiebreak orders rows INSIDE one batch, where
    /// every row shares a frame (a poll writes the twin on every row or on none), so it carries no frame
    /// problem; ordering on the twin, or on a <c>COALESCE</c> of the two, would compare a pre-rung LOCAL stamp
    /// against a post-rung UTC one across batches and, east of UTC, sort a stale pre-rung row as newest for one
    /// offset's worth of hours after the upgrade. What the tiebreak does leave is the one-batch fall-back quirk
    /// <c>TimeHonestyRungTests</c> shows: inside the single poll that straddles the transition the EDT-side
    /// sample sorts as newest by local stamp, a reading stale by one sample, once a year — and with the gate on
    /// equality that costs nothing downstream, because the next batch's identities differ from it. Pinned by
    /// <c>TimeHonestyRungTests</c> and <c>LatestCpuReadShapeTests</c>.</para>
    /// </summary>
    internal const string LatestCpuSql = @"
SELECT sqlserver_cpu_utilization, other_process_cpu_utilization, sample_time, sample_time_utc, collection_time
FROM cpu_utilization_stats
WHERE server_id = $1
ORDER BY collection_time DESC, sample_time DESC
LIMIT 1";

    /// <summary>
    /// #6968: <see cref="LatestCpuSql"/> bounded below by <c>collection_time</c> $2, a value a previous read of the same server
    /// returned (<see cref="NewestRowFloor"/>), never a clock. The bound lets the planner exclude every older chunk, so the read
    /// opens the newest chunk or two instead of every chunk between a stale or empty server's newest row and now. Same ordering,
    /// same row: the newest row is at or after any row already read.
    /// </summary>
    internal const string LatestCpuSinceSql = @"
SELECT sqlserver_cpu_utilization, other_process_cpu_utilization, sample_time, sample_time_utc, collection_time
FROM cpu_utilization_stats
WHERE server_id = $1
AND   collection_time >= $2
ORDER BY collection_time DESC, sample_time DESC
LIMIT 1";

    /// <summary>Where each server's next latest-CPU read starts (#6968).</summary>
    private readonly NewestRowFloor _latestCpuFloor = new();

    /// <summary>
    /// Runs <see cref="LatestCpuSql"/> and shapes it for the snapshot — Lite's overview read
    /// (LocalDataService.Overview.cs:37-51) against the raw PG table, and the
    /// ServerSummaryItem.TotalCpuPercent derivation: total = SQL + other, null when either is
    /// unknown (see <see cref="AlertTotalCpu"/>; Azure SQL DB stores other as 0, SQL Server on Linux stores NULL).
    /// </summary>
    private Task<(double? SqlCpu, double? TotalCpu, DateTime? SampleTime, DateTime? SampleUtcOnly)> ReadLatestCpuAsync(
        int serverId, CancellationToken cancellationToken)
        /* #3854: the seventh read on the alert pass, and the only one of the seven that lives outside the
           self-alert evaluator — routed through the SAME shared seam for the same reason. It runs on
           AlertPassCommandTimeoutSeconds (the comment at its call site says so, and calls it the first store
           read of the pass, so under contention it is the first to fail), and its swallowed failure is
           counted on this same counter under LatestCpuReadName. A retry seam that covered the evaluator's
           six and left this one would leave the pass's FIRST read as its only unretried one. */
        => DarlingAlertReadAdapter.ExecuteWithOneRetryAsync(
            token => ReadLatestCpuCoreAsync(serverId, token),
            serverId.ToString(CultureInfo.InvariantCulture),
            LatestCpuReadName,
            _readFailures,
            Task.Delay,
            cancellationToken);

    /// <summary>
    /// The counter's name for the latest-CPU read, one constant so the retry count and the failure count
    /// cannot spell it two ways (#3854).
    /// </summary>
    internal const string LatestCpuReadName = "latest-CPU read";

    /// <summary>The read itself, byte-identical to what shipped before #3854 routed it through the seam.</summary>
    private async Task<(double? SqlCpu, double? TotalCpu, DateTime? SampleTime, DateTime? SampleUtcOnly)> ReadLatestCpuCoreAsync(int serverId, CancellationToken cancellationToken)
    {
        double? sqlCpu = null;
        double? otherCpu = null;
        DateTime? sampleTime = null;
        DateTime? sampleUtcOnly = null;

        await using var connection = await _postgres!.OpenConnectionAsync(StoreSessionNames.AlertEngine, cancellationToken);
        /* #6968: the shared floor loop remembers where the newest row is; a bounded read that finds nothing means the row the
           bound came from is gone, so it asks again without one (the read that shipped before). */
        await _latestCpuFloor.ReadAsync(serverId, async since =>
        {
            DateTime? newestCollection = null;
            using var command = new NpgsqlCommand(
                since is null ? LatestCpuSql : LatestCpuSinceSql, connection) { CommandTimeout = DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds };
            command.Parameters.AddWithValue(serverId);
            if (since is { } floor)
            {
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = floor });
            }

            using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                sqlCpu = reader.IsDBNull(0) ? null : Convert.ToDouble(reader.GetValue(0), CultureInfo.InvariantCulture);
                otherCpu = reader.IsDBNull(1) ? null : Convert.ToDouble(reader.GetValue(1), CultureInfo.InvariantCulture);
                /* #3282: the sample's own instant, which is the persistence gate's observation identity. #3744:
                   the row's UTC twin (V134's sample_time_utc, ordinal 3) where the store has one, the local stamp
                   (ordinal 2) on a pre-rung row — the same `??` Lite's MainWindow.AlertEngine applies to its
                   overview read's two columns, so both SKUs hand the shared gate the same identity for the same
                   row. Left Kind=Unspecified as both come off `timestamp` columns (the twin is naive UTC by the
                   store-wide convention; the local stamp is the server's wall clock on the ring-buffer arm and UTC
                   on Azure's): the value is only ever compared for EQUALITY against the one this same read stored
                   last sweep, so coercing either to Kind=Utc would buy nothing and, through Npgsql's timestamptz
                   inference on the way back into the store, could shift the persisted copy by the host's offset. */
                var sampleTimeUtc = reader.IsDBNull(3) ? (DateTime?)null : reader.GetDateTime(3);
                var sampleTimeLocal = reader.IsDBNull(2) ? (DateTime?)null : reader.GetDateTime(2);
                sampleTime = sampleTimeUtc ?? sampleTimeLocal;
                /* #5642: only a TRUE UTC instant can give an age; the local fallback above cannot. */
                sampleUtcOnly = sampleTimeUtc;
                newestCollection = reader.GetDateTime(4);
            }

            return newestCollection;
        });

        double? totalCpu = AlertTotalCpu(sqlCpu, otherCpu);
        return (sqlCpu, totalCpu, sampleTime, sampleUtcOnly);
    }

    /// <summary>
    /// The total CPU an alert reads from one sample (#7682): SQL + other-process, null when either is unknown. A NULL
    /// other-process figure (SQL Server on Linux before 2025 CU1 cannot report host CPU) is not zero, so the total is not
    /// known either: the alert card then prints the SQL figure and no "Total CPU" line, and the Total CPU alert mode
    /// falls back to the SQL figure. Lite's <c>LocalDataService.GetRecentCpuSamplesAsync</c> follows the same rule.
    /// </summary>
    internal static double? AlertTotalCpu(double? sqlCpu, double? otherCpu)
        => sqlCpu.HasValue && otherCpu.HasValue ? sqlCpu.Value + otherCpu.Value : null;

    /// <summary>The counter's name for the recent-samples read (#5642), beside <see cref="LatestCpuReadName"/>.</summary>
    internal const string RecentCpuReadName = "recent-CPU read";

    /// <summary>How far back the recent-samples read looks (#5642): the PostgreSQL check's window.</summary>
    internal static readonly TimeSpan RecentCpuLookback = TimeSpan.FromMinutes(15);

    /// <summary>At most this many recent samples (#5642): the PostgreSQL check's batch bound
    /// (<c>DarlingPgCpuUtilizationReader.GateBatchLimit</c>).</summary>
    internal const int RecentCpuSampleLimit = 32;

    /// <summary>
    /// The CPU samples the engine's persistence gate sees one by one (#5642): the newest 32 rows collected in the last
    /// 15 minutes that carry a true <c>sample_time_utc</c>. The window rides <c>collection_time</c> (the reliable
    /// clock, a naive-UTC bound so the store session's TimeZone cannot re-frame it), newest first so the LIMIT keeps the
    /// newest; the read returns them oldest first. A per-server index descent, never <c>DISTINCT ON</c> (measured more
    /// than 30 times slower than the per-server <c>LIMIT 1</c>).
    /// </summary>
    internal const string RecentCpuSamplesSql = @"
SELECT sample_time_utc, sqlserver_cpu_utilization, other_process_cpu_utilization
FROM cpu_utilization_stats
WHERE server_id = $1
  AND collection_time >= $2
  AND sample_time_utc IS NOT NULL
ORDER BY collection_time DESC, sample_time DESC
LIMIT $3";

    internal Task<IReadOnlyList<AlertCpuSample>> ReadRecentCpuSamplesAsync(
        int serverId, DateTime nowUtc, CancellationToken cancellationToken)
        => DarlingAlertReadAdapter.ExecuteWithOneRetryAsync(
            token => ReadRecentCpuSamplesCoreAsync(serverId, nowUtc, token),
            serverId.ToString(CultureInfo.InvariantCulture),
            RecentCpuReadName,
            _readFailures,
            Task.Delay,
            cancellationToken);

    private async Task<IReadOnlyList<AlertCpuSample>> ReadRecentCpuSamplesCoreAsync(
        int serverId, DateTime nowUtc, CancellationToken cancellationToken)
    {
        var samples = new List<AlertCpuSample>();

        await using var connection = await _postgres!.OpenConnectionAsync(StoreSessionNames.AlertEngine, cancellationToken);
        using var command = new NpgsqlCommand(
            RecentCpuSamplesSql, connection) { CommandTimeout = DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds };
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(nowUtc - RecentCpuLookback, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(RecentCpuSampleLimit);

        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var sqlCpu = reader.IsDBNull(1) ? (double?)null : Convert.ToDouble(reader.GetValue(1), CultureInfo.InvariantCulture);
            var otherCpu = reader.IsDBNull(2) ? (double?)null : Convert.ToDouble(reader.GetValue(2), CultureInfo.InvariantCulture);
            double? totalCpu = AlertTotalCpu(sqlCpu, otherCpu);
            samples.Add(new AlertCpuSample(reader.GetDateTime(0), sqlCpu, totalCpu));
        }

        /* Newest first out of the store (so the LIMIT keeps the newest); the engine wants them oldest first. */
        samples.Reverse();
        return samples;
    }
}
