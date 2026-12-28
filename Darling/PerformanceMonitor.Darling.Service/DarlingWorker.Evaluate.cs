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
    /// Assembles the shared alert engine over Darling's implementations: darling.json settings, the Postgres feeds,
    /// Lite-cadence delivery, a live-msdb failed-jobs fetcher, and a resolution hook that logs recovered conditions.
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
                queryStoreWriteFence: _queryStoreWriteFence,
                collectorCadenceMinutes: (serverId, collector) => StoreConfigProvider.ResolveSchedule(collector, serverId, _scheduleOverrides).FrequencyMinutes);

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
    /// Runs the engine for one server from its live or last known runtime (#5642), building this sweep's
    /// <see cref="AlertServerSnapshot"/>. isOnline is always true: its only consumer, the failed-jobs check, returns
    /// empty once the msdb cache is stale.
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
                ServerNameIsShared = ServerNameIsShared(_registryState.Read(), runtime.Config),
                IsPostgreSql = runtime.Target.Engine == CollectorTargetEngine.PostgreSql
            };

            await engine.EvaluateServerAsync(snapshot, cancellationToken);
            sweepReadClock.Restart();

            /* PostgreSQL predictors ride alongside rather than inside the shared engine — see
               IPostgresAlertReadAdapter for why the read contract is separate. Gated on the probed engine,
               so a SQL Server target does not pay for a read it can never satisfy, and Lite never sees any
               of it. Awaited AFTER the shared sweep so an existing SQL Server alert is never delayed by a
               PostgreSQL read. */
            if (snapshot.IsPostgreSql)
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
    /// The collection time of the row a Tier 0 finding was judged on (#5642). Null when the read carried none,
    /// which gives no age line.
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
    /// Runs after a PostgreSQL family's fire (#4795), the twin of <c>AlertEngine.AfterFire</c> (#4752). The cooldown is
    /// stamped before delivery, so when every channel failed (<see cref="FailedSendBackoff.EveryChannelFailed"/>) this
    /// counts it in <c>_pgFailedSends</c> and back-dates the stamp so the next sweep fires after the streak's delay.
    /// <para>Returns true when every channel failed.</para>
    /// </summary>
    private bool AfterPgFire(
        string family, ConcurrentDictionary<string, DateTime> stamps, string key, DateTime now,
        TimeSpan cooldown, AlertDelivery? delivery) =>
        AfterPgFireCore(_pgFailedSends, _logger, family, stamps, key, now, cooldown, delivery);

    /// <summary>
    /// The body of <see cref="AfterPgFire"/> as an internal static method, so <c>Darling.Tests</c> can drive it
    /// without a <see cref="DarlingWorker"/>.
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
    /// The count watermark left by a Deadlocks or Blocking fire whose every channel failed (#4795, #4752): the pre-fire
    /// value, decayed as <see cref="RollingCountAlertGate"/> decays it, so the retry sweep still sees the events.
    /// </summary>
    internal static int PgUnannouncedWatermark(int preFireWatermark, int count) =>
        Math.Min(preFireWatermark, count);

    /// <summary>
    /// Puts a poison wait subject's last-fired-on collection time back to its prior value, or removes it when the
    /// failed fire was the first (#4795). Otherwise the retry sweep reads the collection as already reported.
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
    /// #12103: the pg_cron failed-run read of the PostgreSQL predictor group, failure-isolated like the sequence read.
    /// Returns null without reading when <c>FailedJobEnabled</c> is off. The lookback is <c>FailedJobLookbackMinutes</c>.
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
            /* #12412: the server's own lookback (override, tag, then global), the number get_alert_settings shows for the pg_cron family. */
            var lookbackMinutes = _thresholdOverrides.ResolveWire(
                "failed_job.lookback_minutes", snapshot.ServerKey, null, config.Alerts.FailedJobLookbackMinutes);
            return await adapter.GetCronFailuresAsync(
                runtime.ServerId, Math.Clamp(lookbackMinutes, 1, 1440), cancellationToken);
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
    /// #12052: the sequence headroom read of the PostgreSQL predictor group. A failed or cut-off read records its
    /// elapsed time and returns null, so the other findings still evaluate and deliver.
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
    /// Evaluates the three PostgreSQL Tier 0 outage predictors and delivers whatever fired. Failure-isolated so a broken
    /// read cannot cost a server its CPU or blocking alerts. Gated on the master alerts switch (#3464).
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
    /// True when the connection string's host is an Aurora cluster endpoint (<c>cluster-</c>, <c>cluster-ro-</c> or
    /// <c>cluster-custom-</c>) (#12274). The Aurora probe answers "not Aurora" on any error, so the host decides.
    /// </summary>
    internal static bool PgHostIsRdsClusterEndpoint(string connectionString) =>
        RdsEndpoint.TryParse(new NpgsqlConnectionStringBuilder(connectionString).Host) is { Kind: not RdsEndpointKind.Instance };

    /// <summary>
    /// True when High CPU reads <c>pg_host_stats</c>: a target whose CPU no cloud API gives (#12100, #12274).
    /// </summary>
    internal static bool PgCpuUsesHostStats(CollectorTargetInfo target) =>
        !target.IsAurora && !target.IsAwsRds && PgCpuSource(target) is not (FleetCpuSource.AzureMonitor or FleetCpuSource.GoogleMonitoring);

    /// <summary>
    /// Which source a PostgreSQL target's <c>pg_cpu_utilization</c> rows come from (#12299): Azure Monitor for an Azure
    /// flexible server with a stored resource id, Google Cloud Monitoring for a Google one with a stored resource name (#13213),
    /// Performance Insights otherwise.
    /// </summary>
    internal static FleetCpuSource PgCpuSource(CollectorTargetInfo target) =>
        target.IsAzurePostgres && !string.IsNullOrWhiteSpace(target.AzureResourceId)
            ? FleetCpuSource.AzureMonitor
            : target.IsGooglePostgres && !string.IsNullOrWhiteSpace(target.GoogleResourceName)
            ? FleetCpuSource.GoogleMonitoring
            : FleetCpuSource.PerformanceInsights;

    /// <summary>
    /// The tier a PostgreSQL "High CPU" fire wears (#3653): Critical when <see cref="ServerHealthClassifier.CpuSeverity"/>
    /// bands the reading Critical, Warning otherwise, so a delivered alert is never rendered as nothing.
    /// <para>It is the fleet card's classifier on the card's inputs (#3539), so the alert and the card agree.</para>
    /// </summary>
    internal static AlertSeverityLevel GradePgCpuFire(
        double cpuPercent, double? acuUtilizationPercent, FleetCpuSource source = FleetCpuSource.PerformanceInsights) =>
        ServerHealthClassifier.CpuSeverity(cpuPercent, acuUtilizationPercent, source)
            == HealthSeverity.Critical
            ? AlertSeverityLevel.Critical
            : AlertSeverityLevel.Warning;

    /// <summary>
    /// Postgres High CPU alert (#2719) on <c>pg_cpu_utilization</c>. <see cref="DarlingAlertSettings.CpuAlertMode"/> is not
    /// read: Performance Insights has no total versus sqlserver.exe split.
    /// <para>Thresholds <c>acu_utilization_percent</c>, not <c>cpu_percent</c>, which is of allocated capacity and flaps on
    /// serverless (#3281). A minute with no reading neither breaches nor clears (#3282).</para>
    /// <para>A known provisioned target uses instance CPU (#7082). A failed history read fails the pass.</para>
    /// <para>Metric names are the SQL Server strings, so mute rules match both engines.</para>
    /// </summary>
    private async Task EvaluatePgCpuAsync(
        ServerRuntime runtime, AlertServerSnapshot snapshot, DarlingConfig config, CancellationToken cancellationToken)
    {
        if (_postgres is null || _alertDeliverer is null)
        {
            return;
        }

        var alertSettings = new DarlingAlertSettings(config, _logger);

        /* #12412: the per-server bar, resolved once like the deadlock and blocking passes, so the bar this pass judges on and the bar
           get_alert_settings shows for the server are the same value. */
        var cpuBar = _thresholdOverrides.Resolve(AlertThresholdKey.CpuThresholdPercent, snapshot.ServerKey, null, alertSettings.CpuThresholdPercent);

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
                    capacityPercent, sample.CpuPercent, cpuBar,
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
                    lastCapacityPercent, lastCounted.CpuPercent, cpuBar,
                    knownProvisioned: !lastCapacityPercent.HasValue
                        && lastCounted.CpuPercent >= cpuBar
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
                /* #12274, #13481: a fire of a target known to be provisioned is graded on its own reading, the figure the card bands it on,
                   by the decision the gate made. */
                var grade = GradePgCpuFire(
                    reading.CpuPercent,
                    FleetCpuProvenance.CapacityInputPercent(
                        reading.AcuUtilizationPercent, reading.CpuPercent, cpuSource,
                        knownProvisioned: knownProvisionedMemo == true),
                    cpuSource);

                var delivery = await _alertDeliverer.DeliverAndReportAsync(
                    new AlertOutcome(
                        key,
                        snapshot.ServerName,
                        metricName,
                        $"{(lastCapacityPercent ?? reading.CpuPercent):F0}%",
                        $"{cpuBar}%",
                        Context: AlertSampleAge.Stamp(null, "CPU", reading.SampleTimeUtc, now),
                        /* Both figures, each labelled with what it is a fraction OF — the whole defect
                           #3281 names is a reader taking one for the other. The sustained-for line is
                           #3282's: without it a reader cannot tell this from the single-sample alert that
                           used to arrive here, and "it has been this way for three samples" is most of
                           what makes the message worth acting on. */
                        DetailText: hostCpu
                            ? $"  Host CPU: {reading.CpuPercent:F0}% busy across every processor (system_stats, a short two-sample reading)\n"
                                + $"  Threshold: {cpuBar}%\n"
                                + $"  Sustained: {AlertEngine.CpuBreachSamples} consecutive samples"
                            : cpuSource == FleetCpuSource.AzureMonitor
                            ? AzureMonitorCpuAlertText.Detail(reading.CpuPercent, cpuBar, AlertEngine.CpuBreachSamples)
                            : cpuSource == FleetCpuSource.GoogleMonitoring
                            ? GoogleMonitorCpuAlertText.Detail(reading.CpuPercent, cpuBar, AlertEngine.CpuBreachSamples)
                            : lastCapacityPercent.HasValue
                            ? $"  Capacity: {lastCapacityPercent.Value:F0}% {FleetCpuProvenance.CapacityDenominator}\n"
                                + allocation
                                + $"  Instance CPU: {reading.CpuPercent:F0}% of currently allocated capacity (also at or over the threshold)\n"
                                + $"  Threshold: {cpuBar}% on both\n"
                                + $"  Sustained: {AlertEngine.CpuBreachSamples} consecutive samples"
                            /* #7082: a sample with no capacity figure (a provisioned instance): instance CPU only. */
                            : $"  Instance CPU: {reading.CpuPercent:F0}% of allocated capacity (no capacity figure for this instance)\n"
                                + $"  Threshold: {cpuBar}%\n"
                                + $"  Sustained: {AlertEngine.CpuBreachSamples} consecutive samples",
                        NumericCurrentValue: lastCapacityPercent ?? reading.CpuPercent,
                        NumericThresholdValue: cpuBar,
                        Muted: mute.Muted, Hold: mute.Hold,
                        Severity: grade,
                        ShortMessage: hostCpu
                            ? $"Host CPU at {reading.CpuPercent:F0}% (threshold: {cpuBar}%)"
                            : cpuSource == FleetCpuSource.AzureMonitor
                            ? AzureMonitorCpuAlertText.Short(reading.CpuPercent, cpuBar)
                            : cpuSource == FleetCpuSource.GoogleMonitoring
                            ? GoogleMonitorCpuAlertText.Short(reading.CpuPercent, cpuBar)
                            : lastCapacityPercent.HasValue
                            ? $"Capacity at {lastCapacityPercent.Value:F0}% {FleetCpuProvenance.CapacityDenominator} "
                                + $"(threshold: {cpuBar}%)"
                            : $"Instance CPU at {reading.CpuPercent:F0}% (threshold: {cpuBar}%)"),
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
                        : cpuSource == FleetCpuSource.GoogleMonitoring && lastCounted is not null
                        ? GoogleMonitorCpuAlertText.Resolved(snapshot.ServerName, lastCounted.CpuPercent)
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
    /// Rolling 1-hour Postgres Deadlocks alert (#2711). Metric names are the SQL Server strings, so mute rules match.
    /// The threshold is its own (#3444) as the SQL Server calibration does not travel.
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
            _activePgDeadlockAlert[key] = decision.Active || wasActive;
            if (decision.Active)
            {
                RememberPgReading(_newestPgDeadlockReading, key, rows.Max(r => (DateTime?)r.OccurredAtUtc));
            }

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
                    /* #12626: one event per report, so a rule naming a statement covers all of them or none. */
                    Events = rows.Select(r => new AlertMuteEvent(Queries: new[] { r.VictimStatement })).ToList(),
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
                await ResolvePgWhenRecheckedAsync(
                    _activePgDeadlockAlert, _newestPgDeadlockReading, snapshot, runtime.ServerId, metricName,
                    OpenEngineAlerts.DeadlocksClearedTitle, $"{snapshot.ServerName}: No deadlocks in the last hour",
                    PgDeadlocksCollector.Instance.Name, AlertEngine.RollingCountWindowHours * 60, now, cancellationToken);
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
    /// distinct reports in the hour, for a new unannounced pair, or when the store could not be read. Otherwise hold.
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
    /// Counts this sweep's new reports into the 30-day signature store under their <c>pg:</c> pattern key (#7082) and
    /// answers each report's key plus the pairs new and not yet announced. Counted once per process. Waiting pairs are
    /// saved and restored at start by <see cref="SeedPgDeadlockStateAsync"/> (#7295). A store failure answers
    /// <c>StoreOk = false</c>, which pages.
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
    /// The counting with its state handed in so it runs against a real store. New pairs also go to
    /// <paramref name="noteNewForAgentGate"/> (#6005), or a first-ever pair would look like a repeat to the agent gate.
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
    /// Loads once per server what a restart must not lose (#2716, #7295): the count watermark and unannounced pairs.
    /// Answers the watermark, or null to keep the in-memory one.
    /// <para>A waiting pair needs the gate run from 0, since the saved watermark may already be at this count
    /// (<see cref="PgDeadlockPatterns.RestoredPairKept"/>).</para>
    /// <para>Restored pairs also go to <paramref name="noteNewForAgentGate"/>, or the rescued page opens no
    /// investigation request.</para>
    /// <para>A failed pairs read sets <c>PairsRead</c> false. A failed watermark load throws before restoring, since null
    /// would read as an empty store (#7295). <paramref name="seedWatermarkEmptyAfterFailure"/> caps that retry
    /// (<see cref="SeedLoadCap"/>).</para>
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
    /// The counting that saves the pairs still waiting for a page (#7295). <paramref name="persistUnannounced"/> gets the
    /// whole unannounced set whenever the count changed it (#7188), before the page is decided. It must not throw.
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
    /// each with its report count. Held rows carry it too, for the daily digest. Null when there are no rows.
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
    /// The held Poison Wait Warnings to write a digest row for this sweep (#7082), one per episode with its newest
    /// collection time. A held Warning returns the first sweep it is seen and is marked in <paramref name="episodes"/>.
    /// A subject neither held nor paging ends its episode. A paging one keeps its mark, so a mid-episode dip is no new episode.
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
    /// The tier a PostgreSQL "Blocking Detected" fire wears (#3653): Warning only, stated at the fire site so the persisted
    /// row says what it fired at (#3635).
    /// <para>No Critical tier: the SQL Server band (#3596) counts reports per server-hour, while this counts distinct root
    /// blockers in a once-a-minute sample. <c>PgBlockingCountThreshold</c> is a fire bar, not a tier (#3539, #3601).</para>
    /// </summary>
    internal const AlertSeverityLevel PgBlockingFireSeverity = AlertSeverityLevel.Warning;

    /// <summary>The PostgreSQL blocking alert's three saved rows, loaded together so they share one failed-read count. Returns the
    /// count watermark and keeps the two covered-wait marks.</summary>
    private async Task<int?> LoadPgBlockingSeedAsync(PgAlertStateStore stateStore, string key, string metricName, Stopwatch readClock)
    {
        var count = await stateStore.LoadEdgeTriggerWatermarkAsync(key, metricName);
        readClock.Restart();
        var longWait = await stateStore.LoadEdgeTriggerWatermarkAsync(key, AlertEngine.BlockingLongWaitMetric);
        if (longWait.HasValue)
        {
            _pagedPgBlockingLongWait[key] = longWait.Value;
        }

        readClock.Restart();
        var countWait = await stateStore.LoadEdgeTriggerWatermarkAsync(key, AlertEngine.BlockingCountWaitMetric);
        if (countWait.HasValue)
        {
            _pagedPgBlockingCountWait[key] = countWait.Value;
        }

        return count;
    }

    /// <summary>
    /// Rolling 1-hour Postgres Blocking alert (#2711). Counts DISTINCT root blockers, deduped before the LIMIT so one
    /// persistent blocker cannot crowd out another (#2714). Fires at <see cref="PgBlockingFireSeverity"/> (#3653, #3444).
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
                    () => LoadPgBlockingSeedAsync(stateStore, key, metricName, readClock),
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
            var longWaitMark = _pagedPgBlockingLongWait.TryGetValue(key, out var paged) ? paged : 0;
            var countWaitMark = _pagedPgBlockingCountWait.TryGetValue(key, out var pagedCount) ? pagedCount : 0;
            /* #12630: a root's wait is new only when it started after the newest one of its kind that a page covered. */
            int NewestWaitStamp(long floorMs) => worstPerRoot.Where(r => r.WorstVictimWaitMs >= floorMs)
                .Select(r => BlockingPageRule.LongWaitStamp(r.CapturedAt.AddMilliseconds(-r.WorstVictimWaitMs)))
                .DefaultIfEmpty(0).Max();
            var decision = BlockingPageRule.Evaluate(
                count, threshold, worstWaitMs, waitBarSeconds, watermark, cooldownElapsed, suppressed: false, wasActiveBefore,
                waitBarSeconds > 0 ? NewestWaitStamp(waitBarSeconds * 1000L) : 0, longWaitMark,
                NewestWaitStamp(BlockingPageRule.CountArmWorstWaitFloorMs), countWaitMark);
            _lastAlertedPgBlockingCount[key] = decision.Watermark;
            if (decision.Watermark != watermark)
            {
                await stateStore.SaveEdgeTriggerWatermarkAsync(key, metricName, decision.Watermark);
                readClock.Restart();
            }

            _pagedPgBlockingLongWait[key] = decision.LongWaitMark;
            if (decision.LongWaitMark != longWaitMark)
            {
                await stateStore.SaveEdgeTriggerWatermarkAsync(key, AlertEngine.BlockingLongWaitMetric, decision.LongWaitMark);
                readClock.Restart();
            }

            _pagedPgBlockingCountWait[key] = decision.CountWaitMark;
            if (decision.CountWaitMark != countWaitMark)
            {
                await stateStore.SaveEdgeTriggerWatermarkAsync(key, AlertEngine.BlockingCountWaitMetric, decision.CountWaitMark);
                readClock.Restart();
            }

            var wasActive = wasActiveBefore;
            _activePgBlockingAlert[key] = decision.Active || wasActive;
            if (decision.Active)
            {
                RememberPgReading(_newestPgBlockingReading, key, worstPerRoot.Max(r => (DateTime?)r.CapturedAt));
            }

            if (decision.Fire)
            {
                _lastPgBlockingAlert[key] = now;

                var mute = JudgeMute(new AlertMuteContext
                {
                    ServerName = snapshot.ServerName,
                    ServerId = snapshot.ServerId,
                    MetricName = metricName,
                    Events = worstPerRoot.Select(r => new AlertMuteEvent(
                        r.Databases.Length > 0 ? string.Join(", ", r.Databases) : null,
                        new[] { r.RootQuery, r.WorstVictimQuery })).ToList(), /* #12626 */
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

                    _pagedPgBlockingLongWait[key] = longWaitMark;
                    if (decision.LongWaitMark != longWaitMark)
                    {
                        await stateStore.SaveEdgeTriggerWatermarkAsync(key, AlertEngine.BlockingLongWaitMetric, longWaitMark);
                        readClock.Restart();
                    }

                    _pagedPgBlockingCountWait[key] = countWaitMark;
                    if (decision.CountWaitMark != countWaitMark)
                    {
                        await stateStore.SaveEdgeTriggerWatermarkAsync(key, AlertEngine.BlockingCountWaitMetric, countWaitMark);
                        readClock.Restart();
                    }
                }
            }
            else if (!decision.Active && wasActive)
            {
                await ResolvePgWhenRecheckedAsync(
                    _activePgBlockingAlert, _newestPgBlockingReading, snapshot, runtime.ServerId, metricName,
                    OpenEngineAlerts.BlockingClearedTitle, BlockingPageRule.ClearedMessage(snapshot.ServerName, threshold, waitBarSeconds),
                    PgBlockingCollector.Instance.Name, AlertEngine.RollingCountWindowHours * 60, now, cancellationToken);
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
    /// #7083 part 2: the held Blocking Detected fire of the PostgreSQL path. The root-blocker count reached the bar and no
    /// page is due, so the row goes to the digest. The longest chain is the deepest <c>MaxDepth</c> among the roots.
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
    /// How far back "the most recent capture" may reach before it stops counting as "now" for the Postgres Long-Running
    /// Query alert (#2711). Derived from the fleet's staleness convention (#2794,
    /// <see cref="DarlingPgSessionStatesReader.GetCurrentLongRunningSessionsAsync"/>): a tighter bound never fires on
    /// servers whose sweeps stretch.
    /// </summary>
    private const int PgLongRunningQueryRecencyMinutes = ServerHealthThresholds.CollectionStoppedMinutesDefault;

    /// <summary>Keeps the time of the newest reading an open PostgreSQL alert counted. It never moves back (#13785).</summary>
    private static void RememberPgReading(ConcurrentDictionary<string, DateTime> newestReading, string key, DateTime? readingUtc)
    {
        if (readingUtc is { } reading)
        {
            newestReading.AddOrUpdate(key, reading, (_, known) => reading > known ? reading : known);
        }
    }

    /// <summary>
    /// Ends an open PostgreSQL alert whose read came back clean once <paramref name="collectorName"/> looked again (#13785), or with a reason
    /// <see cref="RunnableQueueEvaluator.StaleIncidentMinutes"/> past <paramref name="reachMinutes"/>, the reach of the alert's read.
    /// The caller leaves the active flag set, so a failed run log read keeps the alert open.
    /// </summary>
    private async Task ResolvePgWhenRecheckedAsync(
        ConcurrentDictionary<string, bool> active, ConcurrentDictionary<string, DateTime> newestReading,
        AlertServerSnapshot snapshot, int serverId, string metricName, string title, string message,
        string collectorName, int reachMinutes, DateTime now, CancellationToken cancellationToken)
    {
        var key = snapshot.ServerKey;
        var notRechecked = false;
        if (newestReading.TryGetValue(key, out var readingUtc)
            && !await CollectorWatchReader.LookedAgainAsync(_postgres!, serverId, collectorName, readingUtc, now, cancellationToken))
        {
            var limitMinutes = reachMinutes + RunnableQueueEvaluator.StaleIncidentMinutes;
            if (now - readingUtc < TimeSpan.FromMinutes(limitMinutes))
            {
                return;
            }

            message = string.Create(CultureInfo.InvariantCulture,
                $"{snapshot.ServerName}: {metricName} alert resolved - no later run of the {collectorName} collector succeeded in {limitMinutes} minutes, so it could not be re-checked");
            notRechecked = true;
        }

        active[key] = false;
        newestReading.TryRemove(key, out _);
        await NotifyPgResolutionAsync(key, snapshot.ServerName, metricName, title, message, notRechecked: notRechecked);
    }

    /// <summary>
    /// The tier a PostgreSQL "Long-Running Query" fire wears (#3653): Warning only, for the reason
    /// <see cref="PgBlockingFireSeverity"/> gives. A duration tier cut from the SQL Server twin's population (permanent
    /// background requests) would grade the background as the emergency.
    /// </summary>
    internal const AlertSeverityLevel PgLongRunningQueryFireSeverity = AlertSeverityLevel.Warning;

    /// <summary>
    /// Live-state Postgres Long-Running Query alert (#2711): the latest <c>pg_session_states</c> capture shows a current
    /// query past <see cref="IAlertEngineSettings.LongRunningQueryThresholdMinutes"/>. Boolean state plus cooldown.
    /// <para>No query text is stored, so the message names pid, database and command tag (#8970).</para>
    /// <para>Noise opt-outs (#3539, #3743) go INTO the read ahead of the row cap, so a permanent ETL worker cannot fill the
    /// page (#3742, #3772). Reported rows keep their <c>command_tag</c>: annotate, never suppress (#3497).</para>
    /// <para>Exclusion receipts render only when the list is set and never decide the fire.</para>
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
            /* #12412: the per-server bar, so the alert judges on the value get_alert_settings shows for this server. */
            var thresholdMinutes = _thresholdOverrides.Resolve(
                AlertThresholdKey.LongRunningQueryThresholdMinutes, snapshot.ServerKey, null, alertSettings.LongRunningQueryThresholdMinutes);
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
            _activePgLongRunningQueryAlert[key] = rows.Count > 0 || wasActive;

            if (rows.Count > 0)
            {
                RememberPgReading(_newestPgLongRunningQueryReading, key, rows[0].NewestSampleUtc);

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
                    for (var i = 0; i < sessions.Count; i++) /* #12626: the mute check needs every session's statement */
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
                    /* #12626: the statement as stored and as the card masks it, so a pattern from either matches. */
                    Events = sessions.Select(x => new AlertMuteEvent(x.DatabaseName,
                        dataDetailMode == McpDataDetail.MaskLiterals && !string.IsNullOrWhiteSpace(x.StatementText)
                            ? new[] { x.StatementText, McpDataDetailMasker.MaskLiterals(x.StatementText) }
                            : new[] { x.StatementText })).ToList(),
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
                await ResolvePgWhenRecheckedAsync(
                    _activePgLongRunningQueryAlert, _newestPgLongRunningQueryReading, snapshot, runtime.ServerId, metricName,
                    "Long-Running Queries Cleared", $"{snapshot.ServerName}: No queries over threshold",
                    PgSessionStatesCollector.Instance.Name, PgLongRunningQueryRecencyMinutes, now, cancellationToken);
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
    /// The dedup key for a PostgreSQL Tier 0 or Poison Wait incident, keyed on the subject (a database, a slot, a wait event).
    /// The server is hashed in: a bare subject gave two servers with a database named <c>app</c> one PagerDuty dedup_key,
    /// so one's Cleared resolved the other's incident. The metric name keeps a slot and a database that share a name apart.
    /// The history cooldown seed reads the same key (<see cref="PgSubjectDedupKey"/>).
    /// </summary>
    internal static AlertIncident BuildPgSubjectIncident(
        string fingerprintServerName, string metricName, string subject, string displayObject) =>
        AlertFingerprint.ForKey(fingerprintServerName, metricName, subject, new[] { displayObject })
        ?? new AlertIncident(subject, new[] { displayObject });

    /// <summary>The dedup key <see cref="BuildPgSubjectIncident"/> fires with, for the cooldown history seed.</summary>
    internal static string PgSubjectDedupKey(string fingerprintServerName, string metricName, string subject) =>
        BuildPgSubjectIncident(fingerprintServerName, metricName, subject, subject).DedupKey;

    /// <summary>
    /// Pure mapping, pulled out of <see cref="EvaluatePgLongRunningQueryAsync"/> for testability. Dedup key is the synthetic
    /// backend id (stable across samples, unlike a reused pid), as in <see cref="BuildPgBlockingIncident"/>.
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
    /// <see cref="PgLongRunningSampleMaxCycles"/> collector cycles and <see cref="PgLongRunningSampleFloorMinutes"/> minutes
    /// (#7086). A row with no capture time is not stale.
    /// </summary>
    internal static bool IsPgLongRunningSampleStale(DateTime? newestSampleUtc, DateTime nowUtc, int collectorIntervalMinutes) =>
        newestSampleUtc is { } sample
        && nowUtc - sample > TimeSpan.FromMinutes(Math.Max(
            (double)PgLongRunningSampleMaxCycles * Math.Max(1, collectorIntervalMinutes), PgLongRunningSampleFloorMinutes));

    /// <summary>
    /// Puts the session items first on the Long-Running Query card with incidents and headline (#10433). Incidents come
    /// only from the shown sessions, so none names an unshown one (#10448). The headline counts all over threshold.
    /// A delivery-filter hold drops that item and recomputes the headline.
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
    /// The card's session items (#8970), laid out like the SQL Server card. Heading says <c>pid</c> (the backend pid).
    /// The statement follows <paramref name="mode"/>: <c>full</c>, masked literals, or omitted for <c>metadataOnly</c>.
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
    /// The Long-Running Query card's exclusion receipts (#3743, #3742): the pattern item when the knob is set, and the
    /// excluded-databases item when <c>excludedDatabases</c> is set, even at 0. Counts are taken ahead of the cap.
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
    /// The one history read a High CPU pass makes for the provisioned-instance signal (#7082), before the loop: null with
    /// no read when every sample carries a capacity figure, otherwise the answer of
    /// <paramref name="isKnownProvisionedAsync"/>. A read that throws fails the pass before any sample moves the gate.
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
    /// What one stored sample contributes to the High CPU persistence gate (#7082): true is a breach, false a clear, null
    /// leaves the minute out. A minute with no capacity figure is left out unless <paramref name="knownProvisioned"/>,
    /// since on serverless it is instance CPU as percent of a moving allocation (#3281).
    /// </summary>
    internal static bool? PgCpuGateInput(
        double? capacityPercent, double instanceCpuPercent, int thresholdPercent, bool knownProvisioned) =>
        !capacityPercent.HasValue && !knownProvisioned
            ? null
            : PgCpuSampleBreaches(capacityPercent, instanceCpuPercent, thresholdPercent, knownProvisioned);

    /// <summary>
    /// The High CPU breach test for one PostgreSQL sample (#7082): capacity use AND instance CPU both at or over the bar.
    /// With no capacity figure it breaches on instance CPU alone only when <paramref name="knownProvisioned"/>
    /// (<see cref="DarlingPgCpuUtilizationReader.IsKnownProvisionedAsync"/>).
    /// </summary>
    internal static bool PgCpuSampleBreaches(
        double? capacityPercent, double instanceCpuPercent, int thresholdPercent, bool knownProvisioned = false) =>
        instanceCpuPercent >= thresholdPercent
        && (capacityPercent.HasValue ? capacityPercent.Value >= thresholdPercent : knownProvisioned);

    /// <summary>
    /// Postgres Poison Wait analogue (#2711): the IPC BtreePage/BufferIo pair averaging
    /// <see cref="PostgresAlertEvaluator.PoisonWaitWarningAvgWaiters"/> stuck backends over the window.
    /// <para><c>PoisonWaitThresholdMs</c> is not reused: these events are too short per wait for an avg-ms bar to
    /// see (#3444).</para>
    /// <para>Cooldown, active flag and the #2704 unrefreshed-row guard are per server|metric|subject (#1140). The cooldown
    /// seeds from history once per key (#2716) and floors the collection-time guard, so a restart cannot re-fire.</para>
    /// <para>Non-Aurora targets return no rows.</para>
    /// <para>Cleared needs an OBSERVED window (#3653, #3593, #3537): the collector skips zero-delta events (#2694), so no
    /// row can mean a dead collector. An unobserved window holds every flag (#3282).</para>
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
                        Hold: mute.Hold)
                    {
                        Subject = finding.Subject,
                    },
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
                    $"{snapshot.ServerName}: {subject} accumulated wait back below threshold",
                    subject);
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
    /// Writes a Postgres Deadlocks/Blocking resolution as <see cref="BuildAlertEngine"/>'s <c>resolutionCallback</c> does for
    /// the SQL Server families: a log line via <see cref="AlertFiringLog.Resolved"/> and a history row via
    /// <see cref="DarlingSelfAlertEvaluator.BuildResolutionRecord"/> (#5825). Best-effort: a history-write failure must not
    /// look like the alert itself failed.
    /// </summary>
    private async Task NotifyPgResolutionAsync(
        string serverKey, string serverName, string metricName, string title, string message, string? subject = null,
        bool notRechecked = false)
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
            var resolution = new AlertResolution(serverKey, serverName, metricName, title, message, subject, notRechecked);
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
    internal sealed record PgStandingRead(PostgresReadStatus Status, DateTime? NewestSampleUtc, IReadOnlyList<PostgresAlertEvaluator.Finding> Findings)
    {
        /// <summary>#12875: why this server no longer raises the family's alerts. Set, it closes every standing subject and resets the gate.</summary>
        public string? ReleasedBecause { get; init; }
    }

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
    /// #12287: runs the persistence gate over one answered read of a standing-alert family and returns the subjects whose
    /// incident is open after it. A breaching subject advances toward <paramref name="breachSamples"/>, a non-breaching one
    /// toward <paramref name="clearSamples"/>, and an open subject stays open through the clear streak. The streak moves
    /// once per collection. A subject with no streak and no open incident is dropped.
    /// </summary>
    internal static HashSet<string> PgGateObserve(
        ConcurrentDictionary<string, (PersistenceState State, DateTime? LastSampleUtc)> gateState, string prefix, DateTime? sampleUtc,
        IReadOnlySet<string> breachingSubjects, int breachSamples, int clearSamples, Func<string, DateTime?>? sampleOf = null)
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
            /* #12844: a subject read from an older run than the family's newest advances on its own run's time. */
            var at = sampleOf?.Invoke(subject) ?? sampleUtc;
            if (at is null || last != at)
            {
                state = AlertPersistenceGate.Evaluate(state, breachingSubjects.Contains(subject), breachSamples, clearSamples).State;
                last = at ?? last;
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

        PostgresReplicationLagRead? lag = null;
        await EvaluatePgStandingFamilyAsync(
            runtime, snapshot, PostgresAlertEvaluator.ReplicationLagMetric, PostgresAlertEvaluator.ReplicationLagClearedTitle,
            "PostgreSQL replication lag alert read",
            standby => $"{snapshot.ServerName}: {standby} is no longer behind on both WAL bytes and replay age, or is no longer connected",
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

                lag = read;
                return new PgStandingRead(read.Status, read.NewestSampleUtc, PostgresAlertEvaluator.EvaluateReplicationLag(read));
            },
            cancellationToken,
            (PostgresAlertEvaluator.ReplicationLagBreachSamples, PostgresAlertEvaluator.ReplicationLagClearSamples),
            standby => lag?.SampleOf(standby));

        /* #12875: only a server with Patroni addresses is read, once per sweep, and both families judge that one answer. */
        if (!string.IsNullOrWhiteSpace(runtime.Target.PatroniUrls))
        {
            Task<PostgresPatroniRead>? patroni = null;
            Task<PostgresPatroniRead> ReadPatroniAsync() => patroni ??= adapter.GetPatroniAsync(
                runtime.ServerId,
                id => CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(
                    StoreConfigProvider.ResolveSchedule("pg_patroni_cluster", id, _scheduleOverrides).FrequencyMinutes),
                cancellationToken);
            static string? Released(PostgresPatroniRead read) =>
                read.RaisedElsewhere ? "another registered server raises this cluster's alerts now" : null;

            await EvaluatePgStandingFamilyAsync(
                runtime, snapshot, PostgresAlertEvaluator.PatroniNoLeaderMetric, PostgresAlertEvaluator.PatroniNoLeaderClearedTitle,
                "PostgreSQL cluster no leader alert read",
                scope => $"{snapshot.ServerName}: cluster {scope} has a leader again",
                async () =>
                {
                    var read = await ReadPatroniAsync();
                    return new PgStandingRead(read.Status, read.NewestSampleUtc, PostgresAlertEvaluator.EvaluatePatroniNoLeader(read)) { ReleasedBecause = Released(read) };
                },
                cancellationToken,
                (PostgresAlertEvaluator.PatroniNoLeaderBreachSamples, PostgresAlertEvaluator.PatroniClearSamples));

            await EvaluatePgStandingFamilyAsync(
                runtime, snapshot, PostgresAlertEvaluator.PatroniMemberDownMetric, PostgresAlertEvaluator.PatroniMemberDownClearedTitle,
                "PostgreSQL cluster member down alert read",
                member => $"{snapshot.ServerName}: {member} is running again or is no longer listed",
                async () =>
                {
                    var read = await ReadPatroniAsync();
                    return new PgStandingRead(read.Status, read.NewestSampleUtc, PostgresAlertEvaluator.EvaluatePatroniMemberDown(read)) { ReleasedBecause = Released(read) };
                },
                cancellationToken,
                (PostgresAlertEvaluator.PatroniMemberDownBreachSamples, PostgresAlertEvaluator.PatroniClearSamples));
        }
        else
        {
            const string removed = "this server has no Patroni address now";
            await ReleasePgStandingFamilyAsync(snapshot, PostgresAlertEvaluator.PatroniNoLeaderMetric, PostgresAlertEvaluator.PatroniNoLeaderClearedTitle, removed);
            await ReleasePgStandingFamilyAsync(snapshot, PostgresAlertEvaluator.PatroniMemberDownMetric, PostgresAlertEvaluator.PatroniMemberDownClearedTitle, removed);
        }

        /* #12844: only a server with PgBouncer addresses is read. */
        if (!string.IsNullOrWhiteSpace(runtime.Target.PgBouncerAddresses))
        {
            PostgresPgBouncerRead? pools = null;
            await EvaluatePgStandingFamilyAsync(
                runtime, snapshot, PostgresAlertEvaluator.PgBouncerWaitingMetric, PostgresAlertEvaluator.PgBouncerWaitingClearedTitle,
                "PgBouncer clients waiting alert read",
                pool => $"{snapshot.ServerName}: {pool}: no client is waiting, or the pool is no longer read",
                async () =>
                {
                    pools = await adapter.GetPgBouncerPoolsAsync(
                        runtime.ServerId,
                        CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(
                            StoreConfigProvider.ResolveSchedule("pg_pgbouncer_pools", runtime.ServerId, _scheduleOverrides).FrequencyMinutes),
                        runtime.Target.PgBouncerAddresses.Contains(','),
                        cancellationToken);
                    return new PgStandingRead(pools.Status, pools.NewestSampleUtc, PostgresAlertEvaluator.EvaluatePgBouncerWaiting(pools));
                },
                cancellationToken,
                (PostgresAlertEvaluator.PgBouncerBreachSamples, PostgresAlertEvaluator.PgBouncerClearSamples),
                subject => pools?.SampleOf(subject));
        }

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

            PostgresStorageRead? storage = null;
            await EvaluatePgStandingFamilyAsync(
                runtime, snapshot, PostgresAlertEvaluator.StorageLowMetric, PostgresAlertEvaluator.StorageLowClearedTitle,
                "PostgreSQL low storage alert read",
                volume => $"{snapshot.ServerName}: {volume} is back above the Low Disk bars",
                async () =>
                {
                    var read = storage = await adapter.GetStorageAsync(runtime.ServerId, cancellationToken);
                    return new PgStandingRead(read.Status, read.NewestSampleUtc, PostgresAlertEvaluator.EvaluateStorage(read, bars));
                },
                cancellationToken,
                (PostgresAlertEvaluator.StorageBreachSamples, PostgresAlertEvaluator.StorageClearSamples),
                volume => storage?.SampleOf(volume));
        }
    }

    /// <summary>#12875: closes a family this server no longer raises: its gate is reset and each standing subject gets its cleared notice.</summary>
    private async Task ReleasePgStandingFamilyAsync(AlertServerSnapshot snapshot, string metricName, string clearedTitle, string because)
    {
        var prefix = string.Create(CultureInfo.InvariantCulture, $"{snapshot.ServerKey}|{metricName}|");
        foreach (var key in _pgStandingGate.Keys.Where(k => k.StartsWith(prefix, StringComparison.Ordinal)))
        {
            _pgStandingGate.TryRemove(key, out _);
        }

        foreach (var key in _pgStandingSubjects.Keys.Where(k => k.StartsWith(prefix, StringComparison.Ordinal)))
        {
            _pgStandingSubjects.TryRemove(key, out _);
            await NotifyPgResolutionAsync(
                snapshot.ServerKey, snapshot.ServerName, metricName, clearedTitle, $"{snapshot.ServerName}: {key[prefix.Length..]} is closed here, {because}",
                key[prefix.Length..]);
        }
    }

    /// <summary>
    /// #12274: one standing-alert family. An answered read fires each finding (a cooldown per subject and severity) and
    /// sends a cleared notice for each standing subject the read omits. A read with no sample does neither
    /// (<see cref="PgStandingToClear"/>). The standing set is in memory, so a condition that cleared during a restart
    /// sends no notice.
    /// </summary>
    private async Task EvaluatePgStandingFamilyAsync(
        ServerRuntime runtime, AlertServerSnapshot snapshot, string metricName, string clearedTitle, string alertReadName,
        Func<string, string> clearedMessage, Func<Task<PgStandingRead>> read, CancellationToken cancellationToken,
        (int BreachSamples, int ClearSamples)? gate = null, Func<string, DateTime?>? sampleOf = null)
    {
        var readClock = Stopwatch.StartNew();
        try
        {
            var result = await read();
            readClock.Restart();
            if (result.ReleasedBecause is { } because)
            {
                await ReleasePgStandingFamilyAsync(snapshot, metricName, clearedTitle, because);
                readClock.Restart();
                return;
            }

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
                    firing, persistence.BreachSamples, persistence.ClearSamples, sampleOf);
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
                await NotifyPgResolutionAsync(snapshot.ServerKey, snapshot.ServerName, metricName, clearedTitle, clearedMessage(subject),
                    subject);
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
                            "collection", sampleOf?.Invoke(finding.Subject) ?? result.NewestSampleUtc, now),
                        DetailText: null,
                        finding.NumericCurrentValue,
                        finding.NumericThresholdValue,
                        Muted: mute.Muted,
                        Severity: finding.Severity,
                        ShortMessage: finding.ShortMessage,
                        Hold: mute.Hold)
                    {
                        Subject = finding.Subject,
                    },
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

    /// <summary>#9501: the first and latest sample of the capacity-at-ceiling run being held, for the alert's detail.
    /// <paramref name="StartedInThisProcess"/> is false after a restart mid-run, since the saved record holds only a count,
    /// and the detail then says "since at least" for <paramref name="Start"/>.</summary>
    internal sealed record PgCapacityRun(
        DarlingPgCpuUtilizationReader.CpuSample Start, DarlingPgCpuUtilizationReader.CpuSample Latest, bool StartedInThisProcess);

    /// <summary>
    /// "Capacity at ceiling" alert (#9501): serverless PostgreSQL with capacity at the bar while instance CPU is under it.
    /// Serverless v2 also scales on memory, so only a held ceiling is pressure.
    /// <para>Own gate, record and cooldown under <see cref="AlertEngine.PgCapacityCeilingMetric"/>. A sample with both at
    /// the bar belongs to High CPU, and one with no capacity figure neither counts nor clears.</para>
    /// <para>Opening also needs free plus cached memory under half its starting figure (#10160,
    /// <see cref="PgCapacityMemoryEvidence"/>). With no memory figure the held samples alone open it.</para>
    /// </summary>
    private async Task EvaluatePgCapacityCeilingAsync(
        ServerRuntime runtime, AlertServerSnapshot snapshot, DarlingConfig config, CancellationToken cancellationToken)
    {
        if (_postgres is null || _alertDeliverer is null)
        {
            return;
        }

        var alertSettings = new DarlingAlertSettings(config, _logger);

        /* #12412: the per-server bar, resolved once like the deadlock and blocking passes, so the bar this pass judges on and the bar
           get_alert_settings shows for the server are the same value. */
        var cpuBar = _thresholdOverrides.Resolve(AlertThresholdKey.CpuThresholdPercent, snapshot.ServerKey, null, alertSettings.CpuThresholdPercent);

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

                var held = PgCapacityCeilingBreaches(capacityPercent, sample.CpuPercent, cpuBar);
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
                && PgCapacityCeilingBreaches(lastCapacityPercent, lastCounted.CpuPercent, cpuBar);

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
                        $"{cpuBar}%",
                        Context: AlertSampleAge.Stamp(null, "CPU", reading.SampleTimeUtc, now),
                        DetailText: BuildPgCapacityCeilingDetail(
                            heldRun, capacity, cpuBar, AlertEngine.PgCapacityCeilingSamples),
                        NumericCurrentValue: capacity,
                        NumericThresholdValue: cpuBar,
                        Muted: mute.Muted, Hold: mute.Hold,
                        Severity: AlertSeverityLevel.Warning,
                        ShortMessage:
                            $"Capacity held at {capacity:F0}% {FleetCpuProvenance.CapacityDenominator} with instance CPU at "
                            + $"{reading.CpuPercent:F0}% (threshold: {cpuBar}%)"),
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

    /// <summary>The detail text of a "Capacity at ceiling" alert (#9501): capacity, the ACU pair and instance CPU of the latest
    /// sample, then free plus cached memory at the run's start and end. A line shows only when its figures were sampled.
    /// "Free plus cached" is <c>memory_free_bytes</c> plus <c>memory_cached_bytes</c>, not the CloudWatch FreeableMemory metric.</summary>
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
    /// Pure mapping, pulled out of <see cref="EvaluatePgDeadlocksAsync"/> for testability. One <see cref="AlertIncident"/> per
    /// distinct deadlock (rows are deduplicated by <c>deadlock_hash</c>, see <see cref="DarlingPgDeadlockReader.GetDeadlocksAsync"/>),
    /// falling back to pid plus participant count when the victim's statement text was not resolvable.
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
    /// Worst sample first per root blocker for <see cref="EvaluatePgBlockingAsync"/> (#2714). The reader usually returns
    /// one row per root, so dedup is a safety net, but the raw reader could be wired back.
    /// <para><c>RootBackendId == 0</c> is the vanished-blocker sentinel (<c>coalesce(blocker.backend_id, 0)</c>), so
    /// grouping on it would merge unrelated roots, and never deduping it re-fires (#1091, #2704, #2708). <c>RootPid</c> is
    /// its identity (<see cref="BuildPgBlockingIncident"/>).</para>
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
    /// Pure mapping, pulled out of <see cref="EvaluatePgBlockingAsync"/> for testability. The dedup key is the root's synthetic
    /// backend identity (stable across samples, unlike a reused pid), not the pid alone.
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
                (row.RootPid == 0 ? "prepared transaction (see pg_prepared_xacts)" : $"root pid {row.RootPid}")
                    + $" blocking {row.TotalVictims} {(row.TotalVictims == 1 ? "session" : "sessions")}"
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
    /// PostgreSQL "Blocking Detected" context (#7083): one item per root (first ten, then "+N more"). <c>Incidents</c>
    /// holds the shown roots only, since cooldown and delivery filter key on them (#10448). Headings count every root.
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
    /// Newest collected CPU sample for one server, which gates CPU alerting. $1 server_id.
    /// <para>Ordered on <c>collection_time</c>, the partition column, so ordered ChunkAppend stops at the first row.</para>
    /// <para>The <c>sample_time</c> tiebreak matters: one poll writes up to 60 samples under one <c>collection_time</c>.</para>
    /// <para>No time predicate: <c>sample_time</c> is server LOCAL time on the ring-buffer arm and UTC on Azure SQL DB, so
    /// a window returns nothing for servers behind the store's clock.</para>
    /// <para>A stale server visits every chunk (#6968), so later passes use <see cref="LatestCpuSinceSql"/>.</para>
    /// <para>The gate compares <c>sample_time_utc ?? sample_time</c> by EQUALITY, not order, which freezes alerting east of
    /// UTC and after fall-back (#3282, #3730, #3744). ORDER BY stays local so mixed stamp kinds are not compared.</para>
    /// </summary>
    internal const string LatestCpuSql = @"
SELECT sqlserver_cpu_utilization, other_process_cpu_utilization, sample_time, sample_time_utc, collection_time
FROM cpu_utilization_stats
WHERE server_id = $1
ORDER BY collection_time DESC, sample_time DESC
LIMIT 1";

    /// <summary>
    /// #6968: <see cref="LatestCpuSql"/> bounded below by <c>collection_time</c> $2, a value a previous read of the same
    /// server returned (<see cref="NewestRowFloor"/>), never a clock, so the planner excludes older chunks. Same ordering
    /// and row.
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
    /// Runs <see cref="LatestCpuSql"/> and shapes it for the snapshot, as Lite's overview read does
    /// (LocalDataService.Overview.cs:37-51): total = SQL + other, null when either is unknown (<see cref="AlertTotalCpu"/>).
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
    /// other-process figure (SQL Server on Linux before 2025 CU1) is not zero, so the card prints the SQL figure with no
    /// "Total CPU" line and the Total CPU mode falls back to it, as Lite's <c>LocalDataService.GetRecentCpuSamplesAsync</c> does.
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
    /// The CPU samples the engine's persistence gate sees one by one (#5642), from rows that carry a true
    /// <c>sample_time_utc</c>. The window rides <c>collection_time</c> (a naive-UTC bound the store session's TimeZone cannot
    /// re-frame), newest first so the LIMIT keeps the newest, returned oldest first. A per-server index descent, never
    /// <c>DISTINCT ON</c> (over 30 times slower than <c>LIMIT 1</c>).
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
