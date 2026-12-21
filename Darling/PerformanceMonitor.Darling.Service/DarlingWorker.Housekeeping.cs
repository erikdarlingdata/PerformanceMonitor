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
    /// <summary>
    /// Gathers the store disk-pressure sample for the fleet-level evaluator. Store size is context only, read from the hourly
    /// self-metrics series (#3199). Free and total space come from the volume of the MANAGED data directory
    /// (<see cref="ReadStoreVolumeSpace"/>). In bring-your-own mode the store may be a remote Postgres whose disk the service
    /// cannot see, so they stay null and the evaluator no-ops. A bad sample logs at Debug and skips this tick.
    /// </summary>
    private async Task EvaluateStoreDiskPressureAsync(DarlingConfig config, CancellationToken cancellationToken)
    {
        var (storeSizeBytes, storeSizeEstimated) = await ReadStoreSizeBytesAsync(cancellationToken);

        var (freeBytes, totalBytes) = TryReadStoreVolumeSpace(config);

        /* EvaluateDiskPressureAsync (not ApplyDiskPressureAsync) so a throwing seam — e.g. a mute rule's
           Matches() in the pre-deliver mute check — is isolated inside the evaluator, exactly like the
           per-server EvaluateStoreAlertsAsync. This sweep-loop body has no catch-all of its own, so an
           un-isolated throw here would stop collection for the whole fleet. */
        await _selfAlerts!.EvaluateDiskPressureAsync(freeBytes, totalBytes, storeSizeBytes, cancellationToken, storeSizeEstimated);
    }

    /// <summary>The store volume's free and total bytes, or null for both when the service cannot see them (a remote store, or an unreadable
    /// drive). Best-effort: an unreadable drive just means no disk signal this tick.</summary>
    private (long? FreeBytes, long? TotalBytes) TryReadStoreVolumeSpace(DarlingConfig config)
    {
        if (config.Postgres.Managed && OperatingSystem.IsWindows())
        {
            try
            {
                var dataDirectory = DarlingManagedPostgres.ResolveDataDirectory(config.Postgres);
                var (free, total) = ReadStoreVolumeSpace(dataDirectory);
                return (free, total);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                /* NOT counted by #3013's swallowed-read counter: a local filesystem read, not a store read. #3013's
                   mechanism is store latency crossing the alert pass's deadline, which has no bearing on a volume read. */
                _logger.LogDebug("Store volume check: could not read the store volume free space: {Message}", ex.Message);
            }
        }

        return (null, null);
    }

    private long? TryReadStoreFreeBytes(DarlingConfig config) => TryReadStoreVolumeSpace(config).FreeBytes;

    /// <summary>
    /// The free and total bytes of the volume that holds the store's data directory, for the disk-pressure alert. Asked for the
    /// data directory's own volume, not its drive letter: a directory on a volume mounted at a folder is on a different volume
    /// from its drive root. The free figure is what is available to the service account (as the store upgrade and WAL sizing
    /// use), so a quota counts. A failed read throws, and <see cref="EvaluateStoreDiskPressureAsync"/> turns that into no signal
    /// this tick. <paramref name="readVolumeSpace"/> replaces the read for tests.
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal static (long FreeBytes, long TotalBytes) ReadStoreVolumeSpace(
        string dataDirectory, Func<string, (long AvailableFreeBytes, long TotalBytes)>? readVolumeSpace = null)
        => (readVolumeSpace ?? DarlingStoreUpgrade.ReadVolumeSpace)(dataDirectory);

    /// <summary>
    /// #4215: builds the <see cref="DarlingSelfAlertEvaluator.StoreSettingsReport"/> and hands it to
    /// <see cref="DarlingSelfAlertEvaluator.EvaluateStoreSettingsAsync"/>. <paramref name="managedConfWriteResult"/> and
    /// <paramref name="managedUsedLastGoodConf"/> are this start's own facts. The rejected-value list is the one store read,
    /// isolated in <see cref="ReadRejectedManagedConfSettingNamesAsync"/> so a throw degrades to <c>null</c> (unknown): a
    /// rejected-value row is one of the alert's three conditions, so "empty" and "unknown" cannot share a representation.
    /// </summary>
    private async Task EvaluateStoreSettingsAsync(
        DarlingConfig config, ManagedConfWriteResult? managedConfWriteResult, bool managedUsedLastGoodConf,
        ManagedConfMigrationOutcome? managedConfVerification,
        CancellationToken cancellationToken)
    {
        var isManagedStore = config.Postgres.Managed && OperatingSystem.IsWindows();
        IReadOnlyList<string>? rejectedSettingNames = isManagedStore
            ? await ReadRejectedManagedConfSettingNamesAsync(cancellationToken)
            : [];

        var report = new DarlingSelfAlertEvaluator.StoreSettingsReport(
            isManagedStore, managedUsedLastGoodConf, managedConfWriteResult?.HandEdited ?? false, rejectedSettingNames,
            managedConfVerification);

        /* EvaluateStoreSettingsAsync (not ApplyStoreSettingsAsync) so a throwing seam — the shared mute check —
           is isolated inside the evaluator, exactly like the disk-pressure call just above. */
        await _selfAlerts!.EvaluateStoreSettingsAsync(report, cancellationToken);
    }

    /// <summary>Every setting name <c>collect.managed_conf_verdicts</c> (V146) currently holds as
    /// <see cref="HostSettingVerdict.RejectedValue"/>. Returns <c>null</c> (unknown), not an empty list, on a failed read, and
    /// the failure is counted on #3013's swallowed-read counter: a <c>RejectedValue</c> row is judgeable evidence, unlike the
    /// context-only <see cref="ReadStoreSizeBytesAsync"/>.</summary>
    private async Task<IReadOnlyList<string>?> ReadRejectedManagedConfSettingNamesAsync(CancellationToken cancellationToken)
    {
        var readClock = Stopwatch.StartNew();
        try
        {
            await using var connection = await _postgres!.OpenConnectionAsync(StoreSessionNames.StoreSettings, cancellationToken);
            readClock.Restart();
            var stored = await DarlingStoreHostProfile.ReadStoredManagedConfVerdictsAsync(connection, cancellationToken);
            return stored
                .Where(static row => row.Verdict == HostSettingVerdict.RejectedValue)
                .Select(static row => row.SettingName)
                .ToArray();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning(
                "Store settings self-alert: could not read stored managed-conf verdicts after {ElapsedMs} ms — "
                + "the rejected-settings condition stays unresolved this tick: {Message}",
                readClock.ElapsedMilliseconds, ex.Message);
            _readFailures.RecordReadFailure(null, "store settings self-alert (managed-conf verdicts)", readClock.ElapsedMilliseconds);
            return null;
        }
    }

    /// <summary>
    /// #3304: the fleet-level custom-alert-rule integrity check. Has the <see cref="CustomAlertEvaluator"/> re-parse the enabled
    /// rules against the live catalog (the monitored (server_id, storage name) set feeds the 0-server-scope case, including #3350
    /// tag scope), then hands the report to <see cref="DarlingSelfAlertEvaluator.EvaluateCustomRuleHealthAsync"/>, which raises
    /// ONE aggregated self-health alert. A load error returns null and this method HOLDS the standing alert rather than
    /// resolving it. Only called when both evaluators are non-null.
    /// </summary>
    private async Task EvaluateCustomAlertRuleHealthAsync(IReadOnlyList<ServerLoopState> servers, CancellationToken cancellationToken)
    {
        // #3350: (server_id, storage name) pairs so the tag-scope 0-server case can be resolved by id (the tag
        // membership is keyed on server_id) while the 'servers' scope still matches on the storage name.
        var monitoredServers = servers
            .Where(s => !s.Retired)
            .Select(s => (s.Config.ServerId, s.Config.StorageName))
            .ToList();

        var report = await _customAlertEvaluator!.BuildHealthReportAsync(monitoredServers, cancellationToken);

        // Null = the rule load failed this tick; HOLD the standing alert (never resolve on uncertainty).
        if (report is not null)
        {
            await _selfAlerts!.EvaluateCustomRuleHealthAsync(report, cancellationToken);
        }
    }

    /// <summary>
    /// #5654: reads the count of external alert rows the drain gave up on in the last
    /// <see cref="DarlingSelfAlertEvaluator.ExternalAlertsWindow"/> and hands it to
    /// <see cref="DarlingSelfAlertEvaluator.EvaluateExternalAlertsAsync"/>. A failed read is counted on #3013's swallowed-read
    /// counter and sends no report, so the standing alert is held, never resolved on uncertainty.
    /// </summary>
    private async Task EvaluateExternalAlertsAsync(ExternalAlertStore store, CancellationToken cancellationToken)
    {
        IReadOnlyList<ExternalAlertUndeliveredCount> counts;
        var readClock = Stopwatch.StartNew();
        try
        {
            counts = await store.CountUndeliveredAsync(DarlingSelfAlertEvaluator.ExternalAlertsWindow, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning(
                "External alert self-alert: could not count undelivered rows after {ElapsedMs} ms - the standing alert is held this tick: {Message}",
                readClock.ElapsedMilliseconds, ex.Message);
            _readFailures.RecordReadFailure(null, "external alert self-alert (undelivered count)", readClock.ElapsedMilliseconds);
            return;
        }

        await _selfAlerts!.EvaluateExternalAlertsAsync(new DarlingSelfAlertEvaluator.ExternalAlertsReport(counts), cancellationToken);
    }

    /// <summary>
    /// #3305: the fleet-level custom-alert-state reconcile. Force-resolves and cleans the persisted state of DISABLED rules
    /// (whose open incidents the enabled-only sweep would orphan) and of servers that have left a rule's scope. Deleted rules
    /// are handled on the delete path. A server absent from the fleet map has left monitoring. Only called when the
    /// custom-alert evaluator is non-null.
    /// </summary>
    private async Task ReconcileCustomAlertStateAsync(IReadOnlyList<ServerLoopState> servers, CancellationToken cancellationToken)
    {
        var monitored = servers
            .Where(s => !s.Retired)
            .ToDictionary(s => s.Config.ServerId, s => (s.Config.StorageName, s.Config.DisplayName));

        await _customAlertEvaluator!.ReconcileStateAsync(monitored, cancellationToken);
    }

    /// <summary>
    /// The store database's on-disk size in bytes, context for the disk-pressure alert text, read from the whole-store row the
    /// hourly self-metrics sweep records (<see cref="StoreSelfMetrics.LatestStoreSizeWithTimeSql"/>). #6245: <c>size_estimated</c>
    /// comes back in the same statement so the text can say when the figure is the hourly catalog estimate. Failure-isolated to
    /// null (Debug).
    /// <para>Not <c>pg_database_size_stats</c> (#3199): this runs inline on the collection loop's serial thread under
    /// <see cref="ServiceCommandDeadlines.SerialLoopSeconds"/>, and that call scaled with the store (3,177 ms on a 225 GiB store
    /// against 6.2 ms on a 4.05 GB fixture, 64% of the 5 s bound). Cancels showed only 2% of the cost: the other 98% ran about
    /// 2.5 s each under the deadline and left no trace, about 11.9 minutes a day of loop time. That stall delays the next tick's
    /// launches but consumes no <see cref="SweepWatchdogSeconds"/> budget.</para>
    /// <para>The walk is relocated, not eliminated: <see cref="StoreSelfMetrics.StoreInsertSql"/> still runs
    /// <c>pg_database_size_stats</c> hourly under <see cref="StoreSelfMetrics.SweepTimeoutSeconds"/> (300 s, sized by #2317).
    /// About 312 executions a day become 24.</para>
    /// </summary>
    internal async Task<(long? Bytes, bool Estimated)> ReadStoreSizeBytesAsync(CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = await _postgres!.OpenConnectionAsync(StoreSessionNames.StoreSize, cancellationToken);
            using var command = new NpgsqlCommand(StoreSelfMetrics.LatestStoreSizeWithTimeSql, connection) { CommandTimeout = ServiceCommandDeadlines.SerialLoopSeconds };
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken) || reader.IsDBNull(0))
            {
                return (null, false);
            }

            /* size_estimated is NULL on a row from before the column: that figure is not marked, so it reads as exact. */
            return (reader.GetInt64(0), !reader.IsDBNull(2) && reader.GetBoolean(2));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* NOT counted by #3013's swallowed-read counter: this read is CONTEXT for the alert text, not the
               evidence the alert is judged on - that is freeBytes/totalBytes above. Losing it costs the message a
               number; it does not make the condition unjudgeable. */
            _logger.LogDebug("Store disk-pressure check: could not read the recorded store size: {Message}", ex.Message);
            return (null, false);
        }
    }

    /// <summary>
    /// The #1581 policy-job self-heal check (fleet-level, hourly, Timescale-only): reads every stuck POLICY job
    /// (<see cref="TimescaleSupport.ReadStuckPolicyJobsAsync(NpgsqlConnection, DateTime, ILogger, CancellationToken)"/>) and hands
    /// them to the self-alert evaluator's re-arm-once/escalate machine, wired to <see cref="TimescaleSupport.TryRearmJobAsync"/>
    /// on the same connection. One job whose <c>next_start</c> went <c>-infinity</c> silently halts a whole store tier.
    /// A store hiccup logs and skips this check, since the connection open is outside the evaluator's own isolation.
    /// <para>The method keeps its #1581 name though it is no longer compression-only (#3816): its name and position are pinned as
    /// source text by <c>RefreshCeilingStalenessTests</c> (signature), <c>RetentionReevaluationTests</c> (#3812's retention
    /// re-evaluation is awaited AFTER it) and <c>TimescaleAvailabilityReprobeTests</c> (#3815's re-probe runs BEFORE it, outside
    /// the availability gate).</para>
    /// <para>Compression, continuous-aggregate refresh and retention policies all reach the same machine, banded per family, and
    /// every pass writes one summary line.</para>
    /// <para>The stuck-job read may hold this method for <see cref="TimescaleSupport.StuckPolicyJobConfirmDelay"/> (#3575), only
    /// when a job's <c>-infinity</c> arm tripped: it re-executes after the delay and reports the job only if the arm still trips,
    /// because TimescaleDB's view reads the dead-job shape for a few milliseconds at either edge of a healthy run. The evaluator
    /// receives an already confirmed list.</para>
    /// </summary>
    private async Task EvaluateCompressionJobHealthAsync(CancellationToken cancellationToken)
    {
        /* #9411: the step's row, written once after the try so a shutdown (which records nothing) and the awaits inside the pass stay as they were. */
        var stepStarted = DateTime.UtcNow;
        var stepClock = Stopwatch.StartNew();
        var stepRan = false;
        string? stepFailure = null;

        var readClock = Stopwatch.StartNew();
        try
        {
            await using var connection = await _postgres!.OpenConnectionAsync(StoreSessionNames.CompressionHealth, cancellationToken);
            readClock.Restart();

            /* #1778: report what compression is DOING before deciding whether anything is stuck. The field
               could see hours-long compressions only in hindsight, by their effect on disk; this puts a
               running compression, its elapsed time, and any eligible-chunk backlog in the log while it is
               still happening. Read on the same connection and the same hourly cadence — the check that
               already exists for this exact subsystem, rather than a second timer for one log line. */
            TimescaleSupport.LogCompressionActivity(
                await TimescaleSupport.ReadCompressionActivityAsync(connection, _logger, cancellationToken),
                DateTime.UtcNow,
                _logger);
            readClock.Restart();

            /* #3044: the heaviest hourly refresh's runtime against the SLOT it has to fit inside, which is a
               different bound from #2136's below and the one the compression phase grid rests on. The build-time
               assertion on HeaviestHourlyRefreshObservedCeilingSeconds bounds a CONSTANT; the thing it bounds is
               a runtime that moves with data volume, so it fires when someone edits the constant and never when
               reality changes underneath it. This is that bound applied to the live figure, on the sweep that
               already reads the job catalog — no new collector, no new timer, and the per-run history is already
               in collect.store_metrics. A log line rather than a band or an alert: see
               TimescaleSupport.LogHeaviestRefreshSlotHeadroom for why, including why #2136's knob happening to
               equal one slot today is not a substitute. */
            var heaviestRefresh = await TimescaleSupport.ReadHeaviestRefreshRuntimeAsync(
                connection, _logger, cancellationToken);
            TimescaleSupport.LogHeaviestRefreshSlotHeadroom(heaviestRefresh, _logger);

            /* #3182: whether either ceiling CONSTANT has been overtaken, which is a different finding from
               the band above and is levelled and rate-limited separately. The band answers "does this run
               fit in the window the grid gives it"; this answers "is the number the grid was DERIVED from
               still a maximum". The defect it exists for is that the answer to the second can be NO while
               the first says InsideSlot and logs at Debug — a recorded ceiling was overtaken on roughly half
               the runs of its own job and nothing anywhere said so. Called BESIDE the band watch rather than
               inside its switch precisely so it is reachable from every band. */
            if (heaviestRefresh is not null)
            {
                TimescaleSupport.LogRefreshCeilingStaleness(
                    TimescaleSupport.HeaviestRefreshCeilingConstantName,
                    TimescaleSupport.HeaviestHourlyRefreshObservedCeilingSeconds,
                    heaviestRefresh.View,
                    heaviestRefresh.LastRunSeconds,
                    _refreshCeilingStaleness,
                    _logger);
            }

            /* One restart per I/O boundary, not per statement: the two log calls above are synchronous, so a
               restart between them would hand the catch below a ~0 ms elapsed for the READ that actually
               faulted. Raised by review. */
            readClock.Restart();

            /* And the same question for the OTHER twelve hourly refreshes, which had no live reading keyed
               to a view anywhere in the product before #3182. Their ceiling is what
               CompressionPhaseGuardMinutes' DECLARED width is checked against (#3188), so a light refresh
               running past that width leaves a compression policy able to start while the refresh still
               holds AccessShareLock — #3012's convoy. It used to be the width's INPUT, rounded up to a whole
               minute, and the difference is which way the failure goes: a longer light refresh widened the
               width silently, and now it goes red. One constant covers all twelve, so the rate limit is
               keyed on the constant and the loop cannot make it twelve times looser than it reads. */
            foreach (var lightRefresh in await TimescaleSupport.ReadOtherHourlyRefreshRuntimesAsync(
                connection, _logger, cancellationToken))
            {
                TimescaleSupport.LogRefreshCeilingStaleness(
                    TimescaleSupport.OtherRefreshCeilingConstantName,
                    TimescaleSupport.OtherHourlyRefreshObservedCeilingSeconds,
                    lightRefresh.View,
                    lightRefresh.LastRunSeconds,
                    _refreshCeilingStaleness,
                    _logger);

                /* #3185: and whether the run outran the gap the band gave its own COST CLASS, which is a
                   third fact with a third remedy. The band separates the members whose runs are long enough
                   for CPU and I/O contention to matter and leaves the rest one minute apart, and which
                   members those are is derived from each view's GROUP BY rather than listed — so the one
                   thing that can go silently wrong is a view being slow for a reason its group key does not
                   show. That is not visible to any build-time rule, and it is not visible to the ceiling
                   watch above either: a bounded member at 100 s outran its 60 s step while sitting a long
                   way under the 226.8 s ceiling. Same read, same reading, same rate limiter — keyed on the
                   constant the reading falsified, so the class questions do not suppress each other. */
                TimescaleSupport.LogLightRefreshSpacingBreach(
                    lightRefresh.View,
                    lightRefresh.LastRunSeconds,
                    _refreshCeilingStaleness,
                    _logger);
            }

            readClock.Restart();

            /* #3816: one read, every policy family this product owns — compression (unscoped, as since
               #1581), plus collect-scoped continuous-aggregate refresh and retention. Same statement, same
               confirm-read, same hourly cadence and the SAME connection: the widening is in the WHERE and in
               what the evaluator does with the family, not in what this tick costs. The reading carries the
               stuck list AND the census of every job it looked at, because the unconditional summary line
               and the total_failures arm are both about the jobs that are fine. */
            var policyJobs = await TimescaleSupport.ReadStuckPolicyJobsAsync(
                connection, DateTime.UtcNow, _logger, cancellationToken);
            readClock.Restart();
            await _selfAlerts!.EvaluatePolicyJobsAsync(
                policyJobs,
                jobId => TimescaleSupport.TryRearmJobAsync(connection, jobId, _logger, cancellationToken),
                cancellationToken);
            readClock.Restart();

            /* #2136: the Store Job Over Cadence check rides the same connection and hourly cadence — a
               background job whose last successful run reached the warning share of its own schedule
               interval is the store outgrowing its job schedule, the number an onboarding wave moves
               first. Same isolation posture: the evaluator wraps itself, and this whole method's catch
               is the backstop. */
            var cadenceReadings = await TimescaleSupport.ReadJobCadenceReadingsAsync(
                connection, _logger, cancellationToken);
            readClock.Restart();

            /* #2813: the Retention Held check rides the same connection and hourly cadence. A retention
               policy the #1680/#1877 coverage gate has paused reports total_failures = 0 and a plausible
               last run — it is not failing, it is stopped — so it is invisible to every stored metric and
               went unnoticed on the production store for 16 days while that tier grew to 4.5x its horizon.
               Judged on the CONSEQUENCE (held AND the tier past its own horizon), never on the paused flag
               alone, which is the normal state of every freshly created policy. Same isolation posture. */
            var retentionHolds = await TimescaleSupport.ReadRetentionHoldReadingsAsync(
                connection, _logger, cancellationToken);
            readClock.Restart();

            /* #4299: the three raw jobs are excluded from JobCadenceReadSql (they are never
               timescaledb_information.jobs.scheduled, so job_stats carries no meaningful last_run_duration
               for them) and take their #2136 cadence from the SERVICE'S OWN trigger instead — the #2136
               cadence check takes its cadence from the trigger. The duration is the last RECORDED
               "ran" outcome's elapsed_ms (TimescaleSupport.RawLastPurgeRecord, read below via the SAME
               rawPurgeOverHorizon reading the over-horizon check judges — reused, not re-read); the interval
               is the worker's own hourly Periodic pass, s_compressionCheckInterval, because that pass is the
               ONLY caller of the raw trigger (TriggerRawPurgeCoreAsync). No record, or a last outcome other
               than "ran", yields no cadence reading — being over horizon with no successful run is the #4299
               alert's job, not cadence's; a raw job that has never run at all must not read as running at
               0% of its interval, and a job whose last recorded attempt failed must not be graded on a
               duration that never happened. Merged into the list #2136's evaluator already iterates rather
               than a parallel check, so the raw jobs share JobOverCadence's exact firing, cooldown and
               resolution machinery instead of a second copy of it. */
            var rawPurgeOverHorizon = await TimescaleSupport.ReadRawPurgeOverHorizonReadingsAsync(
                connection, retentionHolds, _logger, cancellationToken);
            readClock.Restart();

            var rawCadenceReadings = RawCadenceReadings(rawPurgeOverHorizon, s_compressionCheckInterval);

            await _selfAlerts!.EvaluateStoreJobCadenceAsync(
                cadenceReadings.Concat(rawCadenceReadings).ToList(), cancellationToken);
            readClock.Restart();

            await _selfAlerts!.EvaluateRetentionHoldsAsync(retentionHolds, cancellationToken);
            readClock.Restart();

            /* #4299: the raw purge over-horizon check rides the SAME connection, hourly cadence and
               retentionHolds/rawPurgeOverHorizon readings as the checks just above — reused, not re-read, so
               this tick's raw rows are the exact ones EvaluateRetentionHoldsAsync and the cadence merge just
               judged. */
            await _selfAlerts!.EvaluateRawPurgeOverHorizonAsync(rawPurgeOverHorizon, cancellationToken);
            stepRan = true;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            /* Shutdown — quiet and expected. */
        }
        catch (Exception ex)
        {
            stepFailure = ex.Message;
            /* WHAT THIS SITE'S ELAPSED CAN AND CANNOT CLAIM, stated because the shared finding sentence
               frames every entry against the alert pass's own command deadline and this one does not fit
               that frame.

               Each TimescaleSupport.Read*Async above catches `Exception ex when (ex is not
               OperationCanceledException)` internally, logs at Debug and returns an empty result, and so
               do the _selfAlerts Evaluate* wrappers. So a timeout on one of the reads this entry is NAMED
               for never reaches here — it is swallowed one level down. What reaches here is the connection
               open, a cancellation, or a genuine bug. And those reads run on
               TimescaleSupport.JobCatalogReadTimeoutSeconds (30 s), not
               DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds (10 s), so even when one did surface
               the 10 s bound would be the wrong thing to compare it to.

               The measurement stays, because a figure for the operation that actually faulted is still
               worth having and the clock boundaries above make it one operation's. What does not stay is
               any claim that it discriminates a client cutoff from a store fault at this site. */
            _logger.LogError(ex, "Compression-job health check failed after {ElapsedMs} ms: {Message}", readClock.ElapsedMilliseconds, ex.Message);
            _readFailures.RecordReadFailure(
                null, "store background-job health reads (compression, job cadence, retention holds)", readClock.ElapsedMilliseconds);
        }

        if (stepRan || stepFailure is not null)
        {
            await PassSteps.RecordAsync(
                StorePassSteps.StoreMaintenancePass, "compression_job_health", stepStarted, stepClock.Elapsed, default, stepFailure);
        }
    }

    /// <summary>
    /// #4299: the raw-cadence merge pulled out of <see cref="EvaluateCompressionJobHealthAsync"/> so it pins without a
    /// connection. Only readings whose last purge outcome is <c>"ran"</c> and carries an elapsed-ms value become a cadence reading.
    /// </summary>
    internal static IReadOnlyList<StoreJobCadenceReading> RawCadenceReadings(
        IReadOnlyList<RawPurgeOverHorizonReading> readings, TimeSpan interval) =>
        readings
            .Where(reading => reading.LastPurge is { Outcome: "ran", ElapsedMs: long })
            .Select(reading => new StoreJobCadenceReading(
                reading.JobId,
                $"policy_retention {reading.HypertableName}",
                reading.LastPurge!.ElapsedMs,
                (long)interval.TotalMilliseconds))
            .ToList();

    /// <summary>
    /// The #3815 TimescaleDB availability re-probe (fleet-level, hourly, only while <see cref="_timescaleAvailable"/> is
    /// <c>false</c>): re-runs <see cref="TimescaleSupport.TryEnableAsync"/> on a connection of its own and flips the latch when
    /// the extension is there after all.
    /// <para>The call site is ABOVE the flag's gate: the latch gates the store job health check, the only surface that reports a
    /// dead compression job (#1581), an overrunning job (#2136) or a held retention policy (#2813), so a correction inside the
    /// gate would be unreachable in the state it exists for.</para>
    /// <para>A DEDICATED connection, and nothing touches it after a <c>false</c> (#1922): <c>CREATE EXTENSION IF NOT EXISTS
    /// timescaledb</c> TERMINATES the backend when the library is on disk but missing from <c>shared_preload_libraries</c>, and
    /// <see cref="TimescaleSupport.TryEnableAsync"/> turns that into <c>false</c> while the connection is dead. The result is
    /// checked first and the <c>false</c> arm returns straight to the <c>await using</c>.</para>
    /// <para>The flip restores the READS (the job health check, the <c>drop_chunks</c> branch of the daily purge, the self-metrics
    /// per-hypertable rows, the two provider delegates), which consult the field at call time. It does NOT re-run the setup
    /// sequence (hypertables, compression policies, aggregates, retention), which stays on the start path (#3817).</para>
    /// <para>No logger is passed down: <see cref="TimescaleSupport.TryEnableAsync"/> logs Information on every outcome, a line an
    /// hour on a plain-PostgreSQL store. This logs the recovery at Information and the unchanged pass at Debug. Shutdown is quiet,
    /// the budget is its own WARNING, anything else a WARNING naming the message, and nothing rethrows.</para>
    /// </summary>
    private async Task ReprobeTimescaleAvailabilityAsync(CancellationToken cancellationToken)
    {
        var probeClock = Stopwatch.StartNew();
        using var budget = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        budget.CancelAfter(s_timescaleReprobeBudget);

        try
        {
            await using var connection = await _postgres!.OpenConnectionAsync(StoreSessionNames.TimescaleReprobe, budget.Token);
            var available = await TimescaleSupport.TryEnableAsync(connection, null, budget.Token);
            if (!available)
            {
                _logger.LogDebug(
                    "TimescaleDB re-probe after {ElapsedMs} ms: still unavailable, so the store stays in plain-PostgreSQL mode and the next hourly store-maintenance tick probes again.",
                    probeClock.ElapsedMilliseconds);
                return;
            }

            _timescaleAvailable = true;
            _logger.LogInformation(
                "TimescaleDB is available after all - the store reports the extension present while this service has been running in plain-PostgreSQL mode, so the availability latch flips back on this tick WITHOUT a restart (#3815). The store background-job health check that latch gates - the compression-job self-heal (#1581), Store Job Over Cadence (#2136), Retention Held (#2813) and Raw Purge Over Horizon (#4299) - has been skipped on every tick since the start-path detection came back false, and runs again immediately after this line. Hypertable conversion, compression policies, continuous aggregates and the composer's covering indexes are re-converged on this same tick by the store-object convergence pass (#3817), which runs a few statements after this line and writes its own 'Store object convergence:' summary — so anything the start path left unbuilt while the latch was false is rebuilt now, not at the next restart. This pass took {ElapsedMs} ms, connection acquisition included.",
                probeClock.ElapsedMilliseconds);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            /* Shutdown - quiet and expected. The next start probes this from scratch. */
        }
        catch (OperationCanceledException) when (budget.IsCancellationRequested)
        {
            _logger.LogWarning(
                "TimescaleDB re-probe exceeded its {BudgetSeconds}s budget after {ElapsedMs} ms and was cut short - the availability latch keeps the value it had and the next hourly tick probes again. A store that cannot answer CREATE EXTENSION IF NOT EXISTS and a one-row pg_extension read inside that budget is the finding here, not the extension.",
                (long)s_timescaleReprobeBudget.TotalSeconds, probeClock.ElapsedMilliseconds);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(
                "TimescaleDB re-probe could not run after {ElapsedMs} ms - the availability latch keeps the value it had and the next hourly tick probes again: {Message}",
                probeClock.ElapsedMilliseconds, ex.Message);
        }
    }

    /// <summary>
    /// The hourly retry of a managed store's role provisioning that failed at start (fleet-level, on the compression tick,
    /// outside the TimescaleDB gate). A failed attempt leaves the roles' passwords unset and the credential files the web and MCP
    /// hosts wait for unwritten until restart. This runs <see cref="DarlingManagedRoles.EnsureProvisionedAsync"/> once per tick
    /// on a pool connection until one attempt succeeds.
    /// <para>Nothing carries over: a failed attempt writes no credential file, so each retry generates its passwords again. A
    /// success writes the files and records the reload baseline as the start path does, so the first control-plane reload does not
    /// trust a value that never landed.</para>
    /// <para>Each failed retry logs one warning naming the message (provisioning reports failure by throwing). Shutdown is quiet,
    /// running out <see cref="s_roleProvisioningRetryBudget"/> is its own warning, and nothing rethrows.</para>
    /// <para>The commands keep the bootstrap deadline: this runs at most hourly, only after a failure, under the whole-attempt
    /// budget, and the batch is catalog DDL whose cost does not grow with the store.</para>
    /// </summary>
    private async Task RetryRoleProvisioningAsync(CancellationToken cancellationToken)
    {
        var dataDirectory = _roleProvisioningRetryDirectory;
        if (dataDirectory is null || _postgres is null || !OperatingSystem.IsWindows())
        {
            return;
        }

        var attemptClock = Stopwatch.StartNew();
        using var budget = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        budget.CancelAfter(s_roleProvisioningRetryBudget);

        try
        {
            _appliedComposeStatementTimeoutSeconds =
                await DarlingManagedRoles.EnsureProvisionedAsync(_postgres, dataDirectory, _logger, budget.Token);
            _roleProvisioningRetryDirectory = null;
            _logger.LogInformation(
                "Least-privilege role provisioning succeeded on the hourly retry after {ElapsedMs} ms: the role credential files are written, so the web and MCP hosts connect with the passwords the store holds.",
                attemptClock.ElapsedMilliseconds);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            /* Shutdown - quiet and expected. The next start provisions from scratch. */
        }
        catch (OperationCanceledException) when (budget.IsCancellationRequested)
        {
            _logger.LogWarning(
                "Least-privilege role provisioning retry exceeded its {BudgetSeconds}s budget after {ElapsedMs} ms and was cut short; the next hourly tick tries again.",
                (long)s_roleProvisioningRetryBudget.TotalSeconds, attemptClock.ElapsedMilliseconds);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(
                "Least-privilege role provisioning retry failed after {ElapsedMs} ms; the next hourly tick tries again: {Message}",
                attemptClock.ElapsedMilliseconds, ex.Message);
        }
    }

    /// <summary>
    /// #10609: a retention pass step's budget, capped so the pass keeps its tail reserve (the coverage sweep, the raw purge
    /// trigger and the epoch relaunch): the smaller of the step's own budget and what the pass has left after the reserve.
    /// Zero when the capped value is under <paramref name="minimumBudget"/>, and the step is skipped. No I/O.
    /// </summary>
    internal static TimeSpan CapRetentionStepBudget(TimeSpan stepBudget, TimeSpan passBudget, TimeSpan elapsed, TimeSpan tailReserve, TimeSpan minimumBudget)
    {
        var remaining = passBudget - elapsed - tailReserve;
        var capped = remaining < stepBudget ? remaining : stepBudget;
        return capped < minimumBudget ? TimeSpan.Zero : capped;
    }

    /// <summary>
    /// The retention pass's refill of the rollups the ensure sweep rebuilt WITH NO DATA (#10320,
    /// <see cref="TimescaleSupport.RefillRebuiltRollupsAsync"/>). Its child budget (<paramref name="stepBudget"/>, capped by the
    /// caller, #10609) is linked to the pass token: a budget cut leaves the floor inside refreshed ground and the next pass
    /// resumes from the measured floor. Only the pass's own budget or shutdown passes through, so the coverage sweep and the
    /// purge trigger after it still run.
    /// </summary>
    private async Task RefillRebuiltRollupsWithinBudgetAsync(NpgsqlConnection connection, TimeSpan stepBudget, CancellationToken passToken, CancellationToken stoppingToken)
    {
        using var refillBudget = CancellationTokenSource.CreateLinkedTokenSource(passToken);
        refillBudget.CancelAfter(stepBudget);
        try
        {
            var refill = await TimescaleSupport.RefillRebuiltRollupsAsync(
                connection, _logger, TimescaleSupport.RebuiltRollupRefillSlicesPerPass,
                token => DarlingCliCommands.ResolveStoreFreeSpaceAsync(connection, null, token),
                /* #10609: the width rule and the 55P03 wait judge a cut against the refill's full budget, not the capped one. A cut the tail
                   cap caused then counts as "reached with seconds left" (RebuiltRollupRefill's contract), exactly as when the pass's own
                   budget cut the refill, instead of halving the width or writing the once-a-day no-progress WARNING that blames the rollup. */
                s_rebuiltRollupRefillBudget, refillBudget.Token, _rebuiltRollupRefillWarnings, dataSource: _postgres);
            if (refill.SlicesRun > 0 || refill.Failures > 0 || refill.MarkersLeft > 0)
            {
                _logger.LogInformation(
                    "Retention re-evaluation: rebuilt rollup refill ran {Slices} slice(s), finished {Completed} rollup(s), left {Left} for a later pass, {Failures} isolated failure(s).",
                    refill.SlicesRun, refill.Completed, refill.MarkersLeft, refill.Failures);
            }
        }
        catch (OperationCanceledException) when (refillBudget.IsCancellationRequested && !passToken.IsCancellationRequested && !stoppingToken.IsCancellationRequested)
        {
            _logger.LogInformation(
                "Retention re-evaluation: rebuilt rollup refill paused at the {BudgetSeconds}-second budget; resumes next pass from the measured floor.",
                (long)stepBudget.TotalSeconds);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning(
                "Retention re-evaluation: the rebuilt rollup refill could not run this pass; a later pass retries it: {Message}",
                ex.Message);
        }
    }

    /// <summary>
    /// The #3812 hourly retention re-evaluation (fleet-level, Timescale-only, on the compression tick): runs
    /// <see cref="TimescaleSupport.EnsureRetentionPoliciesAsync(NpgsqlConnection, ILogger, TimescaleSupport.RetentionSweepPass, CancellationToken)"/>
    /// as the <see cref="TimescaleSupport.RetentionSweepPass.Periodic"/> pass on a pool connection, since the start-path
    /// <c>timescaleConnection</c> is disposed after the setup block.
    /// <para>The pass is the start path's. What differs is what it SAYS: an unchanged hold is Debug, a policy ARMED this pass is
    /// Information, one RE-HELD is Warning, and every pass writes one <c>Retention re-evaluation: N policies held, M armed this
    /// pass, K unchanged</c> line (#3756).</para>
    /// <para>Three failure outcomes read differently: completion is the method's own tally line. A failure to open or a throw
    /// outside per-policy isolation is the WARNING below. Running out <see cref="s_retentionReevaluationBudget"/> is a different
    /// WARNING, since a store that cannot answer the catalog reads in five minutes is the finding. Shutdown is quiet. Not counted
    /// by #3013's swallowed-read counter: this is a maintenance action, and the Retention Held alert's own read counts inside
    /// the compression method.</para>
    /// <para>The budget is ONE linked token for the WHOLE pass (#2327), not a per-statement deadline: the sweep's statements carry
    /// <c>TimescaleSupport</c>'s 300 s bulk-setup bound each, wrong for a hundred statements awaited on the serial sweep loop. A
    /// cancellation from it propagates out of per-policy isolation by design (<c>when (ex is not OperationCanceledException)</c>),
    /// so unreached policies keep their state.</para>
    /// </summary>
    private async Task ReevaluateRetentionPoliciesAsync(CancellationToken cancellationToken)
    {
        /* #10112: the hourly relation-size measurement waits while this pass runs. */
        using var maintenanceBusy = StoreMaintenanceBusy.Enter();
        var passClock = Stopwatch.StartNew();
        using var budget = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        budget.CancelAfter(s_retentionReevaluationBudget);

        /* #9411: the step's row, written once after the try so a shutdown (which records nothing) and the awaits inside the pass stay as they were. */
        var stepStarted = DateTime.UtcNow;
        var stepRan = false;
        string? stepFailure = null;

        try
        {
            await using var connection = await _postgres!.OpenConnectionAsync(StoreSessionNames.RetentionReevaluate, budget.Token);

            /* #10227: a store whose corrected Query Store hourly reaches the hourly tier's horizon freezes the legacy hourly on
               this pass rather than at its next start. First, so the seam repair, the coverage sweep and the purge trigger below
               already see the legacy hourly as frozen. The call handles its own failures and leaves a store it cannot measure as
               it is: it detaches nothing and attaches nothing. The corrected daily copy runs first: the freeze attaches only once the
               copy's marker says the corrected daily reaches as far back as the legacy daily, and the copy heals any copied day the
               corrected daily has lost on every pass. */
            /* #10227: the copy's batches run on their own child budget, as the seam repair below does: the smaller of
               QueryStoreDailyCopyBudget and what the pass has left after the reserve (the copy's own finish budget, the seam repair's
               budget and a minute for the coverage sweep and the purge trigger). At the defaults that is 1.5 minutes (the 5-minute pass
               budget less the 3.5-minute reserve, less what the pass has spent before the copy), under QueryStoreDailyCopyBudget. It
               starts no new batch once its batch cap has gone, and when that budget runs out the batch under way rolls back, the pass
               counts as a failed copy pass and the step returns. The work after the batches (the
               ANALYZE of the copied chunks, the heal stamp and the pass record) runs on a budget of its own, QueryStoreDailyCopyFinishBudget:
               when it runs out the chunks not analyzed yet stay pending in the copy's marker for a later pass and the step returns. Either
               way the steps after it still run this pass. Once that finish budget is spent, up to three writes (the marker, the heal
               stamp and the pass record) still run on a 10 s timeout each. Those up to 30 s come out of the seam repair's and the
               refill's budgets below, which are capped against the pass clock and the tail reserve (#10609), not out of the reserve
               itself. */
            await TimescaleSupport.RunQueryStoreDailyCopyInPassAsync(
                connection, _logger, DateTime.UtcNow, s_retentionReevaluationBudget - passClock.Elapsed,
                RetentionCopyReserve, budget.Token);

            /* #10429: the copy's refusal on a 53400 closed this connection, and every step below failed with "Connection is not open". */
            await ReopenPassConnectionAsync(connection, "the Query Store corrected daily copy", _logger, budget.Token);

            await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, _logger, DateTime.UtcNow, budget.Token);
            await ReopenPassConnectionAsync(connection, "the legacy Query Store hourly freeze", _logger, budget.Token);

            /* #4300: the seam-only repair runs BEFORE the coverage sweep below, on the SAME connection, so a
               seam it closes this tick is already gone by the time EnsureRetentionPoliciesAsync re-judges
               coverage a moment later — the gate can release in this very tick rather than waiting for next
               hour's pass to notice. It reuses the exact per-target body the start-path walk runs
               (TimescaleSupport.RepairMaterializationSeamsAsync), restricted to legacy-paired targets and
               their seam window alone; a target with an already-closed seam is a cheap skip (one span read,
               one raw-floor read) — there is no heavier scan to avoid running twice. Failure-isolated: a
               throw here must not stop the coverage sweep or the purge trigger below, both of which are the
               pass's other, independent jobs.

               Skipped entirely while _materializationHoleRepairRunning is true: the start-path (or a stale-
               epoch relaunch) full walk covers every seam this seam-only pass would, and running both at once
               would refresh the same aggregate on two connections at the same time for no gain. */
            /* #10609: capped at what the pass has left after the tail reserve, so the seam repair cannot take the time the coverage sweep and
               the purge trigger keep. A step with nothing left is skipped, and the next pass resumes it. */
            var seamStepBudget = CapRetentionStep(s_seamRepairBudget, passClock.Elapsed);
            if (_materializationHoleRepairRunning)
            {
                _logger.LogDebug("Retention re-evaluation: skipping the seam-only repair this pass — a full materialization-hole repair is already running in this process and covers the same seam.");
            }
            else if (seamStepBudget <= TimeSpan.Zero)
            {
                _logger.LogInformation("Retention re-evaluation: skipped the seam repair this pass to keep the reserve for the policy sweep and the raw purge; the next pass resumes it.");
            }
            else
            {
                /* #4300: the seam repair's own child budget (s_seamRepairBudget, capped by #10609 at what the pass
                   has left after the tail reserve), linked to the pass's budget rather than sharing it unbounded — a seam wide enough to spend the whole pass budget would
                   otherwise starve the coverage sweep, the purge trigger and the epoch relaunch below for that
                   hour, on every hour the seam stays open on a slow store. */
                using var seamBudget = CancellationTokenSource.CreateLinkedTokenSource(budget.Token);
                seamBudget.CancelAfter(seamStepBudget);

                try
                {
                    var seamSummary = await TimescaleSupport.RepairMaterializationSeamsAsync(connection, _logger, DateTime.UtcNow, seamBudget.Token, _postgres);
                    if (seamSummary.BucketsRepaired > 0 || seamSummary.BucketsDeferred > 0 || seamSummary.Failures > 0 || seamSummary.DailyBucketsChained > 0)
                    {
                        _logger.LogInformation(
                            "Retention re-evaluation: seam repair closed {BucketsRepaired} bucket(s) across {HolesRepaired} hole(s) this pass, {BucketsDeferred} bucket(s) left for a later pass (past this pass's per-aggregate cap), {Failures} isolated failure(s), {HolesRemaining} bucket(s) still reading as holes after repair, and refreshed {DailyBucketsChained} day(s) of the dependent daily rollup.",
                            seamSummary.BucketsRepaired, seamSummary.HolesRepaired, seamSummary.BucketsDeferred, seamSummary.Failures, seamSummary.HolesRemaining, seamSummary.DailyBucketsChained);
                    }
                    else
                    {
                        _logger.LogDebug("Retention re-evaluation: seam repair found nothing to close this pass.");
                    }
                }
                /* #4300: the seam's OWN budget ran out — not the pass's outer budget, and not shutdown — so
                   the seam repair is cut short here and the rest of the pass (the coverage sweep, the purge
                   trigger, the epoch relaunch) still runs this tick. A cut-short refresh is resume-safe: the
                   batches that committed before the cut ran newest-first, so the floor sits inside ground this
                   pass already covered and next hour's seam-only pass picks up exactly where this one left off
                   (RollupBackfill.cs's own newest-first resume argument, ~:203). The count that follows is a
                   cheap re-read (span plus raw-floor per legacy-paired target, the same two probes the seam
                   repair's own skip check makes), not a re-walk, so a store stuck deferring the same seam for
                   a day is visible from this WARNING alone without anyone re-running the repair by hand. */
                catch (OperationCanceledException) when (seamBudget.IsCancellationRequested && !budget.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
                {
                    /* #4300: the re-read itself is failure-isolated from the rest of the pass — a throw here
                       (a catalog read that times out, a connection already in a bad state after the budget
                       cut it off mid-statement) must not stop the coverage sweep, the purge trigger or the
                       epoch relaunch below, the exact isolation this whole catch exists to preserve. An
                       unreadable count logs as "unknown" rather than ending the pass here. */
                    /* #10609: the capped seam repair ends at the pass budget less the tail reserve less the cleanup allowance (#10635), so this
                       re-read fits in the allowance and the tail keeps its reserve. Its own short budget, linked to the pass token, bounds it: a cut by that budget logs "unknown" like a failed
                       read, while the pass's own cancel and shutdown still pass through. Without it the pass token could fire in the re-read,
                       escape the filter below and skip the coverage sweep and the purge. */
                    string hoursDeferred;
                    using var reread = CancellationTokenSource.CreateLinkedTokenSource(budget.Token);
                    reread.CancelAfter(s_seamRereadBudget);
                    try
                    {
                        hoursDeferred = (await TimescaleSupport.CountOpenSeamHoursAsync(connection, DateTime.UtcNow, reread.Token)).ToString(System.Globalization.CultureInfo.InvariantCulture);
                    }
                    catch (OperationCanceledException) when (reread.IsCancellationRequested && !budget.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
                    {
                        hoursDeferred = "unknown";
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException)
                    {
                        hoursDeferred = "unknown";
                    }

                    _logger.LogWarning(
                        "Retention re-evaluation: seam repair paused at the {BudgetSeconds}-second budget; resumes next hour; {HoursDeferred} hour(s) still deferred.",
                        (long)seamStepBudget.TotalSeconds, hoursDeferred);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    _logger.LogWarning(
                        "Retention re-evaluation: the seam repair could not run this pass — any legacy/successor seam a prior outage opened stands until a later pass retries: {Message}",
                        ex.Message);
                }
            }

            await ReopenPassConnectionAsync(connection, "the seam repair", _logger, budget.Token);

            /* #10320: a rollup the ensure sweep rebuilt WITH NO DATA while raw held rows is refilled from its source here, before the
               coverage sweep, so a rollup that reaches raw again this pass lets the gate release in the same tick. Skipped while a
               full materialization-hole repair runs in this process, as the seam repair is: both would refresh the same aggregate on
               two connections and only wait on each other (55P03). */
            if (_materializationHoleRepairRunning)
            {
                _logger.LogDebug("Retention re-evaluation: skipping the rebuilt rollup refill this pass, a full materialization-hole repair is already running in this process.");
            }
            else
            {
                /* #10609: capped the same way as the seam repair, so the refill cannot take the tail reserve either. */
                var refillStepBudget = CapRetentionStep(s_rebuiltRollupRefillBudget, passClock.Elapsed);
                if (refillStepBudget <= TimeSpan.Zero)
                {
                    _logger.LogInformation("Retention re-evaluation: skipped the rebuilt rollup refill this pass to keep the reserve for the policy sweep and the raw purge; the next pass resumes it.");
                }
                else
                {
                    await RefillRebuiltRollupsWithinBudgetAsync(connection, refillStepBudget, budget.Token, cancellationToken);
                    await ReopenPassConnectionAsync(connection, "the rebuilt rollup refill", _logger, budget.Token);
                }
            }

            await TimescaleSupport.EnsureRetentionPoliciesAsync(
                connection, _logger, TimescaleSupport.RetentionSweepPass.Periodic,
                otherRepairRunning: () => _materializationHoleRepairRunning, budget.Token, dataSource: _postgres);
            await ReopenPassConnectionAsync(connection, "the retention policy sweep", _logger, budget.Token);

            /* #4299: the service's own raw-purge trigger — ONLY reached from this Periodic pass, never
               from the start path. TriggerRawPurgeAsync re-reads the sweep's own verdict (config->>'darling_armed',
               written moments ago by the call above) rather than threading it through as a parameter, so a
               future caller of EnsureRetentionPoliciesAsync cannot accidentally skip the trigger by forgetting
               to wire a return value through. */
            await TriggerRawPurgeAsync(connection, budget.Token);
            await ReopenPassConnectionAsync(connection, "the raw purge trigger", _logger, budget.Token);

            /* #4299/#4391: the relaunch — when the epoch does not match the CURRENT postmaster start on
               ANY raw job and no repair this process launched is still running, start a new one. Checked
               against ALL THREE raw relations, not just the first: RunMaterializationHoleRepairAsync stamps
               all three under the SAME postmaster-start value in the same pass ON A CLEAN COMPLETION, but a
               repair that failed on (or was cancelled during) the second or third relation stamps only the
               ones it reached, leaving the rest stale — reading only relation zero would then miss that and
               never relaunch. A store that has never had a repair run under this start (every key null) reads
               the same "no match" as a store whose repair is simply stale. _materializationHoleRepairRunning is
               this PROCESS's own guard against launching a second overlapping repair; the epoch stamp in the
               store is the separate guard (RawRepairEpochStampSql's IS DISTINCT FROM) that stops a SECOND
               SERVICE from repeating the work — the two are independent and both are checked here because
               either alone is not enough: two processes each with the flag clear would otherwise both launch. */
            if (!_materializationHoleRepairRunning && TimescaleSupport.RawRelations.Count > 0)
            {
                bool epochCurrent = true;
                var staleRelations = new List<string>();
                foreach (var relation in TimescaleSupport.RawRelations)
                {
                    await using var epochCheck = new NpgsqlCommand(
                        TimescaleSupport.RawRepairEpochMatchesSql(relation), connection);
                    var value = await epochCheck.ExecuteScalarAsync(budget.Token);
                    var relationCurrent = value is bool b && b;
                    epochCurrent &= relationCurrent;
                    if (!relationCurrent)
                    {
                        staleRelations.Add(relation);
                    }
                }

                if (ShouldLaunchMaterializationHoleRepair(_materializationHoleRepairRunning, epochCurrent) && _postgres is not null)
                {
                    _logger.LogInformation(
                        "Retention re-evaluation: the repair epoch is stale under the current postmaster start for {StaleRelations} and no repair is running in this process — launching one now (Periodic pass only).",
                        string.Join(", ", staleRelations));

                    /* Deliberately NOT awaited, the same posture the start path takes for the identical call:
                       a capped repair on the heaviest aggregate is a policy run's worth of work, and this pass
                       has three more tenants to reach this hour. _materializationHoleRepairRunning is set at
                       the top of the method and cleared in its finally, so the NEXT Periodic tick (an hour on)
                       sees it running and does not launch a second one; TriggerRawPurgeAsync above already saw
                       the stale epoch this tick and skipped the purge, which is correct — the repair this
                       launches has not finished yet, so nothing this tick should have purged. */
                    _periodicHoleRepair = RunMaterializationHoleRepairAsync(_postgres, cancellationToken);
                }
            }

            stepRan = true;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            /* Shutdown — quiet and expected. The next start's own pass re-judges every policy. */
        }
        catch (OperationCanceledException) when (budget.IsCancellationRequested)
        {
            stepFailure = "cut short by its time budget";
            _logger.LogWarning(
                "Retention re-evaluation exceeded its {BudgetSeconds}s budget after {ElapsedMs} ms and was cut short - the policies it had not reached keep the state they were in and are re-judged next hour (and at the next start). A store that cannot answer twenty catalog reads and twenty chunk-pruned min() probes inside that budget is the finding here, not the retention.",
                (long)s_retentionReevaluationBudget.TotalSeconds, passClock.ElapsedMilliseconds);
        }
        catch (Exception ex)
        {
            stepFailure = ex.Message;
            _logger.LogWarning(
                "Retention re-evaluation could not run after {ElapsedMs} ms - every held policy stays held until the next hour retries (or the next start): {Message}",
                passClock.ElapsedMilliseconds, ex.Message);
        }

        if (stepRan || stepFailure is not null)
        {
            await PassSteps.RecordAsync(
                StorePassSteps.StoreMaintenancePass, "retention_reevaluation", stepStarted, passClock.Elapsed, default, stepFailure);
        }
    }

    /// <summary>
    /// #10429: after a step of <see cref="ReevaluateRetentionPoliciesAsync"/>, a connection that is no longer Open is reopened
    /// through <see cref="TimescaleSupport.ReopenBrokenConnectionAsync"/>, as the convergence pass does (#5444). Npgsql closes a
    /// connection on an ERROR in SQLSTATE class 53, 58 or XX (53400 is one), and without this every later step failed with
    /// "Connection is not open". A failed reopen is logged and never thrown, and cancellation propagates.
    /// <para>#10645: the reopen is bounded by <paramref name="reopenTimeout"/> (<see cref="s_retentionReopenTimeout"/> unless a test
    /// passes one), linked to the pass token, and reaching it is the same outcome as a failure. The token ends only the waits
    /// Npgsql lets it end (the pool slot and the TCP connect). Once connected, a server that never answers the handshake ends at the
    /// connection string's Timeout (Npgsql default 15 s), as the cut statement's cancel drain does (see
    /// <see cref="RetentionCleanupAllowance"/>).</para>
    /// </summary>
    internal static async Task ReopenPassConnectionAsync(
        NpgsqlConnection connection, string step, ILogger logger, CancellationToken cancellationToken, TimeSpan? reopenTimeout = null)
    {
        if (connection.State == System.Data.ConnectionState.Open)
        {
            return;
        }

        var bound = reopenTimeout ?? s_retentionReopenTimeout;
        using var reopenBudget = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        reopenBudget.CancelAfter(bound);
        try
        {
            if (await TimescaleSupport.ReopenBrokenConnectionAsync(
                    connection, logger, reopenBudget.Token,
                    "Retention re-evaluation: the store connection is closed and could not be reopened, so the steps after it fail; the next step tries the reopen again (#10429): {Message}"))
            {
                logger.LogWarning(
                    "Retention re-evaluation: {Step} left the store connection closed; it was reopened so the steps after it still run (#10429).", step);
            }
        }
        catch (OperationCanceledException) when (reopenBudget.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            logger.LogWarning(
                "Retention re-evaluation: the store connection that {Step} left closed was not reopened within {BoundSeconds:0.#} s, so the steps after it fail; the next step tries the reopen again (#10645).",
                step, bound.TotalSeconds);
        }
    }

    /// <summary>
    /// #4299: the Periodic pass's trigger for the three raw jobs' own purge, reached only from
    /// <see cref="ReevaluateRetentionPoliciesAsync"/> on the same connection right after
    /// <see cref="TimescaleSupport.EnsureRetentionPoliciesAsync(NpgsqlConnection, ILogger, TimescaleSupport.RetentionSweepPass, CancellationToken)"/>.
    /// For each raw relation the purge runs only when all of these hold in the same pass:
    /// <list type="bullet">
    /// <item>a FRESH Covered verdict from <see cref="TimescaleSupport.MeasureRawTierCoverageAsync"/>, not <c>config-&gt;&gt;'darling_armed'</c>:
    /// that flag is deliberately left as it was on anything other than Covered (#1877), so an Unknown probe leaves a prior pass's
    /// <c>true</c> and the purge would drop chunks on a state this pass could not confirm. Short and Unknown both stop it;</item>
    /// <item>a repair finished under the CURRENT <c>pg_postmaster_start_time()</c> (<see cref="TimescaleSupport.RawRepairEpochMatchesSql"/>);</item>
    /// <item>no hole in the range the purge is about to drop (<see cref="TimescaleSupport.HoleFreeThroughAsync"/> over every
    /// aggregate sourced from this raw relation, from the oldest raw chunk's <c>range_start</c> to <c>now() - drop_after</c>, except
    /// that a rollup the same measure judged within its own armed retention is scanned from that horizon, #7961,
    /// <see cref="TimescaleSupport.RawPurgeHoleScanFrom"/>). A successor <see cref="TimescaleSupport.ResolveMaterializationAsync"/>
    /// cannot resolve is NOT treated as hole-free: this records <c>gate_unknown</c> and blocks the purge, fail-closed like an
    /// Unknown coverage verdict.</item>
    /// </list>
    /// All hold: <see cref="TimescaleSupport.RunRetentionPurgeJobAsync"/>. One INFORMATION line per raw job names the failed gate.
    /// <para>Deferred ranges are passed empty: a deferred range is still a hole, so the fresh hole scan finds it.</para>
    /// </summary>
    private Task TriggerRawPurgeAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
        => TriggerRawPurgeCoreAsync(connection, _logger, cancellationToken);

    /// <summary>
    /// #4299: the body of <see cref="TriggerRawPurgeAsync"/> as an internal static method so <c>Darling.Tests</c> can drive it
    /// against a live store without a <see cref="DarlingWorker"/>.
    /// </summary>
    internal static async Task TriggerRawPurgeCoreAsync(NpgsqlConnection connection, ILogger logger, CancellationToken cancellationToken)
    {
        var emptyDeferred = Array.Empty<(DateTime Start, DateTime End)>();

        foreach (var relation in TimescaleSupport.RawRelations)
        {
            try
            {
                /* Measured THIS call, not read back from config->>'darling_armed' — that key stays as the
                   readers' and alerts' standing verdict and can hold a PRIOR pass's true through an Unknown
                   probe (#1877). The purge decision needs this pass's own fresh answer, so it calls the same
                   probe the sweep arms against, again, right here, and keeps the measure for the hole scan. */
                var measuredAt = DateTime.UtcNow;
                var measure = await TimescaleSupport.MeasureRawTierCoverageAsync(connection, relation, measuredAt, cancellationToken);
                var covered = measure.Verdict == TimescaleSupport.RetentionCoverage.Covered;

                if (!covered)
                {
                    logger.LogInformation(
                        "Raw retention purge for {Relation} did not run this pass — not covered (a fresh measurement this pass found Short or Unknown for it).",
                        relation);
                    await TimescaleSupport.RecordRawLastPurgeOutcomeAsync(connection, relation, "not_covered", null, null, logger, cancellationToken);
                    continue;
                }

                bool epochMatches;
                await using (var epochRead = new NpgsqlCommand(TimescaleSupport.RawRepairEpochMatchesSql(relation), connection))
                {
                    var value = await epochRead.ExecuteScalarAsync(cancellationToken);
                    epochMatches = value is bool b && b;
                }

                if (!epochMatches)
                {
                    logger.LogInformation(
                        "Raw retention purge for {Relation} did not run this pass — the repair epoch is stale or missing (no repair has finished under the CURRENT postmaster start yet).",
                        relation);
                    await TimescaleSupport.RecordRawLastPurgeOutcomeAsync(connection, relation, "epoch_stale", null, null, logger, cancellationToken);
                    continue;
                }

                /* The scan's window is [oldest chunk range_start, now - drop_after], which contains every
                   whole chunk drop_chunks would actually drop (a chunk drops only once its range_end <=
                   now - drop_after). Mixing range_start (timestamptz) with now() AT TIME ZONE 'UTC' is safe
                   here because this connection pins Timezone=UTC, so the subtraction and every later
                   comparison against it stay in UTC with no local-offset step. */
                long jobId;
                DateTime dropFrom;
                DateTime dropTo;
                await using (var range = new NpgsqlCommand($@"
SELECT j.job_id,
       (SELECT min(c.range_start) FROM timescaledb_information.chunks AS c WHERE c.hypertable_schema = 'collect' AND c.hypertable_name = '{relation}'),
       now() AT TIME ZONE 'UTC' - (j.config->>'drop_after')::interval
FROM timescaledb_information.jobs AS j
WHERE j.proc_name = 'policy_retention'
AND   j.hypertable_schema = 'collect'
AND   j.hypertable_name = '{relation}'", connection))
                {
                    await using var reader = await range.ExecuteReaderAsync(cancellationToken);
                    if (!await reader.ReadAsync(cancellationToken) || await reader.IsDBNullAsync(1, cancellationToken))
                    {
                        /* No job row, or raw holds no chunks at all — nothing to drop, nothing to gate. */
                        logger.LogInformation(
                            "Raw retention purge for {Relation} did not run this pass — no chunks to evaluate (the job row or the oldest chunk could not be read).",
                            relation);
                        await TimescaleSupport.RecordRawLastPurgeOutcomeAsync(connection, relation, "no_chunks", null, null, logger, cancellationToken);
                        continue;
                    }

                    jobId = reader.GetInt64(0);
                    dropFrom = DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc);
                    dropTo = DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc);
                }

                var holeFree = true;
                var successorUnresolved = false;

                /* #10227: a store at the legacy Query Store hourly's freeze point does not scan it. It takes no bucket after
                   the freeze, so every hour since would read as a hole and hold the raw table for good. The coverage measure
                   above dropped it at the same read. */
                var legacyQueryStoreFrozen = string.Equals(relation, "query_store_stats", StringComparison.Ordinal)
                    && TimescaleSupport.HoleGateSkipsLegacyQueryStoreHourly(
                        await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, measuredAt, cancellationToken));

                foreach (var target in TimescaleSupport.MaterializationHoleTargets)
                {
                    if (!string.Equals(target.Source, relation, StringComparison.Ordinal))
                    {
                        continue;
                    }

                    if (legacyQueryStoreFrozen && TimescaleSupport.IsLegacyQueryStoreHourly(target.View))
                    {
                        continue;
                    }

                    /* A rollup on RawPurgeUngatedRollups (none today) never holds the raw purge. Every other
                       rollup that reads this raw relation, the io hourlies included, is scanned for a hole. */
                    if (!TimescaleSupport.HoldsRawPurge(target.View))
                    {
                        continue;
                    }

                    var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, target.View, cancellationToken);
                    if (materialization is null)
                    {
                        /* An unresolvable successor (mid-rebuild, renamed, or dropped) is NOT hole-free — the
                           gate cannot tell whether the range it should be covering is intact, so it must not
                           read as clean. Fail closed, same as an Unknown coverage verdict above. */
                        successorUnresolved = true;
                        holeFree = false;
                        break;
                    }

                    /* #7961: a rollup the measure above judged within its own armed retention is scanned only
                       from that horizon. Below it the rollup drops its own buckets, so a scan from the oldest raw
                       chunk would read every one of them as a hole and hold the raw table for good. */
                    var scanFrom = TimescaleSupport.RawPurgeHoleScanFrom(dropFrom, target.View, target.BucketWidth, measure.HorizonCovered, measuredAt);
                    if (!await TimescaleSupport.HoleFreeThroughAsync(
                        connection, target, materialization.Value, scanFrom, dropTo, emptyDeferred, cancellationToken))
                    {
                        holeFree = false;
                        break;
                    }
                }

                if (successorUnresolved)
                {
                    logger.LogInformation(
                        "Raw retention purge for {Relation} did not run this pass — a successor's materialization could not be resolved (mid-rebuild, renamed, or dropped), so coverage cannot be confirmed hole-free.",
                        relation);
                    await TimescaleSupport.RecordRawLastPurgeOutcomeAsync(connection, relation, "gate_unknown", null, null, logger, cancellationToken);
                    continue;
                }

                if (!holeFree)
                {
                    logger.LogInformation(
                        "Raw retention purge for {Relation} did not run this pass — a hole was found in the range about to be dropped.",
                        relation);
                    await TimescaleSupport.RecordRawLastPurgeOutcomeAsync(connection, relation, "hole", null, null, logger, cancellationToken);
                    continue;
                }

                var runClock = Stopwatch.StartNew();
                var outcome = await TimescaleSupport.RunRetentionPurgeJobAsync(connection, jobId, logger, cancellationToken);
                runClock.Stop();
                if (!outcome.Ran)
                {
                    logger.LogInformation(
                        "Raw retention purge for {Relation} did not run this pass — the run itself failed with SqlState {SqlState} (see the warning above naming the timeout or error).",
                        relation, outcome.SqlState ?? "(none)");
                    await TimescaleSupport.RecordRawLastPurgeOutcomeAsync(connection, relation, "run_failed", outcome.SqlState, null, logger, cancellationToken);
                }
                else
                {
                    logger.LogInformation(
                        "Raw retention purge for {Relation} ran this pass — covered, epoch matched the current postmaster start, and no hole in the dropped range.",
                        relation);
                    await TimescaleSupport.RecordRawLastPurgeOutcomeAsync(connection, relation, "ran", null, runClock.ElapsedMilliseconds, logger, cancellationToken);
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                /* #4391: the trigger's own gate check failing partway through (a timeout or error reading
                   coverage, the epoch, chunk ranges, or a successor's holes) is not a routine "not covered
                   this pass" outcome the way the continues above are — it means the gate itself could not
                   answer, so it is logged at Warning rather than Information, and recorded as gate_error so
                   the record distinguishes "the gate said no" from "the gate could not run". The record call
                   is wrapped so a failure recording the outcome never escapes this catch and skips the next
                   relation in the loop. */
                logger.LogWarning(
                    "Raw retention purge for {Relation} did not run this pass — the trigger's own gate check failed: {Message}",
                    relation, ex.Message);

                try
                {
                    await TimescaleSupport.RecordRawLastPurgeOutcomeAsync(
                        connection, relation, "gate_error", (ex as PostgresException)?.SqlState, null, logger, CancellationToken.None);
                }
                catch (Exception recordEx) when (recordEx is not OperationCanceledException)
                {
                    logger.LogDebug("Could not record the gate_error purge outcome for {Relation}: {Message}", relation, recordEx.Message);
                }
            }
        }
    }

    /// <summary>
    /// The #3817 hourly store-object convergence (fleet-level, on the store-maintenance tick, last in the
    /// <see cref="_timescaleAvailable"/> gate): runs the WHOLE <see cref="s_storeObjectConvergence"/> list in order, each step
    /// failure-isolated, and writes the one summary line.
    /// <para>Every step used to run once at service start. Per-item isolation makes one failure invisible and permanent: one
    /// missing continuous aggregate is one rollup family gone, one missing baseline relation is one anomaly family returning an
    /// empty baseline (the provider swallows the 42P01), an un-applied tuning pass puts every composer query back on un-indexed
    /// scans.</para>
    /// <para>One connection, budget and catch here, where the start path uses three: its try blocks carry distinct meanings (the
    /// TimescaleDB latch, the ungated baseline block, un-tuned queries), while this pass has one outcome. The steps' own per-item
    /// isolation still keeps one failed aggregate from costing the others.</para>
    /// <para>Cheap on a converged store: each step is a catalog read plus DDL only where something is missing (<c>if_not_exists</c>,
    /// <c>IF NOT EXISTS</c>, probe-then-create, differ-only <c>alter_job</c>). Two statements are unconditional, the
    /// <c>ALTER TABLE ... SET (timescaledb.compress ...)</c> inside <see cref="TimescaleSupport.ApplyCompressionPolicyAsync"/> and
    /// its <c>collection_log</c> twin, both metadata-only once the reloption exists. The summary line carries the elapsed.</para>
    /// <para>The phase grid does not move: <see cref="TimescaleSupport.RefreshPhaseMinutesFor(string)"/> and
    /// <see cref="TimescaleSupport.TryCompressionPhaseMinutesFor"/> are pure functions of the object name. Two clock-relative
    /// <c>initial_start</c> expressions (the raw compression policy and the aggregate compression band) take their first run from
    /// the pass's clock for a policy the store did not have, the same drift a restart produces, with the same MINUTE slot.</para>
    /// <para>Failure outcomes follow #3812: shutdown quiet, the budget its own WARNING, anything else a WARNING naming the message,
    /// no rethrow. A cut pass leaves unreached steps as they were, and they are idempotent. Not counted by #3013's
    /// swallowed-read counter: this is a maintenance action.</para>
    /// </summary>
    private async Task ConvergeStoreObjectsAsync(CancellationToken cancellationToken, bool timescaleAvailable = true)
    {
        var passClock = Stopwatch.StartNew();
        var convergenceStarted = DateTime.UtcNow;
        var tally = new StoreObjectConvergenceTally();
        using var budget = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        budget.CancelAfter(s_storeObjectConvergenceBudget);

        try
        {
            /* #9858: the first pass after a start leaves out the steps this start's own pass already ran, so one start runs each
               step once. Taken here, so only that first pass skips and every later pass runs the whole list. */
            var ranAtStartup = Interlocked.Exchange(ref _convergedAtStartup, null);
            var selected = SelectHourlyConvergenceSteps(s_storeObjectConvergence, timescaleAvailable, ranAtStartup, out var skippedAsRanAtStartup);
            ConvergenceSelectionObserverForTests?.Invoke(selected.Select(step => step.Name).ToList());

            if (selected.Count > 0)
            {
                await using var connection = await _postgres!.OpenConnectionAsync(StoreSessionNames.StoreConverge, budget.Token);
                foreach (var step in selected)
                {
                    await RunStoreObjectConvergenceStepAsync(connection, step, tally, _logger, budget.Token, hourly: true);
                }
            }

            /* #5574: the perfmon_stats chunk re-group, AFTER the whole list because the "compression policies" step is what
               moves the hypertable to the new grouping first (the re-group does nothing until it has). It is a background
               loop on its own connection and the service's stopping token, not a step: the rewrite of a large store's chunk
               takes minutes, and a step would hold this pass (and the sweep loop that awaits it) for them. Starting it costs
               nothing here (no database work, and nothing when a run is already going); a converged store's run is two
               catalog reads and it ends. Hourly pass only: the start path does not call it, so a restart is not held; the
               first hourly pass, about 30 s after a start (its stamp seeds at MinValue, #3812/#3817), starts it, and
               every hourly pass after. TimescaleDB-gated like the steps that need it. The same loop then recompresses the aggregate
               chunks compressed before their compression-order change (#10007). */
            if (timescaleAvailable)
            {
                StartPerfmonRegroupDrain(cancellationToken);
            }

            /* #10442: the procedure plan locator's catch-up again, when this process's run was cut by its budget or failed, or a locator write
               was lost since it ran, and none is in flight, so a first full walk longer than one budget finishes an hour at a time and a lost
               write heals within the hour. Every store shape; this pass only launches the tracked run and never waits on it. */
            TryRelaunchProcedurePlanLocatorCatchUp(cancellationToken);

            if (selected.Count > 0)
            {
                LogStoreObjectConvergence(tally, passClock.ElapsedMilliseconds, startup: false);
            }
            else
            {
                /* The line stays at Information (#3817): it is the proof the hourly path is wired on this store, in the log window an
                   operator reads after a restart. Every step this pass left out already ran in the start's own pass, so it says it ran none and
                   why (#9858). A step with an hourly delegate of its own never lands here, so the shipped list always runs at least
                   one step and this line is the guard for a list that has none. */
                _logger.LogInformation(
                    "Store object convergence: 0 steps, {Skipped} already ran in this start's own pass (#9858), {DurationMs} ms",
                    skippedAsRanAtStartup, passClock.ElapsedMilliseconds);
            }

            await PassSteps.RecordAsync(
                StorePassSteps.StoreMaintenancePass, "store_object_convergence", convergenceStarted, passClock.Elapsed,
                new StorePassSteps.StepCounts(
                    Built: tally.Steps, Failed: tally.Failed.Count,
                    Detail: tally.Changed.Count == 0 ? "nothing changed" : "changed: " + string.Join(", ", tally.Changed)));
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            /* Shutdown — quiet and expected. The next start's own pass runs every step again. */
        }
        catch (OperationCanceledException) when (budget.IsCancellationRequested)
        {
            await PassSteps.RecordAsync(
                StorePassSteps.StoreMaintenancePass, "store_object_convergence", convergenceStarted, passClock.Elapsed,
                new StorePassSteps.StepCounts(Built: tally.Steps, Failed: tally.Failed.Count), "cut short by its time budget");
            _logger.LogWarning(
                "Store object convergence exceeded its {BudgetSeconds}s budget after {ElapsedMs} ms and was cut short — {Steps} step(s) ran, {Changed} changed, and the steps it had not reached are exactly as they were and are retried next hour (and at the next start). Every step is idempotent, so the next pass resumes at the one this pass was inside rather than redoing the ones behind it. A CONVERGED store answers this pass in well under a second; a store that spends five minutes in it is either building something real for the first time — a first hypertable conversion or a first aggregate on an adopted store — or is too slow to answer its own catalog, and which one it is shows in the per-object lines above.",
                (long)s_storeObjectConvergenceBudget.TotalSeconds, passClock.ElapsedMilliseconds, tally.Steps, tally.Changed.Count);
        }
        catch (Exception ex)
        {
            await PassSteps.RecordAsync(
                StorePassSteps.StoreMaintenancePass, "store_object_convergence", convergenceStarted, passClock.Elapsed,
                new StorePassSteps.StepCounts(Built: tally.Steps, Failed: tally.Failed.Count), ex.Message);
            _logger.LogWarning(
                "Store object convergence could not run after {ElapsedMs} ms — every store object stays exactly as it is (a missing rollup family stays missing, a missing baseline relation keeps returning nothing) until the next hour retries or the service restarts: {Message}",
                passClock.ElapsedMilliseconds, ex.Message);
        }
    }

    /// <summary>The config the last fleet pass ran with (#11404), which the re-group drain reads the store volume's free space through
    /// (<see cref="TryReadStoreFreeBytes"/>). Null before the first pass, which the drain reads as free space that is not known yet.</summary>
    private volatile DarlingConfig? _storeVolumeConfig;

    /// <summary>The perfmon_stats chunk re-group loop (#5574); null until the first hourly pass on a store with TimescaleDB.</summary>
    private PerfmonRegroupDrain? _perfmonRegroupDrain;

    /// <summary>Starts the re-group loop unless one is running. Never throws and does no database work on this thread.</summary>
    private void StartPerfmonRegroupDrain(CancellationToken stoppingToken)
    {
        _perfmonRegroupDrain ??= new PerfmonRegroupDrain(
            token => _postgres!.OpenConnectionAsync(StoreSessionNames.PerfmonRegroup, token), _logger,
            () => _storeVolumeConfig is { } config ? StoreFreeSpace.FromBytes(TryReadStoreFreeBytes(config)) : StoreFreeSpace.NotYetKnown);
        _perfmonRegroupDrain.StartIfIdle(stoppingToken);
    }

    /// <summary>
    /// One SEGMENT of <see cref="s_storeObjectConvergence"/> on the start path (#3817): the steps tagged
    /// <paramref name="stage"/>, in order, on the connection that segment's try block owns. The hourly pass walks the list whole.
    /// <para>No catch of its own: each call site's try decides what a failure there degrades to (the TimescaleDB latch, the
    /// baseline gap, un-tuned queries). A fourth catch would turn a TimescaleDB-block fault into a skipped segment and leave
    /// <c>_timescaleAvailable</c> true.</para>
    /// </summary>
    private async Task RunStoreObjectConvergenceSegmentAsync(
        NpgsqlConnection connection,
        StoreObjectConvergenceStage stage,
        StoreObjectConvergenceTally tally,
        CancellationToken cancellationToken)
    {
        foreach (var step in s_storeObjectConvergence)
        {
            if (step.Stage != stage)
            {
                continue;
            }

            await RunStoreObjectConvergenceStepAsync(connection, step, tally, _logger, cancellationToken);
        }
    }

    /// <summary>
    /// One convergence step, failure-isolated, its outcome recorded in <paramref name="tally"/> (#3817, the #1775 shape). The
    /// one place a step's result is judged, so the start path and the hourly pass agree on changed or failed.
    /// <para>A step that THROWS writes its own WARNING and counts as failed, on top of the step's per-item warnings: those name
    /// one item, this names the step that did not complete (a throw out of
    /// <see cref="TimescaleSupport.EnsureContinuousAggregatesAsync"/> is all twenty). Cancellation is rethrown so the budget and
    /// shutdown reach the pass's own catches.</para>
    /// <para>#5444: after EVERY step, thrown or returned, a connection that is no longer Open is reopened through
    /// <see cref="TimescaleSupport.ReopenBrokenConnectionAsync"/> (#5439), with one warning naming the step. Npgsql closes the
    /// connection on an ERROR in SQLSTATE class XX, 58 or 53, and steps isolate their own statements, so a
    /// <c>DROP MATERIALIZED VIEW ... CASCADE</c> that breaks it inside
    /// <see cref="TimescaleSupport.DropStaleContinuousAggregatesAsync"/> returns normally with it closed. A failed reopen is
    /// logged and never thrown. Cancellation skips the check.</para>
    /// <para><see cref="StoreObjectChangeSignal"/> keeps the changed count honest: only the six steps whose return value IS a
    /// change count contribute, the rest count as steps that ran.</para>
    /// <para>Static and internal, taking its logger: <c>StoreObjectConvergenceStepBehaviourTests</c> drives it with a fake step
    /// across two passes to prove a step that throws is retried on the next.</para>
    /// </summary>
    internal static async Task RunStoreObjectConvergenceStepAsync(
        NpgsqlConnection connection,
        StoreObjectConvergenceStep step,
        StoreObjectConvergenceTally tally,
        ILogger logger,
        CancellationToken cancellationToken,
        bool hourly = false)
    {
        try
        {
            var ensure = hourly && step.HourlyEnsureAsync is not null ? step.HourlyEnsureAsync : step.EnsureAsync;
            var count = await ensure(connection, logger, cancellationToken);
            tally.Steps++;
            tally.Completed.Add(step.Name);
            if (step.Signal == StoreObjectChangeSignal.Delta && count > 0)
            {
                tally.Changed.Add($"{step.Name} {count.ToString(CultureInfo.InvariantCulture)}");
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            tally.Steps++;
            tally.Failed.Add(step.Name);
            logger.LogWarning(
                "Store object convergence step '{Step}' failed — whatever it had not yet ensured stays unbuilt until the next hourly pass or the next start retries it (the step's own lines above name any individual object it did isolate): {Message}",
                step.Name, ex.Message);
        }

        /* #5444: after every step, thrown OR returned, because most steps swallow their own per-statement errors
           and return normally with the connection already closed. A null connection is the behaviour tests' fake. */
        if (connection is not null && connection.State != System.Data.ConnectionState.Open)
        {
            if (await TimescaleSupport.ReopenBrokenConnectionAsync(
                    connection, logger, cancellationToken,
                    "Store object convergence: the store connection is closed and could not be reopened, so this step's successors fail; the next step tries the reopen again: {Message}"))
            {
                logger.LogWarning(
                    "Store object convergence step '{Step}' left the store connection closed; it was reopened so the steps after it still run",
                    step.Name);
            }
        }
    }

    /// <summary>
    /// The ONE line a convergence pass writes on both cadences, whatever it found (#3817, #3756). The
    /// <paramref name="startup"/> switch picks between two literal templates, as
    /// <see cref="TimescaleSupport.EnsureRetentionPoliciesAsync"/>'s pass switch does. A pass that changed nothing still writes
    /// it, since a check whose negative outcome looks like non-execution has not reported. The changed list names the steps
    /// rather than counting them.
    /// </summary>
    private void LogStoreObjectConvergence(StoreObjectConvergenceTally tally, long elapsedMs, bool startup)
    {
        var changed = tally.Changed.Count == 0 ? "none" : string.Join(", ", tally.Changed);
        var failed = tally.Failed.Count == 0 ? "none" : string.Join(", ", tally.Failed);

        if (startup)
        {
            _logger.LogInformation(
                "Store object convergence at startup: {Steps} steps, {Changed} changed ({ChangedNames}), {Failed} failed ({FailedNames}), {ElapsedMs} ms",
                tally.Steps, tally.Changed.Count, changed, tally.Failed.Count, failed, elapsedMs);
        }
        else
        {
            _logger.LogInformation(
                "Store object convergence: {Steps} steps, {Changed} changed ({ChangedNames}), {Failed} failed ({FailedNames}), {ElapsedMs} ms",
                tally.Steps, tally.Changed.Count, changed, tally.Failed.Count, failed, elapsedMs);
        }
    }

    /// <summary>
    /// The #4823 once-a-minute checkpointer sample: one read of the store's cumulative checkpoint sync time, handed to
    /// <see cref="CheckpointSyncSampler"/>, which differences consecutive reads (#9549). Awaited on the main loop under one
    /// short budget, connection wait included. A failure is a Debug line and a skipped minute: the sampler keeps its baseline,
    /// and the next read can only lengthen the difference. Never throws except for the service stopping.
    /// </summary>
    private async Task SampleCheckpointSyncAsync(CancellationToken cancellationToken)
    {
        using var budget = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        budget.CancelAfter(s_checkpointSyncSampleBudget);

        try
        {
            await using var connection = await _postgres!.OpenConnectionAsync(StoreSessionNames.CheckpointSample, budget.Token);
            var syncMs = await StoreSelfMetrics.ReadCheckpointerSyncTimeMsAsync(connection, budget.Token);
            if (syncMs is long sampled)
            {
                _checkpointSyncSampler.Observe(DateTime.UtcNow, sampled);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException
            || (budget.IsCancellationRequested && !cancellationToken.IsCancellationRequested))
        {
            _logger.LogDebug(ex, "checkpoint sync sample failed and was skipped");
        }
    }

    /// <summary>
    /// The #9437 once-a-minute store connection sample, on the checkpointer sample's minute: client backends by role,
    /// application, state and wait type, and the slots left against <c>max_connections</c>
    /// (<see cref="StoreConnectionSamples.CaptureAsync"/>). Awaited on the main loop under its own short budget. A failure is a
    /// Debug line and a skipped minute. Never throws except for the service stopping.
    /// <para>The host load is the managed store's available memory (<see cref="ReadStoreHostLoad"/>) only. A bring-your-own or
    /// compose store passes null, and CPU percent and disk queue are read for no store. Unread columns stay NULL.</para>
    /// </summary>
    private async Task SampleStoreConnectionsAsync(bool managedStore, CancellationToken cancellationToken)
    {
        using var budget = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        budget.CancelAfter(s_checkpointSyncSampleBudget);

        try
        {
            await using var connection = await _postgres!.OpenConnectionAsync(budget.Token);
            await StoreConnectionSamples.CaptureAsync(connection, DateTime.UtcNow, ReadStoreHostLoad(managedStore), budget.Token);
        }
        catch (Exception ex) when (ex is not OperationCanceledException
            || (budget.IsCancellationRequested && !cancellationToken.IsCancellationRequested))
        {
            _logger.LogDebug(ex, "store connection sample failed and was skipped");
        }
    }

    /// <summary>
    /// The #9427 once-a-minute capture of the store's settings: each change against the last capture is a row (old and new
    /// value, source, reload time), and the first capture writes only the baseline. Awaited on the main loop under one short
    /// budget. A failure is a Debug line and a skipped minute. A capture with changes logs only how many changed, never a name
    /// or value, since a setting can hold a credential. Never throws except for the service stopping.
    /// </summary>
    private async Task CaptureStoreSettingChangesAsync(CancellationToken cancellationToken)
    {
        using var budget = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        budget.CancelAfter(s_storeSettingCaptureBudget);

        try
        {
            await using var connection = await _postgres!.OpenConnectionAsync(budget.Token);
            var capture = await StoreSettingChanges.CaptureAsync(connection, budget.Token);
            if (capture.IsBaseline)
            {
                _logger.LogInformation("Store settings baseline captured: {Settings} settings. Changes from here on are recorded.", capture.Stored);
            }
            else if (capture.Changes > 0)
            {
                _logger.LogInformation("Store settings changed: {Changes} setting(s) recorded. get_store_setting_changes lists them.", capture.Changes);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException
            || (budget.IsCancellationRequested && !cancellationToken.IsCancellationRequested))
        {
            _logger.LogDebug(ex, "store setting capture failed and was skipped");
        }
    }

    /// <summary>
    /// What the store's host offers the connection sample (#9437). A managed store runs on the service's own Windows machine,
    /// which <see cref="DarlingStoreHostProfile"/> describes, so its remaining memory is that host's. Any other store, or a
    /// failed read, gives null, never a made-up figure. CPU percent and disk queue stay null: the service has no reader for them.
    /// </summary>
    internal static StoreHostLoad? ReadStoreHostLoad(bool managedStore)
    {
        if (!managedStore || !OperatingSystem.IsWindows())
        {
            return null;
        }

        return DarlingManagedPostgres.TryReadWindowsMemoryStatus(out _, out var available, out _, out _)
            ? new StoreHostLoad(null, available, null)
            : null;
    }

    /// <summary>
    /// The #9439 once-a-minute read of the store's client sessions into <see cref="StoreLockWaits.Shared"/>, so the hourly store
    /// log sweep can name the roles and applications of a lock wait's blocker even after it ended. Its own budget and
    /// connection. A failed read keeps the old map and logs one warning when it starts failing, then Debug. Never throws except
    /// for the service stopping.
    /// </summary>
    private async Task RefreshStoreSessionMapAsync(CancellationToken cancellationToken)
    {
        using var budget = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        budget.CancelAfter(TimeSpan.FromSeconds(StoreLockWaits.PidMapRefreshTimeoutSeconds));

        try
        {
            await using var connection = await _postgres!.OpenConnectionAsync(budget.Token);
            await StoreLockWaits.Shared.RefreshAsync(connection, budget.Token);
            _storeSessionMapFailing = false;
        }
        catch (Exception ex) when (ex is not OperationCanceledException
            || (budget.IsCancellationRequested && !cancellationToken.IsCancellationRequested))
        {
            if (!_storeSessionMapFailing)
            {
                _storeSessionMapFailing = true;
                _logger.LogWarning(
                    "The store session map could not be refreshed, so lock waits keep the last map and may show unresolved roles until it can: {Message}",
                    ex.Message);
            }
            else
            {
                _logger.LogDebug(ex, "store session map refresh failed and was skipped");
            }
        }
    }

    /// <summary>
    /// The cause sentence of the store-log capture's warning (#9333). A 58P01 (UndefinedFile) means the log folder is absent, a
    /// store that keeps no log files, not a missing privilege. A 42501 (InsufficientPrivilege) keeps the privilege text, except
    /// the one PostgreSQL raises for a relative log_directory that leads out of the data directory, which no grant short of
    /// pg_read_server_files reads. Any other fault keeps the privilege text.
    /// </summary>
    /// <summary>The words PostgreSQL's file read refuses a relative path outside the data directory with (genfile.c), for a role
    /// without pg_read_server_files.</summary>
    internal const string RelativePathOutsideDataDirectoryRefusal = "path must be in or below the data directory";

    internal static string StoreLogCaptureFailureCause(Exception ex)
    {
        if (ex is PostgresException { SqlState: PostgresErrorCodes.UndefinedFile })
        {
            return "The store keeps no log files to read (logging_collector is off or the log folder is missing)";
        }

        if (ex is PostgresException { SqlState: PostgresErrorCodes.InsufficientPrivilege } refused
            && refused.MessageText.Contains(RelativePathOutsideDataDirectoryRefusal, StringComparison.Ordinal))
        {
            return "The store's log_directory is a relative path that leads out of the data directory, which PostgreSQL "
                + "reads only for a role that holds pg_read_server_files; set log_directory to an absolute path instead";
        }

        return "Reading the store's own log needs pg_monitor and EXECUTE on pg_read_binary_file; "
            + "a bring-your-own store may not grant them";
    }

    /// <summary>
    /// The read-latency flush, with its own catch so a failed flush costs only this window's histogram rows (#4442). Shared by
    /// the hourly tick and the stop-time flush (#7153). A cancellation the caller's budget caused passes through. The stop-time
    /// flush passes <paramref name="stopNotice"/> (#9794): a store going down with the service gets the unwritten samples added
    /// to it instead of the Warning.
    /// </summary>
    private static async Task FlushReadLatencyAsync(
        ReadLatencyAccumulator readLatency, NpgsqlConnection connection, ILogger logger, CancellationToken budget, StoreStopNotice? stopNotice = null)
    {
        try
        {
            await readLatency.FlushAsync(connection, DateTime.UtcNow, logger, budget);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !budget.IsCancellationRequested)
        {
            if (stopNotice is not null && StoreStopNotice.IsStoreUnavailable(ex))
            {
                stopNotice.NotWritten(ReadLatencySamplesNotWritten);
                return;
            }

            logger.LogWarning("Read-latency flush failed; this hour's histogram rows are dropped: {Message}", ex.Message);
        }
    }

    /* #7153: the stop-time flush's own budget. The host's ShutdownTimeout is its default 30 s, and by the time the collection
       loop reaches this the sweeps (up to s_shutdownDrainBudget) and the other drains have already run, so this stays small:
       it opens one connection and writes a handful of rows, and a store that cannot answer in this long is not going to. */
    internal static readonly TimeSpan ShutdownSampleFlushBudget = TimeSpan.FromSeconds(5);

    /* #9794: what the stop's one line calls each accumulator's samples when the store went down before taking them. */
    private const string CollectorCostSamplesNotWritten = "the collector-cost samples since the last hourly flush";
    private const string ReadLatencySamplesNotWritten = "the read-latency samples since the last hourly flush";

    /// <summary>
    /// #7153: flushes the collector-cost and read-latency samples recorded since the last hourly tick, once, at stop, on a new
    /// store connection. Does nothing when neither accumulator holds a sample. Each failure logs one Warning, and the stop
    /// continues. The budget wording is used only when the budget ran out. The service's own token is already cancelled here, so
    /// the budget runs on its own source.
    /// A second flush inside an hour adds rows: every flush stamps its own microsecond metric_time, and the readers sum them.
    /// <para>#9794: with <paramref name="stopNotice"/>, a store going down with the service
    /// (<see cref="StoreStopNotice.IsStoreUnavailable"/>) is not a flush failure. The samples not taken are added to the notice,
    /// which the worker reports as one Information line for the whole stop, with no Warning. The flush is tried once.</para>
    /// </summary>
    internal static async Task FlushSamplesOnStopAsync(
        NpgsqlDataSource postgres, CollectorCostAccumulator collectorCost, ReadLatencyAccumulator readLatency,
        TimeSpan budgetLimit, ILogger logger, StoreStopNotice? stopNotice = null)
    {
        if (!collectorCost.HasSamples && !readLatency.HasSamples)
        {
            return;
        }

        /* False until the collector-cost flush has run: a failure before that left both accumulators unwritten. */
        var collectorCostTried = false;
        var hadCollectorCost = collectorCost.HasSamples;
        var hadReadLatency = readLatency.HasSamples;
        using var budget = new CancellationTokenSource(budgetLimit);
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.SampleFlush, budget.Token);

            try
            {
                await collectorCost.FlushAsync(connection, DateTime.UtcNow, logger, budget.Token);
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !budget.IsCancellationRequested)
            {
                if (stopNotice is not null && StoreStopNotice.IsStoreUnavailable(ex))
                {
                    stopNotice.NotWritten(CollectorCostSamplesNotWritten);
                }
                else
                {
                    logger.LogWarning("Collector-cost flush at stop failed; the samples since the last hourly flush are dropped: {Message}", ex.Message);
                }
            }

            collectorCostTried = true;
            if (connection.State != ConnectionState.Open)
            {
                await connection.CloseAsync();
                await connection.OpenAsync(budget.Token);

                /* #11529: the reopen starts from the pool's name, so the session is named again. */
                await StoreSessionNames.NameAsync(connection, StoreSessionNames.SampleFlush, budget.Token);
            }

            await FlushReadLatencyAsync(readLatency, connection, logger, budget.Token, stopNotice);
        }
        catch (Exception ex)
        {
            if (!budget.IsCancellationRequested && stopNotice is not null && StoreStopNotice.IsStoreUnavailable(ex))
            {
                /* The connection could not be opened (or opened again after the collector-cost flush lost it), so whatever had not been tried stays unwritten. */
                if (!collectorCostTried && hadCollectorCost)
                {
                    stopNotice.NotWritten(CollectorCostSamplesNotWritten);
                }

                if (hadReadLatency)
                {
                    stopNotice.NotWritten(ReadLatencySamplesNotWritten);
                }
            }
            else if (budget.IsCancellationRequested)
            {
                logger.LogWarning(
                    "Flushing the collector-cost and read-latency samples at stop did not finish within {Seconds:N0}s, so the samples since the last hourly flush are dropped: {Message}",
                    budgetLimit.TotalSeconds, ex.Message);
            }
            else
            {
                logger.LogWarning(
                    "Flushing the collector-cost and read-latency samples at stop failed, so the samples since the last hourly flush are dropped: {Message}",
                    ex.Message);
            }
        }
    }

    /// <summary>
    /// The #2068 store self-metrics sweep (fleet-level, hourly): one <see cref="StoreSelfMetrics"/> run of per-hypertable
    /// size/compression rows (Timescale only, gated on <see cref="_timescaleAvailable"/> INSIDE the sweep so plain-PG stores
    /// still record the dimension and whole-store rows), payload-dimension rows, the whole-store row, and the series' own bounded
    /// retention DELETE. A store hiccup logs and skips this tick, leaving a one-hour gap.
    /// <para>The #3021 <see cref="StoreLogSweep"/>, the #2674 collector-cost flush and the #5097
    /// <see cref="StoreStatementHistory"/> snapshot ride the same tick, connection and one
    /// <see cref="StoreSelfMetrics.SweepTimeoutSeconds"/> linked budget.</para>
    /// </summary>
    private async Task SweepStoreSelfMetricsAsync(CheckpointSyncMax? checkpointLongestSync, CancellationToken cancellationToken)
    {
        /* #2327 review catch: this sweep is AWAITED on the main loop, unlike the fire-and-track
           per-server sweeps — so its worst case stalls per-server dispatch and the disk-pressure and
           compression checks with it. The budget is therefore ONE SweepTimeoutSeconds for the WHOLE
           sweep (a linked CTS), not per statement: worst-case loop block stays ~5 minutes, comparable
           to the old default's 5 x 30s, instead of the 25 minutes five sequential 300s statements
           could take against a genuinely wedged store. The per-statement CommandTimeout inside
           StoreSelfMetrics stays as the belt for callers that pass no token. */
        using var budget = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        budget.CancelAfter(TimeSpan.FromSeconds(StoreSelfMetrics.SweepTimeoutSeconds));

        try
        {
            await using var connection = await _postgres!.OpenConnectionAsync(StoreSessionNames.StoreMetrics, budget.Token);

            /* #3923: its OWN narrow catch, ahead of the store-log capture below and on the same reasoning
               that catch already carries - a PostgresException the store permanently rejects here (catalog
               drift on a bring-your-own TimescaleDB, a revoked privilege) must not cost the store-log
               census or the collector-cost flush below it every hour forever. #3918 was exactly this for
               one statement (a catch-all census failing 42703 on TimescaleDB 2.29+); the sizing pass shared
               the OUTER catch then, so fixing that one statement left the next one the store rejects able to
               take the whole tick down again. Narrower than the capture's catch below: a command TIMEOUT
               still falls through to the outer catch (unchanged one-hour-gap handling), and so does a fault
               that actually broke the connection - a server-REJECTED statement leaves the session idle and
               usable, which is what the two passes after it need. */
            try
            {
                await PassSteps.StepAsync(StorePassSteps.StoreSelfMetricsPass, "store_metrics_sweep", async () =>
                {
                    var rows = await StoreSelfMetrics.SweepAsync(connection, _timescaleAvailable, DateTime.UtcNow, _logger,
                        checkpointLongestSync?.SyncMs, checkpointLongestSync?.SampledUtc, budget.Token);
                    return new StorePassSteps.StepCounts(Built: rows);
                });
            }
            catch (PostgresException ex) when (!PgBaselineProvider.IsCommandTimeout(ex)
                                               && connection.State == ConnectionState.Open)
            {
                _logger.LogError(
                    "Store self-metrics sweep failed ({SqlState}), so this hour's size rows are missing; the "
                    + "store-log census and collector-cost flush on the same tick still run: {Message}",
                    ex.SqlState, ex.Message);
            }

            /* #9415: the service start history's retention, on the same hourly tick. Its own catch: a failed purge costs the passes below nothing. */
            try
            {
                if (_postgres is { } startHistorySource)
                {
                    await ServiceStartHistory.PurgeAsync(startHistorySource, DateTime.UtcNow, budget.Token);
                }
            }
            catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
            {
                /* A store below V307 has no start history to purge. */
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                _logger.LogDebug(ex, "The service start history retention could not run this hour");
            }

            /* #3021: the store reading its OWN server log, on the same hourly tick and the same connection.
               It rides this cadence rather than carrying its own for two reasons. The log grows slowly (a
               production day is ~1,400 entries worth classifying), so an hourly bucket is the finest grain
               the census can honestly report; and sharing the tick makes the two self-telemetry series -
               what the store WEIGHS and what it COMPLAINED about - land on the same timestamp grid, which is
               how they get read side by side.

               ITS OWN catch, unlike the two passes either side of it, and that asymmetry is the point. This
               is the only pass here whose PRIVILEGE is not guaranteed: reading the log needs pg_monitor
               (pg_ls_logdir and the log_directory setting) plus an explicit GRANT on pg_read_binary_file,
               which the managed store's bootstrap superuser has and a bring-your-own store's owner may not
               have given. pg_read_server_files is not needed: PostgreSQL lets a role with EXECUTE read any
               file under the data directory or under an absolute log_directory. The one place it refuses is a
               relative log_directory that leads out of the data directory, and the cause says to make it
               absolute. Sharing the
               outer catch would let that one permanent condition cost the collector-cost flush below it
               every hour forever - a new failure in a pass that was working. Warning rather than Error for
               the same reason: on a store that cannot grant it this repeats hourly and would otherwise
               pollute every "errors in the last hour" count with a condition nobody is going to change.
               The durable record is on the read surface, where get_store_log reports zero captures as
               not_collected and names the privilege. */
            try
            {
                await PassSteps.StepAsync(StorePassSteps.StoreSelfMetricsPass, "store_log_capture", async () =>
                {
                    var captures = await StoreLogSweep.SweepAsync(connection, DateTime.UtcNow, _logger, budget.Token);
                    return new StorePassSteps.StepCounts(Built: captures.Count);
                });
                _storeLogCaptureNotice.Succeeded();
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                if (!_storeLogCaptureNotice.ShouldWarn(ex))
                {
                    _logger.LogDebug("Store log capture is still unavailable: {Message}", ex.Message);
                }
                else if (StoreLogCaptureNotice.IsStoreSideCause(ex))
                {
                    _logger.LogWarning(
                        "Store log capture failed, so this hour's store-log census is missing (get_store_log "
                        + "reports the capture gap). {Cause}: {Message}. Capture needs logging_collector on, a "
                        + "log_directory that is absolute or inside the data directory, and a store login that holds "
                        + "pg_monitor and EXECUTE on pg_read_binary_file(text, bigint, bigint). "
                        + "This is said once per service start: the same cause repeats at Debug until it changes.",
                        StoreLogCaptureFailureCause(ex), ex.Message);
                }
                else
                {
                    _logger.LogWarning(
                        "Store log capture failed, so this hour's store-log census is missing (get_store_log "
                        + "reports the capture gap). {Cause}: {Message}",
                        StoreLogCaptureFailureCause(ex), ex.Message);
                }
            }

            /* #3971: Npgsql closes THIS connection outright on the capture's ERROR rather than leaving it
               idle-but-usable - reproduced against a plain PostgreSQL 18.4 store on Npgsql 10.0.3, where a
               pg_ls_dir fault (58P01) takes connection.State straight to Closed. The re-mask and the
               collector-cost flush below run on this SAME connection, so a store that cannot grant the
               capture's privilege, or has no log directory at all (the Linux compose store's shape), lost
               both of them every hour before this - get_collector_cost never got a row however long that
               store ran. Reopened rather than swapped for a fresh one: this connection came from the pool
               through _postgres, so OpenAsync pulls a new physical connection under the same object the
               `await using` above already owns and disposes. A capture that succeeded, or failed WITHOUT
               closing the connection, finds it already Open here and this is a no-op. */
            if (connection.State != ConnectionState.Open)
            {
                /* A Broken connection must be closed before it can open again; closing a Closed one is a no-op. */
                await connection.CloseAsync();
                await connection.OpenAsync(budget.Token);
                await StoreSessionNames.NameAsync(connection, StoreSessionNames.StoreMetrics, budget.Token);
            }

            /* #3915, #3944: rows stored before this build kept their entries whole (an ERROR's STATEMENT line with
               its literals), for the capture's 400-day retention. Their SQL is normalized one bounded slice per
               tick until the table's end, then not again this process; a new capture is normalized on write. Its
               own catch, like the capture's, and its own time cap (#3920's review): neither a failure nor a slow
               slice may cost the collector-cost flush below. */
            if (!_storeLogRemaskDone)
            {
                using var remaskBudget = CancellationTokenSource.CreateLinkedTokenSource(budget.Token);
                remaskBudget.CancelAfter(StoreLogSweep.RemaskSliceBudget);
                try
                {
                    var (next, examined, rewritten) = await StoreLogSweep.RemaskStoredEventsAsync(
                        connection, _storeLogRemaskCursor, remaskBudget.Token);
                    _storeLogRemaskCursor = next;
                    _storeLogRemaskDone = next is null;
                    if (rewritten > 0)
                    {
                        _logger.LogInformation(
                            "Store log: re-masked {Rewritten} of {Examined} stored row(s) captured before this build, so their SQL literals no longer reach get_store_log and their messages group by shape{Remaining}.",
                            rewritten, examined, next is null ? "" : "; the rest follow on the next hourly passes");
                    }
                }
                catch (Exception ex) when (ex is not OperationCanceledException
                    || (remaskBudget.IsCancellationRequested && !budget.IsCancellationRequested))
                {
                    _logger.LogWarning(
                        "Store log: re-masking rows captured before this build failed, and is retried next hour: {Message}",
                        ex.Message);
                }
            }

            /* #4012: PostgreSQL deadlock reports stored before #4005 keep their SQL raw, with a hash over the raw
               graph, for pg_deadlocks' 90 days, and a deadlock alert fired before it keeps the same in its history
               row, and an analysis finding its exemplars. Every read normalizes them; a direct SELECT does not.
               Page after page until the slice's own cap (#4012's review: a page an hour took about 11 days for the
               reports alone), alerts, then reports, then findings, with the store-log slice's own-catch, own-cap
               posture: neither a failure nor a slow slice may cost the collector-cost flush below. RunAsync ends
               quietly on its cap and keeps each walk's cursor; a stage's own failures are counted and logged there.
               Gated on Pending, not Done (#4036's round-2 review, finding 1): a stage that gave up counts as done,
               and RunAsync is where it is tried again a day later, so it must still be called. */
            if (_pgDeadlockRemask.Pending)
            {
                if (connection.State != ConnectionState.Open)
                {
                    await connection.CloseAsync();
                    await connection.OpenAsync(budget.Token);
                    await StoreSessionNames.NameAsync(connection, StoreSessionNames.StoreMetrics, budget.Token);
                }

                /* #4012's review, finding 1: no key is no reason to skip the pass. The key file can be unusable for
                   good (an untrusted directory or ACL, an unreadable file, DPAPI after the service moved machines),
                   and the reports, alerts, findings and finding alerts need no key; only the alert-key stage waits
                   for one, and RunAsync says so once. */
                using var remaskBudget = CancellationTokenSource.CreateLinkedTokenSource(budget.Token);
                remaskBudget.CancelAfter(PgDeadlockRemask.SliceBudget);
                try
                {
                    await PgDeadlockRemask.RunAsync(connection, _pgDeadlockRemask, _pgDeadlockRemaskKey, _logger, remaskBudget.Token, StoreSessionNames.StoreMetrics);
                }
                catch (Exception ex) when (ex is not OperationCanceledException
                    || (remaskBudget.IsCancellationRequested && !budget.IsCancellationRequested))
                {
                    _logger.LogWarning(
                        "PostgreSQL deadlocks: re-masking alerts, reports and findings stored before this build failed, and is retried next hour: {Message}",
                        ex.Message);
                }
            }

            /* The deadlock text an earlier build's pass rewrote is brought to the current rules once per store
               (PgDeadlockRemask.RulesVersion); it does not wait for the pass above, and the store's marker keeps it
               from running again. Its own slice budget and catch, as the pass above has. */
            if (_pgDeadlockRemask.RepairPending)
            {
                if (connection.State != ConnectionState.Open)
                {
                    await connection.CloseAsync();
                    await connection.OpenAsync(budget.Token);
                    await StoreSessionNames.NameAsync(connection, StoreSessionNames.StoreMetrics, budget.Token);
                }

                using var repairBudget = CancellationTokenSource.CreateLinkedTokenSource(budget.Token);
                repairBudget.CancelAfter(PgDeadlockRemask.SliceBudget);
                try
                {
                    await PgDeadlockRemask.RunRepairAsync(connection, _pgDeadlockRemask, _logger, repairBudget.Token, StoreSessionNames.StoreMetrics);
                }
                catch (Exception ex) when (ex is not OperationCanceledException
                    || (repairBudget.IsCancellationRequested && !budget.IsCancellationRequested))
                {
                    _logger.LogWarning(
                        "PostgreSQL deadlocks: repairing stored deadlock text failed, and is retried next hour: {Message}",
                        ex.Message);
                }
            }

            /* #5097: the store's own statement history, on this same hourly tick so it lands on the census' grid.
               ITS OWN catch, and a Warning once: a store whose owner cannot run the reader function (a bring-your-own
               store without the extension) repeats the same failure hourly, and none of it may cost the
               collector-cost or read-latency flush below. A snapshot that fails rolls back whole, so the baseline
               and the history never disagree. */
            if (connection.State != ConnectionState.Open)
            {
                await connection.CloseAsync();
                await connection.OpenAsync(budget.Token);
                await StoreSessionNames.NameAsync(connection, StoreSessionNames.StoreMetrics, budget.Token);
            }

            /* Its own slice of the budget, like the re-mask above: seven commands at 60 s each could otherwise use the
               whole sweep budget and a cancellation here would skip the flushes below. A slice that expired while the
               budget did not is a failed pass like any other; only the budget itself ends the sweep. */
            using var historyBudget = CancellationTokenSource.CreateLinkedTokenSource(budget.Token);
            historyBudget.CancelAfter(StoreStatementHistory.SliceBudget);
            try
            {
                await PassSteps.StepAsync(StorePassSteps.StoreSelfMetricsPass, "store_statement_history", async () =>
                {
                    var snapshot = await StoreStatementHistory.SnapshotAsync(connection, DateTime.UtcNow, _logger, historyBudget.Token);
                    return new StorePassSteps.StepCounts(Built: snapshot.StatementsKept, Detail: snapshot.Outcome);
                });
                _storeStatementHistoryWarned = false;
            }
            catch (Exception ex) when (ex is not OperationCanceledException
                || (historyBudget.IsCancellationRequested && !budget.IsCancellationRequested))
            {
                var sqlState = (ex as PostgresException)?.SqlState ?? "n/a";
                if (_storeStatementHistoryWarned)
                {
                    _logger.LogDebug("Store statement history is still failing (SqlState {SqlState}): {Message}", sqlState, ex.Message);
                }
                else
                {
                    _logger.LogWarning(
                        "Store statement history failed (SqlState {SqlState}), so this hour's per-statement deltas are missing: {Message}",
                        sqlState, ex.Message);
                    _storeStatementHistoryWarned = true;
                }
            }

            /* The flush runs on this same connection, which a canceled slice above can leave closed. */
            if (connection.State != ConnectionState.Open)
            {
                await connection.CloseAsync();
                await connection.OpenAsync(budget.Token);
                await StoreSessionNames.NameAsync(connection, StoreSessionNames.StoreMetrics, budget.Token);
            }

            /* #2674: reuse the same hourly connection and budget — one aggregate row per (server, collector)
               for the window, plus the accumulator's own bounded retention DELETE. */
            await PassSteps.StepAsync(StorePassSteps.StoreSelfMetricsPass, "collector_cost_flush", async () =>
            {
                await _collectorCost.FlushAsync(connection, DateTime.UtcNow, _logger, budget.Token);
                return default(StorePassSteps.StepCounts);
            });

            /* #4442 scope 2: the read-latency flush runs on the SAME tick, isolated from collector_cost's own
               failure — a bad read-latency flush must not cost the collector_cost series its hourly row, and
               vice versa (collector_cost's own catch above already isolates it from everything ABOVE this
               line). */
            /* #5506 part 3: the long-read table is rebuilt BEFORE the flush drains this hour's samples, so it reads them
               from memory and the stored hours from the table, and counts each once. A failed rebuild keeps the last one
               and never costs the flush. */
            if (_readAdmission is not null)
            {
                /* Its own slice of the budget, like the history above: the scan reads seven days, and a canceled slice must
                   not cancel the flush below, which the same connection then runs. */
                var readAdmission = _readAdmission;
                await ReadAdmission.RunRebuildSliceAsync(
                    token => readAdmission.RefreshAsync(connection, _readLatency, token),
                    ReadAdmission.RebuildSliceBudget, _logger, budget.Token);

                /* A canceled slice can leave the connection closed or broken. */
                if (connection.State != ConnectionState.Open)
                {
                    await connection.CloseAsync();
                    await connection.OpenAsync(budget.Token);
                    await StoreSessionNames.NameAsync(connection, StoreSessionNames.StoreMetrics, budget.Token);
                }
            }

            await FlushReadLatencyAsync(_readLatency, connection, _logger, budget.Token);

            /* #5810: the hourly rollup get_collection_health reads for its closed hours. Last on the tick and in its own slice
               of the budget, so its first pass after the upgrade (a backfill of the whole window) cannot cost the flushes
               above their rows. A failed or canceled pass loses nothing: the next one starts from the newest rolled hour,
               and the read takes the hours after it from the raw log. */
            if (connection.State != ConnectionState.Open)
            {
                await connection.CloseAsync();
                await connection.OpenAsync(budget.Token);
                await StoreSessionNames.NameAsync(connection, StoreSessionNames.StoreMetrics, budget.Token);
            }

            using var hourlyBudget = CancellationTokenSource.CreateLinkedTokenSource(budget.Token);
            hourlyBudget.CancelAfter(CollectionLogHourly.PassSliceBudget);
            try
            {
                await PassSteps.StepAsync(StorePassSteps.StoreSelfMetricsPass, "collection_log_hourly", async () =>
                {
                    var rolled = await CollectionLogHourly.RollUpAsync(connection, DateTime.UtcNow, _logger, hourlyBudget.Token);
                    return CollectionLogHourlyStepCounts(rolled);
                });
            }
            catch (Exception ex) when (ex is not OperationCanceledException
                || (hourlyBudget.IsCancellationRequested && !budget.IsCancellationRequested))
            {
                _logger.LogWarning(
                    "Collection log hourly rollup failed (SqlState {SqlState}); the next pass retries from the newest rolled hour: {Message}",
                    (ex as PostgresException)?.SqlState ?? "n/a", ex.Message);
            }

            /* #11247: the per-day counts the Daily Summary reads, after the hourly rollup they sum. Their own step in their own slice of
               the budget: the first pass after the upgrade reads the raw log for every day older than the hourly table, and a slice that
               runs out there must not fail the hourly step above, whose counts are already recorded. */
            if (connection.State != ConnectionState.Open)
            {
                await connection.CloseAsync();
                await connection.OpenAsync(budget.Token);
                await StoreSessionNames.NameAsync(connection, StoreSessionNames.StoreMetrics, budget.Token);
            }

            await RunCollectionLogDailyStepAsync(PassSteps, connection, CollectionLogDaily.PassSliceBudget, DateTime.UtcNow, _logger, budget.Token);

            /* #8549: the hourly summary of job_history's categories the Job History Category list reads. After the collection log's pass and in
               its own slice, for the same reason: its first passes after the upgrade backfill a few days of history each, and a slow one must not
               cancel the flushes above. A failed or canceled pass rolls its transaction back, so the coverage row never names rows the table
               does not hold, and the next pass retries; the list falls back to the raw read until the summary covers its window. */
            if (connection.State != ConnectionState.Open)
            {
                await connection.CloseAsync();
                await connection.OpenAsync(budget.Token);
                await StoreSessionNames.NameAsync(connection, StoreSessionNames.StoreMetrics, budget.Token);
            }

            using var categoryBudget = CancellationTokenSource.CreateLinkedTokenSource(budget.Token);
            categoryBudget.CancelAfter(JobHistoryCategoryHourly.PassSliceBudget);
            try
            {
                await PassSteps.StepAsync(StorePassSteps.StoreSelfMetricsPass, "job_history_category_hourly", async () =>
                {
                    var rows = await JobHistoryCategoryHourly.RollUpAsync(connection, DateTime.UtcNow, _logger, categoryBudget.Token);
                    return new StorePassSteps.StepCounts(Built: rows);
                });
            }
            catch (Exception ex) when (ex is not OperationCanceledException
                || (categoryBudget.IsCancellationRequested && !budget.IsCancellationRequested))
            {
                _logger.LogWarning(
                    "Job history category summary pass failed (SqlState {SqlState}); the next pass retries and the Category list reads job_history until it has caught up: {Message}",
                    (ex as PostgresException)?.SqlState ?? "n/a", ex.Message);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            /* Shutdown — quiet and expected. */
        }
        catch (Exception ex)
        {
            /* #2317: a command TIMEOUT and a genuine fault are the same Npgsql message here ("Exception
               while reading from stream" — the #2294 lesson), and on the dogfood box that costume produced
               ~5 fake network-fault ERRORs a day. Name each cause; both are one-hour series gaps that
               self-heal on the next tick. The budget CTS surfaces as OperationCanceledException — with
               the SERVICE token untripped that can only be the sweep budget, so it takes the timeout
               arm too. */
            /* NOT counted by #3013's swallowed-read counter, in either arm: this sweep WRITES the
               self-metrics series. No alert is judged on its result — the store self-alerts read their own
               evidence in EvaluateCompressionJobHealthAsync, which IS counted. */
            if (PgBaselineProvider.IsCommandTimeout(ex) || (ex is OperationCanceledException && budget.IsCancellationRequested))
            {
                _logger.LogError(
                    "Store self-metrics sweep did not finish within its {Timeout}s command timeout — this tick's metrics are skipped and the series gains a one-hour gap (the store side logs this as 'canceling statement due to user request'). If it repeats, the store's sizing queries have outgrown the timeout: {Message}",
                    StoreSelfMetrics.SweepTimeoutSeconds, ex.Message);
            }
            else
            {
                _logger.LogError(ex, "Store self-metrics sweep failed: {Message}", ex.Message);
            }
        }
    }

    /// <summary>
    /// #11247: the <c>collection_log_daily</c> step of <see cref="SweepStoreSelfMetricsAsync"/>, in its own slice
    /// (<paramref name="slice"/>) of the sweep budget (<paramref name="budgetToken"/>) so the hourly step before it never sees
    /// its failure. Each missing day is its own autocommit statement, so a slice that runs out keeps the days stored and the next
    /// pass stores the rest. A slice that runs out or a store error is logged and the sweep goes on. The sweep's own budget or
    /// shutdown is not swallowed. The step's row counts rows stored (<c>Built</c>) and trimmed (<c>Removed</c>).
    /// </summary>
    internal static async Task RunCollectionLogDailyStepAsync(
        StorePassSteps.Recorder passSteps, NpgsqlConnection connection, TimeSpan slice, DateTime nowUtc, ILogger logger, CancellationToken budgetToken)
    {
        using var dailyBudget = CancellationTokenSource.CreateLinkedTokenSource(budgetToken);
        dailyBudget.CancelAfter(slice);
        try
        {
            await passSteps.StepAsync(StorePassSteps.StoreSelfMetricsPass, "collection_log_daily", async () =>
            {
                var rolled = await CollectionLogDaily.RollUpAsync(connection, nowUtc, logger, dailyBudget.Token);
                return new StorePassSteps.StepCounts(Built: rolled.RowsStored, Removed: rolled.RowsTrimmed);
            });
        }
        catch (Exception ex) when (ex is not OperationCanceledException
            || (dailyBudget.IsCancellationRequested && !budgetToken.IsCancellationRequested))
        {
            logger.LogWarning(
                "Collection log daily rollup failed (SqlState {SqlState}); the next pass stores the days it lacks: {Message}",
                (ex as PostgresException)?.SqlState ?? "n/a", ex.Message);
        }
    }
}
