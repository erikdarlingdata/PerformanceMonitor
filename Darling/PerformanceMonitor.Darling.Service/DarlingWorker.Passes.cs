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
    /// #4130: the launch decision for the daily retention purge, tracked in <see cref="_purgeTask"/> and never awaited (an inline
    /// purge stops all server sweeps). A launch advances <c>_nextPurgeUtc</c>, and a running purge leaves it so the next tick retries.
    /// <para>#4825: the slot is shared with <c>purge_now</c> (<see cref="TryStartPurgeNow"/>), so check and set run under
    /// <c>_purgeTaskLock</c>.</para>
    /// </summary>
    internal bool TryStartScheduledPurge(
        DateTime nowUtc, Func<CancellationToken, Task> startPurge, CancellationToken stoppingToken)
    {
        /* #4732: the stamp below is written as now + s_purgeInterval, so that is the span. */
        if (!StampIsDue(_nextPurgeUtc, s_purgeInterval, nowUtc))
        {
            return false;
        }

        lock (_purgeTaskLock)
        {
            if (_purgeTask is { IsCompleted: false })
            {
                _logger.LogInformation(
                    "a retention purge (the previous daily run, or a manual purge_now) was still running at the "
                    + "daily purge's next scheduled time — skipping this launch; it will be retried on the next "
                    + "tick once the current run completes");
                return false;
            }

            _nextPurgeUtc = nowUtc + s_purgeInterval;
            _purgeTask = RunTrackedAsync(startPurge, stoppingToken);
            return true;
        }
    }

    /// <summary>
    /// How soon after a budget-stopped retention pass ends the next pass is due (#5592). The launch stamps the next pass a
    /// whole <see cref="s_purgeInterval"/> out, so a drain the wall budget stopped would wait a day for the rest.
    /// </summary>
    internal static readonly TimeSpan PurgeContinuationDelay = TimeSpan.FromHours(1);

    /// <summary>
    /// #5592 (#4732): the earlier of two absolute due times. Both are stamps, so a wall clock that stepped backwards leaves a
    /// far-future stamp that is replaced, and the continuation is still due within <see cref="PurgeContinuationDelay"/>.
    /// </summary>
    internal static DateTime SoonerStamp(DateTime firstUtc, DateTime secondUtc) =>
        firstUtc <= secondUtc ? firstUtc : secondUtc;

    /// <summary>
    /// #5592: called when the retention sweep returns. When it stopped on its wall budget with tables left, <c>_nextPurgeUtc</c>
    /// moves to the sooner of itself and <paramref name="endUtc"/> plus <see cref="PurgeContinuationDelay"/>. Otherwise it is left
    /// alone. Set under <c>_purgeTaskLock</c>. Returns whether the stamp was pulled in.
    /// </summary>
    internal bool NotePurgePassEnded(PurgeSummary summary, DateTime endUtc)
    {
        if (!summary.StoppedOnBudget)
        {
            return false;
        }

        var continueAtUtc = endUtc + PurgeContinuationDelay;
        lock (_purgeTaskLock)
        {
            var sooner = SoonerStamp(_nextPurgeUtc, continueAtUtc);
            if (sooner == _nextPurgeUtc)
            {
                return false;
            }

            _nextPurgeUtc = sooner;
        }

        _logger.LogInformation(
            "Retention purge stopped on its time budget with {TablesLeft} table(s) left; the next pass is due at {DueUtc:O} instead of waiting for the daily time",
            summary.TablesLeftOnBudget, continueAtUtc);
        return true;
    }

    /// <summary>
    /// #4825: the <c>purge_now</c> launch decision. Uses the daily purge's slot (<see cref="_purgeTask"/>), replying
    /// <c>started: false, alreadyRunning: true</c> when busy, and leaves <c>_nextPurgeUtc</c> alone (<see cref="NotePurgePassEnded"/>).
    /// <para><c>startedAtUtc</c> is on the clock of the run's <c>collection_time</c>, and the viewer reads totals back from it.
    /// <paramref name="stoppingToken"/> must be the SERVICE's token: the per-command token cancels the purge once the command
    /// reports.</para>
    /// </summary>
    internal CommandOutcome TryStartPurgeNow(
        Func<CancellationToken, Task> startPurge, int? customRetentionDays, CancellationToken stoppingToken)
    {
        DateTime startedAtUtc;
        lock (_purgeTaskLock)
        {
            if (_purgeTask is { IsCompleted: false })
            {
                _logger.LogInformation(
                    "purge_now: a retention purge (the daily run, or an earlier purge_now) is already running — starting nothing");
                return new CommandOutcome(
                    true,
                    "purge already running",
                    JsonSerializer.Serialize(new { success = true, started = false, alreadyRunning = true, customRetentionDays }));
            }

            /* #4825: taken before the purge starts, so every record it writes is stamped at or after this. Naive
               UTC (Kind Unspecified), the form collection_time is stored in. */
            startedAtUtc = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
            _purgeTask = RunTrackedAsync(startPurge, stoppingToken);
        }

        return new CommandOutcome(
            true,
            "purge started",
            JsonSerializer.Serialize(new
            {
                success = true,
                started = true,
                customRetentionDays,
                startedAtUtc = startedAtUtc.ToString("o", CultureInfo.InvariantCulture),
            }));
    }

    /// <summary>
    /// The hourly store-maintenance tick's launcher (#4970): one tracked task at a time. A still-running previous tick skips this
    /// hour, since the caller already advanced the due stamp and the :30 phase the compression read needs must hold (#3575).
    /// </summary>
    internal bool TryStartStoreMaintenanceTick(Func<CancellationToken, Task> runTick, CancellationToken stoppingToken)
    {
        if (_storeMaintenanceTick is { IsCompleted: false })
        {
            _logger.LogWarning(
                "the previous hourly store-maintenance tick was still running at this tick's due time — skipping this hour; the next due time keeps its :30 phase");
            return false;
        }

        _storeMaintenanceTick = RunTrackedTickAsync("hourly store-maintenance tick", runTick, stoppingToken);
        return true;
    }

    /// <summary>
    /// The fleet-level self-alert step's launcher (#8244): one tracked step, never awaited by the launch loop, so a destination held by
    /// pacing or an HTTP 429 never delays a collection launch. A tick that finds it running starts none. One Warning once it outruns
    /// the alert cadence.
    /// </summary>
    internal bool TryStartFleetSelfAlertStep(Func<CancellationToken, Task> step, CancellationToken stoppingToken)
    {
        if (_fleetSelfAlertStep is { IsCompleted: false })
        {
            var runningFor = SelfAlertPassClock() - _fleetSelfAlertStepStartedUtc;
            if (!_fleetSelfAlertStepOverranWarned && runningFor > s_alertSweepInterval)
            {
                _fleetSelfAlertStepOverranWarned = true;
                _logger.LogWarning(
                    "the previous fleet self-alert step has been running for {RunningFor:F0}s, longer than the {Cadence:F0}s alert cadence, so this tick starts no second one; collection launches are not waiting on it, and the next tick after it ends starts a new step",
                    runningFor.TotalSeconds, s_alertSweepInterval.TotalSeconds);
            }

            return false;
        }

        _fleetSelfAlertStepOverranWarned = false;
        _fleetSelfAlertStepStartedUtc = SelfAlertPassClock();
        _fleetSelfAlertStep = RunTrackedTickAsync("fleet self-alert step", step, stoppingToken);
        return true;
    }

    /// <summary>The fleet self-alert step in flight, for tests that wait for it to end.</summary>
    internal Task? FleetSelfAlertStepForTests => _fleetSelfAlertStep;

    /// <summary>#8244: a copy of the server list taken under <c>_serversLock</c>, for a reader that runs off the launch loop
    /// while the loop's reload adds and removes servers.</summary>
    internal ServerLoopState[] SnapshotFleet(List<ServerLoopState> servers)
    {
        lock (_serversLock)
        {
            return servers.ToArray();
        }
    }

    /// <summary>Test seam: stands in for the custom-rule health check and reconcile, and receives the fleet the step read.</summary>
    internal Func<IReadOnlyList<ServerLoopState>, CancellationToken, Task>? CustomAlertHealthOverride { get; set; }

    /// <summary>The custom-rule half of the fleet self-alert step over the fleet snapshot: the #3304 rule-health check, then the
    /// #3305 state reconcile. Only reached when both evaluators are non-null (guarded at the call site).</summary>
    internal async Task RunCustomAlertHealthAsync(IReadOnlyList<ServerLoopState> fleet, CancellationToken stoppingToken)
    {
        if (CustomAlertHealthOverride is { } evaluate)
        {
            await evaluate(fleet, stoppingToken);
            return;
        }

        await EvaluateCustomAlertRuleHealthAsync(fleet, stoppingToken);
        await ReconcileCustomAlertStateAsync(fleet, stoppingToken);
    }

    /// <summary>
    /// The fleet self-alert step's body (#8244): the fleet-level evaluations the collection launch loop used to await
    /// inline, unchanged, each on its own due stamp. Runs off the loop through <see cref="TryStartFleetSelfAlertStep"/>.
    /// </summary>
    private async Task RunFleetSelfAlertStepAsync(
        DarlingConfig config,
        List<ServerLoopState> servers,
        MuteRuleService muteRuleService,
        ExternalAlertStore externalAlertStore,
        ManagedConfWriteResult? managedConfWriteResult,
        bool managedUsedLastGoodConf,
        ManagedConfMigrationOutcome? managedConfVerification,
        CancellationToken stoppingToken)
    {
        /* #8244: the loop's reload adds and removes servers under _serversLock on every pass (ReconcileServers), and this
           step runs off that thread, so it reads a copy taken under the lock, as the per-server pass does, and never the
           live list: a reload during the step changes nothing the step is walking, and a server that is still monitored is
           never read as gone. */
        var fleet = SnapshotFleet(servers);
        _storeVolumeConfig = config;

        /* Stage 4 fleet-level self-alert: the store disk-pressure backstop. The daily purge is the ONLY
           other maintenance cadence and it is purely time-based (no disk-free check), so on its own the
           store can still fill between purges — this edge-fired condition is the flagship-appropriate
           backstop. Own slow cadence; the master alerts gate + edge-trigger live inside the evaluator. */
        /* #4732: the stamp below is written as now + s_diskCheckInterval, so that is the span. */
        if (StampIsDue(_nextDiskCheckUtc, s_diskCheckInterval, DateTime.UtcNow))
        {
            _nextDiskCheckUtc = DateTime.UtcNow.Add(s_diskCheckInterval);
            await EvaluateStoreDiskPressureAsync(config, stoppingToken);
        }

        /* #7368: autovacuum falling behind on the service's own store. One statement against the store once an hour
           (pg_stat_user_tables, pg_class, pg_stat_activity). The alert needs two true reads in a row, so this cadence is
           the 2-hour hold. Failure-isolated inside EvaluateAutovacuumBehindAsync, which also gates on the master switch. */
        /* #4732: the stamp below is written as now + s_autovacuumCheckInterval, so that is the span. */
        if (_selfAlerts is not null && _postgres is not null
            && StampIsDue(_nextAutovacuumCheckUtc, s_autovacuumCheckInterval, DateTime.UtcNow))
        {
            _nextAutovacuumCheckUtc = DateTime.UtcNow.Add(s_autovacuumCheckInterval);
            await _selfAlerts.EvaluateAutovacuumBehindAsync(
                _postgres, config.Postgres.Managed && OperatingSystem.IsWindows(), stoppingToken);

            /* #8950: on the same hourly cadence, store tables past their autovacuum start point with no vacuum in 24 hours, or with
               autovacuum cancelled repeatedly. One catalog read plus one day of one store log class, bounded by the MCP read
               deadline. Also two true reads in a row, failure-isolated and gated on the master switch inside. */
            await _selfAlerts.EvaluateVacuumStalledAsync(
                _postgres, config.Postgres.Managed && OperatingSystem.IsWindows(), stoppingToken);

            /* #9000: the store and each object against their own growth baseline. It runs under _nextAutovacuumCheckUtc. The sizes it reads are written by
               SweepStoreSelfMetricsAsync on its own cadence, so the two stamps drift and a day can lack a sample near an anchor (the read allows 3 hours). */
            await _selfAlerts.EvaluateStoreGrowthAsync(_postgres, TryReadStoreFreeBytes(config), stoppingToken);
        }

        /* #3304: the custom-alert-rule integrity check. A stored rule silently stops compiling when a
           measure drifts out of the catalog (the incremental pg_* buildout), and a rule can compile yet
           never fire (scope resolves to no monitored server, or its measure is always-NULL). Nobody
           "opens" a rule, so a silent gap = an alert an operator believes is armed. Fleet-level, own slow
           cadence; both evaluators are null on deployments without a viewer pool, and each Evaluate* half
           is failure-isolated so a throw never stops the fleet loop. */
        /* #4732: the stamp below is written as now + s_customAlertHealthInterval, so that is the span. */
        if (_customAlertEvaluator is not null && _selfAlerts is not null
            && StampIsDue(_nextCustomAlertHealthCheckUtc, s_customAlertHealthInterval, DateTime.UtcNow))
        {
            _nextCustomAlertHealthCheckUtc = DateTime.UtcNow.Add(s_customAlertHealthInterval);
            /* #3305: on the same cadence, the persisted state is reconciled — force-resolve + clean the state of
               disabled rules (which the enabled-only sweep would orphan) and of servers that have left a
               rule's scope. A deleted rule's resolution is sent by _teardownResolutions below (its state cascades away). */
            await RunCustomAlertHealthAsync(fleet, stoppingToken);
        }

        /* #3306: a mute rule that has outlived its reason. A mute is a deliberate blind spot, and this is
           the only surface that reports one exists, how old it is, and whether it will ever expire —
           otherwise the only way to find one is to already suspect it and call get_mute_rules. Without it
           a rule created to stop a false-positive flood keeps suppressing the alert after the fix ships,
           and the symptom is silence. Judged on the CONJUNCTION (still in force, no expiry, past every expiry the
           product offers), never on permanence alone, which the dialog offers on purpose. Reads the live
           MuteRuleService cache the engine matches against — so it sees exactly what is suppressing
           alerts right now, and needs no store read of its own. Fleet-level, own slow cadence; the
           Evaluate* wrapper is failure-isolated so a throw never stops the fleet loop. */
        /* #4732: the stamp below is written as now + s_staleMuteCheckInterval, so that is the span. */
        if (_selfAlerts is not null && StampIsDue(_nextStaleMuteCheckUtc, s_staleMuteCheckInterval, DateTime.UtcNow))
        {
            _nextStaleMuteCheckUtc = DateTime.UtcNow.Add(s_staleMuteCheckInterval);
            await _selfAlerts.EvaluateStaleMuteRulesAsync(muteRuleService, stoppingToken);
        }

        /* #5654: external alerts the drain gave up on (expired, interrupted or failed every send). A source that queues
           an alert believes it was delivered, and nothing else reports that it was not. The count is one store read per
           tick; a failed read holds the standing alert rather than resolving it. Fleet-level, own slow cadence; the
           Evaluate* wrapper is failure-isolated so a throw never stops the fleet loop. */
        /* #4732: the stamp below is written as now + s_externalAlertsCheckInterval, so that is the span. */
        if (_selfAlerts is not null && StampIsDue(_nextExternalAlertsCheckUtc, s_externalAlertsCheckInterval, DateTime.UtcNow))
        {
            _nextExternalAlertsCheckUtc = DateTime.UtcNow.Add(s_externalAlertsCheckInterval);
            await EvaluateExternalAlertsAsync(externalAlertStore, stoppingToken);
            if (_teardownResolutions is not null)
            {
                await _teardownResolutions.SendAsync(stoppingToken);
            }
        }

        /* #4750: a webhook channel that has failed three times in a row. A channel can fail for weeks while
           another one delivers every alert, and nothing else reports it. The counts are the webhook
           service's own in-memory tallies, so the read costs nothing and it rides every sweep tick with no
           cadence of its own; the evaluator is an edge (one alert when a count reaches three, one
           resolution when it is back at 0), so a channel that stays broken does not repeat. Fleet-level,
           master-gated inside, and the Evaluate* wrapper is failure-isolated so a throw never stops the
           fleet loop. */
        if (_selfAlerts is not null)
        {
            await _selfAlerts.EvaluateNotificationChannelsAsync(stoppingToken);
        }

        /* #7041: the Daily Health Report's due check. Every 15-second tick pays one settings read and a clock compare; the report is
           built only once it is due and not yet delivered today. A throw here must not stop the fleet loop. */
        if (_selfAlerts is not null)
        {
            try
            {
                await _selfAlerts.EvaluateDailyHealthReportAsync(stoppingToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                _logger.LogWarning(ex, "Daily health report check failed; it will be tried again on the next tick");
            }
        }

        /* #3514: the web-dashboard TLS certificate expiry self-alert. The web host loads the certificate
           once at start and publishes its served expiry to WebTlsCertificateState; a headless service can
           run for months without a restart, so the worker re-evaluates that fixed expiry against the clock
           on its own slow cadence and the evaluator warns 30 days out / Critical once lapsed — and Critical
           at once when the snapshot carries the host's not-yet-valid refusal (#3517: the dashboard is
           loopback-only from the start, and the host does not re-decide when the date passes). A null
           snapshot means no LAN TLS certificate to watch. Fleet-level, and the Evaluate* wrapper is
           failure-isolated so a throw never stops the fleet loop. */
        /* #5288: the MCP endpoint's certificate rides the same hourly gate (one stamp, no new field): the
           MCP host publishes its served expiry to McpTlsCertificateState exactly as the web host does, and
           the evaluator keeps the two alerts apart by key and metric, so the call sits right beside the web
           one. Each Evaluate* wrapper is failure-isolated on its own, so a throw in the web half cannot
           skip the MCP half. */
        /* #4732: the stamp below is written as now + s_webTlsCheckInterval, so that is the span. */
        if (_selfAlerts is not null && StampIsDue(_nextWebTlsCheckUtc, s_webTlsCheckInterval, DateTime.UtcNow))
        {
            _nextWebTlsCheckUtc = DateTime.UtcNow.Add(s_webTlsCheckInterval);
            await _selfAlerts.EvaluateWebTlsCertificateAsync(
                ReadWebTlsCertReport(_webTlsCertState), stoppingToken);
            if (_mcpTlsCertState is not null)
            {
                await _selfAlerts.EvaluateMcpTlsCertificateAsync(
                    ReadWebTlsCertReport(_mcpTlsCertState), stoppingToken);
            }
        }

        /* #4732: the fleet gate's last-hour counts, once a minute: the "Collection Falling Behind" self-alert
           (fleet-level, master-gated inside, failure-isolated inside) and the service log's hourly summary line,
           which also runs with no alert engine. Before this a collector slot that came due while its run was
           late was skipped with one Info line, and how long a body queued for a gate slot was never measured. */
        /* #4732: the stamp below is written as now + s_fleetGateCheckInterval, so that is the span. */
        if (StampIsDue(_nextFleetGateCheckUtc, s_fleetGateCheckInterval, DateTime.UtcNow))
        {
            _nextFleetGateCheckUtc = DateTime.UtcNow.Add(s_fleetGateCheckInterval);
            await CheckFleetGateAsync(stoppingToken);
        }

        /* #4215: the managed-store settings self-alert — darling-managed.conf fell back to the
           last-good copy, is hand-edited and kept in force, or PostgreSQL rejected one or more owned
           settings outright. Every
           fact but the rejected-setting list is this start's own in-process state, carried down from
           ExecuteAsync exactly like managedConfWriteResult already is — never re-read, because the writer
           runs on every start and the state is re-derived after a restart. The rejected list is the one
           fact that is store-backed (collect.managed_conf_verdicts, V146), read fresh each tick so a value
           fixed by a later start clears without this process restarting. Fleet-level, own slow cadence;
           the Evaluate* wrapper is failure-isolated so a throw never stops the fleet loop. */
        /* #4732: the stamp below is written as now + s_storeSettingsCheckInterval, so that is the span. */
        if (_selfAlerts is not null && StampIsDue(_nextStoreSettingsCheckUtc, s_storeSettingsCheckInterval, DateTime.UtcNow))
        {
            _nextStoreSettingsCheckUtc = DateTime.UtcNow.Add(s_storeSettingsCheckInterval);
            await EvaluateStoreSettingsAsync(config, managedConfWriteResult, managedUsedLastGoodConf, managedConfVerification, stoppingToken);
        }

        /* #9432: the upgrade run file beside the install, recorded on the same five-minute store-side pass but on its own stamp, so it runs with
           the alert engine off too. The upgrade restarts the service before its script ends, so the result and the verified state are read here. */
        await RunUpgradeRunPassAsync(AppContext.BaseDirectory, stoppingToken);
    }

    /// <summary>
    /// The Query Store compose rollup timer's launcher (#7762): one tracked tick at a time, every 15 minutes
    /// (<see cref="s_composeStampInterval"/>). A running tick skips the slot with a Debug line. The tick is bounded by
    /// <see cref="QueryStoreComposeStamp.MaxTickDuration"/>.
    /// </summary>
    internal bool TryStartComposeStampTick(Func<CancellationToken, Task> runTick, CancellationToken stoppingToken)
    {
        if (_composeStampTick is { IsCompleted: false })
        {
            _logger.LogDebug("the previous Query Store compose rollup tick was still running at this tick's due time — skipping this slot");
            return false;
        }

        _composeStampTick = RunTrackedTickAsync("Query Store compose rollup tick", runTick, stoppingToken);
        return true;
    }

    /// <summary>
    /// The recent module-map refresh launcher (#9960): one tracked tick at a time, every 15 minutes
    /// (<see cref="s_moduleMapRecentInterval"/>). A still-running refresh skips this slot with a Debug line.
    /// </summary>
    internal bool TryStartModuleMapRecentTick(Func<CancellationToken, Task> runTick, CancellationToken stoppingToken)
    {
        if (_moduleMapRecentTick is { IsCompleted: false })
        {
            _logger.LogDebug("the previous recent module-map refresh was still running at this tick's due time — skipping this slot");
            return false;
        }

        _moduleMapRecentTick = RunTrackedTickAsync("recent module-map refresh tick", runTick, stoppingToken);
        return true;
    }

    /// <summary>
    /// The stored top query lists' launcher (#13613): one tracked tick at a time, so a long build never holds the launch loop.
    /// </summary>
    internal bool TryStartQueryStatsTopListsTick(Func<CancellationToken, Task> runTick, CancellationToken stoppingToken)
    {
        if (_queryStatsTopListsTick is { IsCompleted: false })
        {
            _logger.LogDebug("the previous build of the stored top query lists is still running, so this one is skipped");
            return false;
        }

        _queryStatsTopListsTick = RunTrackedTickAsync("stored top query lists tick", runTick, stoppingToken);
        return true;
    }

    /// <summary>
    /// The Query Store corrected daily copy's long-batch step launcher (#10580): one tracked run, on its own task so a batch of up to
    /// <see cref="TimescaleSupport.QueryStoreDailyCopyLongBatchBudget"/> blocks neither the hourly tick nor the retention pass.
    /// </summary>
    internal bool TryStartQueryStoreLongBatchStep(Func<CancellationToken, Task> runStep, CancellationToken stoppingToken)
    {
        if (_queryStoreLongBatchStep is { IsCompleted: false })
        {
            return false;
        }

        _queryStoreLongBatchStep = RunTrackedTickAsync("Query Store corrected daily copy long-batch step", runStep, stoppingToken);
        return true;
    }

    /// <summary>
    /// The long-batch step's body (#10580): the marker's owed long day, if any, on its own budget
    /// (<see cref="TimescaleSupport.RunQueryStoreDailyCopyLongBatchAsync"/> holds the copy's lock). A failed run counts as that UTC
    /// day's attempt, a run that copies uses none (#10649). The pacing stamp is in memory, so a restart can run it again that day.
    /// </summary>
    internal async Task RunQueryStoreLongBatchAsync(CancellationToken stoppingToken)
    {
        if (!_timescaleAvailable)
        {
            return;
        }

        await using var connection = await _postgres!.OpenConnectionAsync(StoreSessionNames.QueryStoreLongBatch, stoppingToken);
        await TimescaleSupport.RunQueryStoreDailyCopyLongBatchAsync(
            connection, _logger, DateTime.UtcNow, TimescaleSupport.QueryStoreDailyCopyLongBatchBudget, stoppingToken);
    }

    /// <summary>
    /// The locator catch-up's first launch (#10442), from the sweep loop's first pass: raises the collectors-started signal that
    /// <see cref="ProcedurePlanLocator.CatchUpAfterCollectorsStartAsync"/> waits on, so no collector waits on the procedure_stats walk.
    /// See <see cref="TryRelaunchProcedurePlanLocatorCatchUp"/>.
    /// </summary>
    internal bool TryStartProcedurePlanLocatorCatchUp(CancellationToken stoppingToken) => StartProcedurePlanLocatorCatchUp(relaunch: false, stoppingToken);

    /// <summary>
    /// The hourly relaunch of the locator catch-up (#10442), after the first launch while <see cref="ProcedurePlanLocator.NeedsCatchUp"/>
    /// and no run is in flight. A run cut by its 300 s budget resumes from the last committed slice.
    /// </summary>
    internal bool TryRelaunchProcedurePlanLocatorCatchUp(CancellationToken stoppingToken) => StartProcedurePlanLocatorCatchUp(relaunch: true, stoppingToken);

    /// <summary>
    /// One launcher for both: one run at a time, never after the shutdown drain has taken the task, never on a stopping token.
    /// The check and launch are one step under the gate. A stop cancels the run through the tracked task's token.
    /// </summary>
    private bool StartProcedurePlanLocatorCatchUp(bool relaunch, CancellationToken stoppingToken)
    {
        if (_postgres is not { } postgres)
        {
            return false;
        }

        lock (_procedurePlanLocatorGate)
        {
            var previous = _procedurePlanLocatorCatchUp;
            if (_procedurePlanLocatorDrained || stoppingToken.IsCancellationRequested || previous is { IsCompleted: false })
            {
                return false;
            }

            if (relaunch ? previous is null || !ProcedurePlanLocator.NeedsCatchUp : previous is not null)
            {
                return false;
            }

            _collectorsStarted.TrySetResult();
            _procedurePlanLocatorCatchUp = RunTrackedTickAsync(
                "procedure plan locator catch-up",
                token => ProcedurePlanLocator.CatchUpAfterCollectorsStartAsync(
                    _collectorsStarted.Task,
                    async open => await postgres.OpenConnectionAsync(StoreSessionNames.ProcedurePlanLocator, open),
                    _logger,
                    clock: null,
                    token),
                stoppingToken);
            return true;
        }
    }

    /// <summary>
    /// The shutdown drain's half of the gate: adds the run in flight, if any, to <paramref name="inFlight"/>, and after this no launch starts,
    /// so every run there is sits in the list the drain awaits.
    /// </summary>
    internal void CloseProcedurePlanLocatorCatchUpInto(List<Task> inFlight)
    {
        ArgumentNullException.ThrowIfNull(inFlight);
        lock (_procedurePlanLocatorGate)
        {
            _procedurePlanLocatorDrained = true;
            if (_procedurePlanLocatorCatchUp is { IsCompleted: false } running)
            {
                inFlight.Add(running);
            }
        }
    }

    /// <summary>
    /// The catch-up launcher of the <c>query_stats</c> hourly builders (#9993): one tracked run, started once the hourly tick has ended
    /// with a builder still behind, and no later than <see cref="QueryStatsCatchUpReserve"/> before <paramref name="nextHourlyDueUtc"/>.
    /// </summary>
    internal bool TryStartQueryStatsCatchUp(DateTime nextHourlyDueUtc, Func<DateTime, CancellationToken, Task> runCatchUp, CancellationToken stoppingToken)
    {
        if (!_queryStatsCatchUp.Wanted || _storeMaintenanceTick is not { IsCompleted: true } || _queryStatsCatchUpTick is { IsCompleted: false })
        {
            return false;
        }

        var deadlineUtc = nextHourlyDueUtc - QueryStatsCatchUpReserve;
        _queryStatsCatchUpTick = RunTrackedTickAsync("query_stats hourly builders catch-up", token => runCatchUp(deadlineUtc, token), stoppingToken);
        return true;
    }

    /// <summary>
    /// The catch-up run's body (#9993): ticks through <see cref="HourlyBuilderCatchUp.RunCatchUpAsync"/>. Back-to-back ticks write more
    /// than one hourly tick, so every build and prune shares one lazily built retention WAL pacer.
    /// </summary>
    private async Task RunQueryStatsCatchUpAsync(DateTime deadlineUtc, CancellationToken stoppingToken)
    {
        Task<IBatchWalPacer?>? pacer = null;
        Func<CancellationToken, Task<IBatchWalPacer?>> pacerFactory = token => pacer ??= NewRetentionWalPacerAsync(token);
        await _queryStatsCatchUp.RunCatchUpAsync(
            [HostHourlyBuilder(pacerFactory), HeatmapHourlyBuilder(pacerFactory)],
            WriteStoreMaintenanceStepAsync, () => DateTime.UtcNow, deadlineUtc, _logger, stoppingToken);
    }

    private async Task<IBatchWalPacer?> NewRetentionWalPacerAsync(CancellationToken cancellationToken) =>
        new AttentionLegacyCopyPacer(await RetentionWalPacer.CreateAsync(_postgres!, _logger, cancellationToken));

    private Task WriteStoreMaintenanceStepAsync(string step, Func<Task<StorePassSteps.StepCounts>> body) =>
        PassSteps.StepAsync(StorePassSteps.StoreMaintenancePass, step, body);

    /// <summary>
    /// #9164: one tick of the hourly host rollup of <c>query_stats</c>, on the retention the raw rows are purged on, or the gated raw
    /// horizon where raw is a hypertable (#9684). The prune runs in slices under the WAL pacer, shared with the builds when
    /// <paramref name="buildPacerFactory"/> is given.
    /// </summary>
    private HourlyBuilderCatchUp.Builder HostHourlyBuilder(Func<CancellationToken, Task<IBatchWalPacer?>>? buildPacerFactory) =>
        new("query_stats_host_hourly", async token =>
        {
            var tick = await QueryStatsHostHourly.RunTickAsync(
                _postgres!,
                DateTime.UtcNow,
                DarlingRetention.EffectivePurgeRetentionDays("query_stats", StoreConfigProvider.ResolveFleetRetentionDays("query_stats", _scheduleOverrides)),
                _logger,
                token,
                buildPacerFactory ?? new Func<CancellationToken, Task<IBatchWalPacer?>>(NewRetentionWalPacerAsync),
                buildPacerFactory);
            return new HourlyBuilderCatchUp.TickOutcome(
                HostHourlyStepCounts(tick),
                HourlyBuilderCatchUp.LeftWorkBehind(tick.HoursBuilt, tick.Failed, tick.Deferred, QueryStatsHostHourly.MaxHoursPerTick));
        });

    /// <summary>#9993: one tick of the Query Heatmap's hourly cells, built from the same raw rows and held to the same horizon and caps as the
    /// host rollup, as the hourly tick and the catch-up run it. With <paramref name="buildPacerFactory"/> (a catch-up tick) the prune's slices
    /// and the builds share that pacer; the hourly tick passes null and prunes and builds unpaced.</summary>
    private HourlyBuilderCatchUp.Builder HeatmapHourlyBuilder(Func<CancellationToken, Task<IBatchWalPacer?>>? buildPacerFactory) =>
        new("query_heatmap_hourly", async token =>
        {
            var tick = await QueryHeatmapHourly.RunTickAsync(
                _postgres!,
                DateTime.UtcNow,
                DarlingRetention.EffectivePurgeRetentionDays("query_stats", StoreConfigProvider.ResolveFleetRetentionDays("query_stats", _scheduleOverrides)),
                _logger,
                token,
                buildPacerFactory);
            return new HourlyBuilderCatchUp.TickOutcome(
                new StorePassSteps.StepCounts(Built: tick.HoursBuilt, Removed: tick.RowsRemoved, Failed: tick.Failed, Detail: DeferredText(tick.Deferred)),
                HourlyBuilderCatchUp.LeftWorkBehind(tick.HoursBuilt, tick.Failed, tick.Deferred, QueryStatsHostHourly.MaxHoursPerTick));
        });

    /// <summary>
    /// The hourly store self-metrics tick's launcher (#4970). While the store-maintenance tick runs it returns false WITHOUT advancing the
    /// due stamp or taking the checkpoint window, so the next pass retries. A still-running previous metrics tick skips the hour with a Warning.
    /// </summary>
    internal bool TryStartStoreMetricsTick(
        DateTime nowUtc,
        Func<CheckpointSyncMax?> takeWindow,
        Func<CheckpointSyncMax?, CancellationToken, Task> runTick,
        CancellationToken stoppingToken)
    {
        if (_storeMaintenanceTick is { IsCompleted: false })
        {
            return false;
        }

        _nextStoreMetricsUtc = NextGridStamp(_nextStoreMetricsUtc, nowUtc, s_storeMetricsInterval);

        if (_storeMetricsTick is { IsCompleted: false })
        {
            _logger.LogWarning(
                "the previous hourly store self-metrics tick was still running at this tick's due time — skipping this hour");
            return false;
        }

        /* #4834: the longest single checkpoint sync the minute samples saw since the last tick, taken ONCE and
           here, so the window closes when the tick LAUNCHES, whatever the sweep goes on to do. A deferral behind
           maintenance moves that close to the first pass after maintenance ends. A skip (above) returns before
           this call, so the window is not taken and carries into the next tick: that tick's window covers both
           hours and its checkpointer row keeps the longest sync of the two, which is the safe direction since
           dropping the window would lose a real long sync. The sweep stores it on the hour's checkpointer row;
           the checkpointer evaluation and get_store_metrics both read it back from that row, so neither is
           handed a window. */
        var checkpointWindow = takeWindow();
        _storeMetricsTick = RunTrackedTickAsync("hourly store self-metrics tick", token => runTick(checkpointWindow, token), stoppingToken);
        return true;
    }

    /// <summary>
    /// The hourly store self-metrics tick's body: the store self-metrics sweep, then the self-alerts that judge
    /// the rows it just wrote, moved out of the launch loop (#4970) unchanged.
    /// </summary>
    private async Task RunStoreMetricsTickAsync(CheckpointSyncMax? checkpointWindow, CancellationToken stoppingToken)
    {
            await SweepStoreSelfMetricsAsync(checkpointWindow, stoppingToken);

            /* #9549: which store operations suffered inside a checkpoint sync of at least the read deadline in the window the launch
               just took. Judged
               once, after the sweep stored the hour's checkpointer row (so a read that began inside the window's last
               sync has had its deadline to land), with or without the alert engine, and kept where get_store_metrics
               reads it: the Store Checkpointer Pressure check below and that tool are handed one verdict. */
            var checkpointHarm = StoreHarmLog.Shared.JudgeAndKeep(DateTime.UtcNow, _checkpointSyncSampler.TakenSyncs(), _readFailures);

            /* #2674: right after the flush wrote the latest hour, evaluate whether any of our collectors
               regressed in cost on a target — a fleet-level self-alert, failure-isolated like the sweep. */
            if (_selfAlerts is not null)
            {
                try
                {
                    await _selfAlerts.EvaluateCollectorCostAsync(_postgres!, stoppingToken);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    _logger.LogDebug(ex, "collector-cost self-alert evaluation failed");
                }

                /* #3783: the two store physical-health conditions the sweep just wrote the evidence for —
                   the dimensions' TOAST utilisation (dormant until the store carries pg_freespacemap; the
                   evaluator says why) and the checkpointer's last interval, differenced from the newest
                   two checkpointer rows. Same tick as the sweep on purpose: the rows are seconds old, so
                   the alert judges the hour the sweep measured rather than the one before it. Both
                   master-gated inside and failure-isolated inside; the outer catch is the belt.
                   #4834: the checkpointer check reads the hour's longest single sync from the row the
                   sweep just wrote, the same value get_store_metrics publishes. #9549: it fires on the
                   harm verdict above (or a requested checkpoint), and the sync figures are its attribution. */
                try
                {
                    await _selfAlerts.EvaluateToastSlackAsync(_postgres!, stoppingToken);
                    await _selfAlerts.EvaluateCheckpointerPressureAsync(_postgres!, stoppingToken, checkpointHarm);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    _logger.LogDebug(ex, "store TOAST slack / checkpointer pressure self-alert evaluation failed");
                }

                /* #11516: the plan content partitions' conditions (DEFAULT holds rows, the expiry held a partition, the sweep deleted
                   dangling stamps). The create-ahead step and the retention pass leave their readings; this tick hands them on. */
                try
                {
                    await _selfAlerts.EvaluatePlanContentLifecycleAsync(stoppingToken);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    _logger.LogDebug(ex, "plan content lifecycle self-alert evaluation failed");
                }

                /* #3466 (lane 4): the fleet sweep's DAILY channel rollup — the delivery half the sweep
                   engine deliberately does not have. Attempted on this same hourly tick because the
                   ceiling is enforced inside (one post a day, and only on a day with
                   something to say — 23 of every 24 ticks cost one dictionary lookup); master-gated
                   inside like every self-alert, so master-off delivers nothing while the sweeps keep
                   publishing to the web feed. Deliberately NOT gated on FleetSweepEnabled: sweeps
                   recorded before the switch went off are still on record, and with the
                   sweep off the store simply serves an empty day, which posts nothing. Failure-isolated
                   like its sibling above. */
                try
                {
                    await _selfAlerts.EvaluateFleetSweepRollupAsync(_postgres!, stoppingToken);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    _logger.LogDebug(ex, "fleet-sweep rollup evaluation failed");
                }

                /* #3712: the third daily document — the analysis singles digest, the once-a-day channel copy
                   of the findings the corroboration gate routed away from the paging channels. Same hourly
                   tick, same one-post-a-day ceiling enforced inside, same master gate inside,
                   same failure isolation as the two siblings above. */
                try
                {
                    await _selfAlerts.EvaluateAnalysisSinglesDigestAsync(_postgres!, stoppingToken);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    _logger.LogDebug(ex, "analysis singles digest evaluation failed");
                }

                /* #5450: the daily retained-history audit. Same hourly tick; the once-a-day gate (03:00Z, the previous
                   UTC day, a stamp that survives a restart) is enforced inside, so 23 of every 24 ticks cost a
                   clock check and a dictionary lookup. Master-gated inside, failure-isolated inside; the outer catch
                   is the belt. */
                try
                {
                    await _selfAlerts.EvaluateCollectionHistoryAuditAsync(_postgres!, stoppingToken);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    _logger.LogDebug(ex, "collection-history audit evaluation failed");
                }
            }
    }

    /// <summary>
    /// Test seam for the per-server self-alert evaluation (#5479): stands in for the evaluator's store-polled pass for one
    /// server, so a test can see which servers the fleet pass evaluates, when, and on which thread. Null in production.
    /// </summary>
    internal Func<ServerLoopState, CancellationToken, Task>? SelfAlertServerOverride { get; set; }

    /// <summary>Test seam (#5642): replaces the engine's alert evaluation for one server in the fleet pass, like
    /// <see cref="SelfAlertServerOverride"/>. Production never sets it.</summary>
    internal Func<ServerLoopState, CancellationToken, Task>? AlertServerOverride { get; set; }

    /// <summary>Test seam (#5642): replaces the same-statement-pileup evaluation for one server in the fleet pass.
    /// Production never sets it.</summary>
    internal Func<ServerLoopState, CancellationToken, Task>? PileupServerOverride { get; set; }

    /// <summary>
    /// Test seam (#5481): the fleet pass's task, null before the first pass, so a test waits for the pass to end
    /// (<see cref="TryStartSelfAlertPass"/> returns false while it runs). Production never reads it.
    /// </summary>
    internal Task? SelfAlertPassForTests => _selfAlertPass;

    /// <summary>Test seam (#5642): the engine pass's task, null until the first one starts. Production never reads it.</summary>
    internal Task? AlertEnginePassForTests => _alertEnginePass;

    /// <summary>
    /// Launches the per-server self-alert pass (#5479): store-polled self-alerts and custom-alert rules for every server in this
    /// tick's snapshot. Called every tick whether or not any body launches, tracked, never awaited. A running pass skips the tick
    /// (#10164), so <see cref="ServerLoopState"/> stamps have one writer.
    /// </summary>
    /// <param name="sweepWidth">The fleet gate's width (<c>max_concurrent_sweeps</c>). The self-alert and engine passes split
    /// <see cref="SelfAlertPassWidthFor"/> between them (<see cref="SelfAlertStepWidthFor"/>,
    /// <see cref="AlertEnginePassWidthFor"/>).</param>
    /// <returns>True when a new self-alert pass started. The engine pass (#5642) has its own slot, see
    /// <see cref="TryStartAlertEnginePass"/>.</returns>
    internal bool TryStartSelfAlertPass(
        ServerLoopState[] targets, CancellationToken stoppingToken, int sweepWidth = MaxConcurrentServerSweeps,
        AlertEngine? engine = null, DarlingConfig? config = null, AnalysisNotificationService? notifications = null)
    {
        var started = TryStartSelfAlertStep(targets, sweepWidth, stoppingToken);

        /* #5642: the engine's alert reads and the pileup finding run in their own single-flight pass, chained AFTER the
           self-alert step of this tick, so Collection Stopped and its siblings never wait for them. */
        TryStartAlertEnginePass(targets, sweepWidth, engine, config, notifications, stoppingToken);
        return started;
    }

    private bool TryStartSelfAlertStep(ServerLoopState[] targets, int sweepWidth, CancellationToken stoppingToken)
    {
        if (_selfAlertPass is { IsCompleted: false })
        {
            /* A server's cadence is 30 s (s_alertSweepInterval) and the sweep tick is 15 s, so a pass that runs past
               one tick but ends inside the cadence is on time and logs nothing here. Only a pass that has outrun the
               cadence warns, at most one Warning an hour (#10164), with how long it has run. */
            var now = SelfAlertPassClock();
            var runningFor = now - _selfAlertPassStartedUtc;
            if (runningFor > s_alertSweepInterval
                && _selfAlertOverruns.RecordOverrun(runningFor, now, out var passes, out var longest))
            {
                _logger.LogWarning(
                    "the previous per-server self-alert pass has been running for {RunningFor:F0}s, longer than its {Cadence:F0}s cadence, so this tick starts no second one; the running pass is still judging the servers, and the next tick after it ends starts a new pass. {Passes} pass(es) overran since the last line of this kind, the longest for {Longest:F0}s; this line is logged at most once an hour (#10164)",
                    runningFor.TotalSeconds, s_alertSweepInterval.TotalSeconds, passes, longest.TotalSeconds);
            }

            return false;
        }

        _selfAlertOverruns.PassStarted();
        _selfAlertPassStartedUtc = SelfAlertPassClock();
        _selfAlertPass = RunTrackedTickAsync("per-server self-alert pass", token => RunSelfAlertPassAsync(targets, _storePoolMaxSize, sweepWidth, token), stoppingToken);
        return true;
    }

    /// <summary>
    /// The engine pass's launcher (#5642): the alert engine's per-server reads and the same-statement-pileup finding, in their own
    /// slot so their length does not stretch Collection Stopped's cadence. It waits for the same tick's self-alert step. A running pass
    /// skips the next tick with a Warning (at most one an hour, #10164) once it outruns the cadence. Not started when no engine, seam
    /// or pileup finding is configured.
    /// </summary>
    internal bool TryStartAlertEnginePass(
        ServerLoopState[] targets, int sweepWidth,
        AlertEngine? engine, DarlingConfig? config, AnalysisNotificationService? notifications, CancellationToken stoppingToken)
    {
        var hasEngine = AlertServerOverride is not null || (engine is not null && config is not null);
        var hasPileup = PileupServerOverride is not null || (config is { Analysis.Enabled: true } && notifications is not null);
        if (!hasEngine && !hasPileup && _leftMonitoring.IsEmpty)
        {
            return false;
        }

        if (_alertEnginePass is { IsCompleted: false })
        {
            /* #10164: a pass still waiting on the tick's self-alert step has not started its own work, and that wait is the
               step's time (its own overrun line reports it), so it is not an engine overrun. */
            var workStartedTicks = Volatile.Read(ref _alertEnginePassWorkStartedTicks);
            if (workStartedTicks == 0)
            {
                _logger.LogDebug("the previous per-server alert engine pass is still waiting on the self-alert step, so this tick starts no second one");
                return false;
            }

            var now = SelfAlertPassClock();
            var runningFor = now - new DateTime(workStartedTicks, DateTimeKind.Utc);
            if (runningFor > s_alertSweepInterval
                && _alertEngineOverruns.RecordOverrun(runningFor, now, out var passes, out var longest))
            {
                _logger.LogWarning(
                    "the previous per-server alert engine pass has been running for {RunningFor:F0}s, longer than its {Cadence:F0}s cadence, so this tick starts no second one; the self-alerts (Collection Stopped and the rest) are not waiting on it, and the next tick after it ends starts a new engine pass. {Passes} pass(es) overran since the last line of this kind, the longest for {Longest:F0}s; this line is logged at most once an hour (#10164)",
                    runningFor.TotalSeconds, s_alertSweepInterval.TotalSeconds, passes, longest.TotalSeconds);
            }

            return false;
        }

        _alertEngineOverruns.PassStarted();
        Volatile.Write(ref _alertEnginePassWorkStartedTicks, 0);
        var selfAlertStep = _selfAlertPass;
        var poolMaxSize = _storePoolMaxSize;
        _alertEnginePass = RunTrackedTickAsync("per-server alert engine pass", async token =>
        {
            /* RunTrackedTickAsync swallows the step's own failures, so this wait only ends: it never throws. */
            if (selfAlertStep is not null)
            {
                await selfAlertStep.WaitAsync(token);
            }

            /* #10164: the overrun clock starts with the pass's own work, after the wait. */
            Volatile.Write(ref _alertEnginePassWorkStartedTicks, SelfAlertPassClock().Ticks);
            await EndRemovedServersAsync(engine, token);
            await RunAlertEnginePassAsync(targets, poolMaxSize, sweepWidth, engine, config, notifications, token);
        }, stoppingToken);
        return true;
    }

    /// <summary>
    /// The self-alert pass (#5479): each non-retired server, up to <c>sweepWidth</c> at a time (<see cref="SelfAlertStepWidthFor"/>),
    /// on its own cadence stamps. Collection-stopped runs for EVERY server, connected or not (#4757), counting staleness from the later
    /// of the last success and the service start. Custom-alert rules (#3285) read the store, so they run for a disconnected server
    /// too. One server's throw is logged and does not skip the rest.
    /// </summary>
    private async Task RunSelfAlertPassAsync(ServerLoopState[] targets, int? poolMaxSize, int sweepWidth, CancellationToken stoppingToken)
    {
        var started = Stopwatch.StartNew();
        var options = new ParallelOptions
        {
            MaxDegreeOfParallelism = SelfAlertStepWidthFor(poolMaxSize, sweepWidth),
            CancellationToken = stoppingToken,
        };

        await Parallel.ForEachAsync(targets, options, async (server, _) =>
        {
            if (server.Retired)
            {
                return;
            }

            try
            {
                if (StampIsDue(server.NextSelfAlertSweep, s_alertSweepInterval, DateTime.UtcNow))
                {
                    server.NextSelfAlertSweep = DateTime.UtcNow.Add(s_alertSweepInterval);
                    if (SelfAlertServerOverride is { } evaluate)
                    {
                        await evaluate(server, stoppingToken);
                    }
                    else if (_selfAlerts is not null && _postgres is not null)
                    {
                        await _selfAlerts.EvaluateStoreAlertsAsync(
                            _postgres,
                            server.Config.ServerId,
                            server.Config.DisplayName,
                            connected: server.Runtime is not null,
                            stoppingToken,
                            engine: server.Runtime?.Target.Engine ?? CollectorTargetEngine.SqlServer,
                            captureSessions: CaptureSessionReportFor(server),
                            captureSessionsAfterRead: () => CaptureSessionReportFor(server),
                            agentActivityEnabled: AgentActivityOn(server.Config.ServerId));
                    }
                }

                if (_customAlertEvaluator is not null && StampIsDue(server.NextCustomAlertSweep, s_customAlertSweepInterval, DateTime.UtcNow))
                {
                    server.NextCustomAlertSweep = DateTime.UtcNow.Add(s_customAlertSweepInterval);
                    await _customAlertEvaluator.EvaluateServerAsync(
                        server.Config.ServerId,
                        server.Config.StorageName,
                        server.Config.DisplayName,
                        stoppingToken);
                }
            }
            catch (Exception ex) when (!stoppingToken.IsCancellationRequested)
            {
                /* Any exception that is not the service shutting down, a cancellation inside one server's evaluator
                   included (the custom-alert evaluator rethrows every OperationCanceledException): log it and go on, so
                   the servers after it are still evaluated and a repeating one cannot starve them. */
                _logger.LogError(ex, "[{Server}] self-alert pass failed; the remaining servers are still evaluated", server.Config.DisplayName);
            }
        });

        if (started.Elapsed > s_alertSweepInterval)
        {
            _logger.LogInformation(
                "the per-server self-alert pass took {Elapsed:F1}s for {Servers} servers at {Width} at a time, longer than its {Cadence}s cadence",
                started.Elapsed.TotalSeconds, targets.Length, options.MaxDegreeOfParallelism, s_alertSweepInterval.TotalSeconds);
        }
    }

    /// <summary>
    /// The engine pass (#5642): for each non-retired server, up to <see cref="AlertEnginePassWidthFor"/> at a time, the alert
    /// evaluation then the pileup finding, each on its own 30 s stamp, after the self-alert step (<see cref="TryStartAlertEnginePass"/>).
    /// One server's throw is logged and does not skip the rest.
    /// </summary>
    private async Task RunAlertEnginePassAsync(
        ServerLoopState[] targets, int? poolMaxSize, int sweepWidth, AlertEngine? engine, DarlingConfig? config,
        AnalysisNotificationService? notifications, CancellationToken stoppingToken)
    {
        var started = Stopwatch.StartNew();
        var options = new ParallelOptions
        {
            MaxDegreeOfParallelism = AlertEnginePassWidthFor(poolMaxSize, sweepWidth),
            CancellationToken = stoppingToken,
        };

        await Parallel.ForEachAsync(targets, options, async (server, _) =>
        {
            if (server.Retired)
            {
                return;
            }

            try
            {
                /* #5642: the engine's alert evaluation. It ran after the collection sweep inside the body, so a body that
                   never finished silenced every alert on its server. A server whose runtime dropped is still evaluated,
                   from the store, with its last known target (AlertRuntime): the server under enough pressure to drop is
                   the one that needs the alert. */
                if ((AlertServerOverride is not null || (engine is not null && config is not null))
                    && StampIsDue(server.NextAlertSweep, s_alertSweepInterval, DateTime.UtcNow))
                {
                    server.NextAlertSweep = DateTime.UtcNow.Add(s_alertSweepInterval);
                    if (server.AlertRuntime is not null)
                    {
                        if (AlertServerOverride is { } evaluateAlerts)
                        {
                            await evaluateAlerts(server, stoppingToken);
                        }
                        else
                        {
                            await EvaluateAlertsAsync(engine!, server, config!, stoppingToken);
                        }
                    }
                }

                /* #3467, moved here by #5642: the same-statement-pileup finding at the alert cadence. Analysis-side gates
                   (config.Analysis.Enabled; delivery alone is gated inside via ShouldNotifyAnalysisFindings). SQL Server
                   targets only, with a live runtime: the shape is a sys.dm_exec_requests statement pileup, and a
                   PostgreSQL target never writes query_snapshots rows. */
                if ((PileupServerOverride is not null || (config is { Analysis.Enabled: true } && notifications is not null))
                    && server.Runtime is { } pileupRuntime
                    && pileupRuntime.Target.Engine != CollectorTargetEngine.PostgreSql
                    && StampIsDue(server.NextPileupSweep, s_alertSweepInterval, DateTime.UtcNow))
                {
                    server.NextPileupSweep = DateTime.UtcNow.Add(s_alertSweepInterval);
                    if (PileupServerOverride is { } evaluatePileup)
                    {
                        await evaluatePileup(server, stoppingToken);
                    }
                    else
                    {
                        await EvaluateSameStatementPileupAsync(server, config!, notifications!, stoppingToken);
                    }
                }
            }
            catch (Exception ex) when (!stoppingToken.IsCancellationRequested)
            {
                /* Any exception that is not the service shutting down, a cancellation inside one server's evaluator
                   included (the custom-alert evaluator rethrows every OperationCanceledException): log it and go on, so
                   the servers after it are still evaluated and a repeating one cannot starve them. */
                _logger.LogError(ex, "[{Server}] alert engine pass failed; the remaining servers are still evaluated", server.Config.DisplayName);
            }
        });

        if (started.Elapsed > s_alertSweepInterval)
        {
            _logger.LogInformation(
                "the per-server alert engine pass took {Elapsed:F1}s for {Servers} servers at {Width} at a time, longer than its {Cadence}s cadence",
                started.Elapsed.TotalSeconds, targets.Length, options.MaxDegreeOfParallelism, s_alertSweepInterval.TotalSeconds);
        }
    }

    /// <summary>
    /// Counts collector slots that came due while the memory launch guard held collection off (#5479), once each, into the fleet
    /// gate's skipped count: <see cref="HeldSlots.Newly"/> adds what came due since each <see cref="HeldSlotMark"/>. A server with a
    /// body in flight is skipped, since counting here would race the body's own slot record. Runs on the sweep loop's thread.
    /// </summary>
    internal long CountHeldSlots(ServerLoopState[] targets, DateTime nowUtc)
    {
        long counted = 0;
        var floor = _skipCreditFloor.Floor;
        foreach (var server in targets)
        {
            var runtime = server.Runtime;
            if (runtime is null || server.Retired || server.InFlightSweep is { IsCompleted: false })
            {
                continue;
            }

            foreach (var name in CollectorScheduleDefaults.All.Keys)
            {
                /* The same filters RunDueCollectorsAsync puts before its slot count: a collector that does not run on this
                   target, or is disabled, or has no stamp, has no slot to lose. */
                if (!CollectorCatalog.EngineMatches(name, runtime.Target)
                    || !CollectorCatalog.AppliesTo(name, runtime.Target))
                {
                    continue;
                }

                var effective = StoreConfigProvider.ResolveSchedule(name, runtime.ServerId, _scheduleOverrides);
                if (!effective.Enabled || !server.NextDue.TryGetValue(name, out var due))
                {
                    continue;
                }

                var interval = TimeSpan.FromMinutes(CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(effective.FrequencyMinutes));

                /* A grid collector's slot is lost when the next one comes due (what a late run steps over); a collector
                   with a run time loses its day once the grace after the stamp has passed (StepRunTimeCollector). */
                var serveWindow = effective.RunAtMinute is not null ? CollectorRunTime.Grace : interval;
                server.HeldSlotMarks.TryGetValue(name, out var mark);
                var newlyHeld = HeldSlots.Newly(due, nowUtc, floor, interval, serveWindow, ref mark);
                counted += newlyHeld;
                server.HeldSlotMarks[name] = mark;
                /* #5735: only fills the server's tally; the body that runs after the release writes the row (this runs on the
                   sweep thread, under memory pressure). */
                server.CycleSkips.AddHeld(name, newlyHeld, due);
            }
        }

        _fleetGateStats?.RecordSkippedSlots(counted);
        return counted;
    }

    /// <summary>
    /// Wraps a tick delegate so the tracked task can never fault unobserved: nothing awaits it while it runs.
    /// <see cref="OperationCanceledException"/> is the normal shutdown outcome and is swallowed.
    /// </summary>
    private async Task RunTrackedTickAsync(string name, Func<CancellationToken, Task> run, CancellationToken ct)
    {
        try
        {
            await run(ct);
        }
        catch (OperationCanceledException)
        {
            /* Expected on shutdown drain. */
        }
        catch (Exception ex) when (IsStopping(ex, ct))
        {
            /* #9392: a dependency the host disposed while the tick was still using it, once the service is stopping. */
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "{Tick} failed", name);
        }
    }

    /// <summary>
    /// The hourly store-maintenance tick's body: the availability re-probe, then compression job health,
    /// retention re-evaluation and store-object convergence, moved out of the launch loop (#4970) unchanged.
    /// </summary>
    private async Task RunStoreMaintenanceTickAsync(CancellationToken stoppingToken)
    {
        /* #4299, #14525: the raw purge below reads the verdict the start's retention pass writes, so that pass finishes first. */
        if (_startupRetention is { IsCompleted: false } startupRetention)
        {
            _logger.LogDebug("Store maintenance waits for the startup retention pass to finish.");
            await startupRetention.WaitAsync(stoppingToken);
        }

        /* #3815: the availability re-probe, and the one tenant of this tick that runs OUTSIDE the
           _timescaleAvailable gate below — because it is the tenant that CORRECTS that flag. Behind
           the gate it would be unreachable in exactly the state it exists for: a latch reading false
           cannot be re-opened from inside the block the latch closes. That is why this tick's guard
           is the due time alone and the flag moved down one level, and why the stamp is taken above
           the probe rather than behind the flag — on a store whose latch reads false the due time
           has to advance anyway, or the probe would fire on every 15-second sweep pass instead of
           hourly.

           The cost on a store that is genuinely plain PostgreSQL, a fully supported configuration
           that must not be punished for it: one CREATE EXTENSION IF NOT EXISTS that fails, once an
           hour, on a pooled connection, saying nothing above Debug. The only other thing this tick
           runs for such a store is the store-object convergence pass's non-TimescaleDB steps (#3913,
           the else branch below). */
        if (!_timescaleAvailable)
        {
            await ReprobeTimescaleAvailabilityAsync(stoppingToken);
        }

        if (_timescaleAvailable)
        {
            await EvaluateCompressionJobHealthAsync(stoppingToken);

            /* #3812: the retention coverage gate, re-judged on the RUNNING service. Until this line
               the only thing that armed a held retention policy was the start-path ensure above, so
               "the gate releases the hold by itself once the backfill covers raw" was true only after
               a restart — a store on a stable build sat held indefinitely after a backfill that had
               worked, with the Retention Held alert still firing and reading like the backfill had
               failed. Same tick as the compression check (the constant's comment says why this cadence
               and why this order), each half failure-isolated inside its own method with its own
               catch, so a retention pass that throws or runs out its budget cannot skip the
               compression read and a compression fault cannot skip the retention pass. The Retention
               Held self-alert rides INSIDE the compression method and therefore reads the flags as
               they stood before this pass: a policy armed here shows as held on this tick's alert read
               and resolves on the next hour's, one tick of lag on the resolution edge that is stated
               rather than traded for #3575's phase. The first pass after startup fires within seconds
               of the start-path ensure (this stamp seeds at MinValue); that pass is deliberately not
               skipped — its "Retention re-evaluation:" line is the proof the hourly path is wired on
               this store, visible in the same log window an operator reads after a restart, and it
               costs twenty catalog rows and twenty chunk-pruned min() reads.

               THE HOURLY STORE-MAINTENANCE TICK, named. It is the home for every "we decided this at
               startup and never re-decided it" defect on the store side: #3812 and #3815 are its
               tenants, and #3816 (job self-heal covers compression only) and #3817 (store-object
               convergence only at startup) are queued as further ones — not built here. The contract
               a tenant signs: its own method, its own catch-all, awaited as its own statement in the
               gated block AFTER the compression read (the #3575 phase argument on
               s_compressionCheckInterval), in the order it appears; a new tenant is one more await
               line below this one. A tenant that CORRECTS the gate is the single exception and signs a
               different contract — it goes above the gate, not below the compression read, because
               inside it a false flag would block its own correction. #3815 is that case, and the gate
               has exactly one input, so there is no second one to write. No delegate list yet,
               deliberately — three tenants do not justify the indirection, and a list would hide the
               order the phase argument depends on. */
            await ReevaluateRetentionPoliciesAsync(stoppingToken);

            /* #3817: the FOURTH tenant, and the one that signs the contract the comment above spells
               out — its own method, its own catch-all, one awaited statement, LAST. The store-object
               convergence pass: every idempotent ensure the start path runs, re-run here, so one
               failed item heals within the hour instead of at the next restart. It is last for the
               same #3575 reason the retention pass is third: the compression read must sample the job
               catalog at :30 past the minute, and this pass — the heaviest of the four on a store
               that is NOT converged — must not be ahead of it pushing that sample toward the :MM:00
               instant the policies fire on.

               Its first pass fires within seconds of the start-path pass (the tick's stamp seeds at
               MinValue), and that is deliberate for the reason #3812 gives about its own: the
               "Store object convergence:" line without the "at startup" prefix is the proof the
               hourly path is wired on THIS store, in the same log window an operator reads after a
               restart (#3817). #9858: that pass leaves out every step the start's own pass ran
               without throwing (ConvergeStoreObjectsAsync takes the set the start path left),
               because it re-ran all 21 steps and wrote the tuning and group-index lines a second
               time in the same start. It still writes the line, saying it ran 0 steps because they
               all ran at start, so the proof survives without the duplicate work. It still runs a
               step the start threw on or never reached, so a failure heals within seconds as
               before. Every pass after the first runs the whole list.

               #5094: the FIFTH tenant, same contract — its own method, its own catch-all, one awaited
               statement, LAST. The Query Store daily summary builder runs after the convergence pass
               so a store that is still being converged is never made to build summaries first, and a
               builder fault or an expired budget cannot skip any tenant above it. */
            await ConvergeStoreObjectsAsync(stoppingToken);
            await BuildQueryStoreTopDailyAsync(stoppingToken);

            /* #11247: the stored per-day unique-query count of the io daily's closed days, its own method and catch-all, after the tenants above. It needs the
               io daily, so it sits inside the TimescaleDB gate. */
            await BuildQueryStatsIoDailyCountAsync(stoppingToken);

            /* #11750, #11751: the compressed chunks of the four daily rollups (1-day) and of the five raw event tables (their own width), merged into
               7-day chunks a week at a time, oldest first. Its own method and catch-all, inside the TimescaleDB gate, after the io daily count so a merge
               never holds a chunk that pass reads. The time share is the pass's own (DailyChunkMerge.TimeShare), and what it leaves is listed again by
               the next tick. */
            await MergeDailyRollupChunksAsync(stoppingToken);
        }
        else
        {
            /* #3913: the same convergence pass on a store WITHOUT TimescaleDB, walking only the steps
               that run on every store shape (the Ungated and Tuning stages the start path already
               runs there): the baseline relations, the store's statement statistics, the composer's
               covering indexes. Before this, nothing re-ran on such a store between restarts, so a
               dropped fallback view, or an extension a DBA created by hand, waited for the next
               start. None of the compression-phase reasoning above applies, since a store without
               TimescaleDB has no policy jobs to sample. */
            await ConvergeStoreObjectsAsync(stoppingToken, timescaleAvailable: false);
        }

        /* The retry of a start-path role provisioning that failed. Outside the TimescaleDB gate on
           purpose: provisioning does not depend on the extension, so a plain-PostgreSQL store retries too.
           Directly after the gate, ahead of the later tenants, so it spends none of the compression read's phase.
           Its own method and its own catch-all; nothing to do (and nothing awaited) unless a start failed. */
        await RetryRoleProvisioningAsync(stoppingToken);

        /* #7762: the Query Store compose rollup (#5582) is no longer a tenant of this tick. It runs on its own 15-minute timer
           (TryStartComposeStampTick), so it never runs twice in one cycle and its build minute does not depend on the minute this
           service started. */

        /* #5495: the eighth tenant, same contract — its own method, its own catch-all, one awaited statement. The hourly
           PostgreSQL I/O rollup needs no TimescaleDB (its tables are plain), so it sits outside the gate and runs on every
           store shape. It sits BEFORE the PLAN_REGRESSION builder, not after it: the plan-regression builder,
           which can run up to a 10-minute tick, stays the last await, so the rollup (budget-bounded to 2 minutes) goes ahead of it
           and a fault in it skips nothing. */
        await BuildPgIoStatsHourlyAsync(stoppingToken);

        /* #12050: the PostgreSQL statement fingerprint rollup, same contract as the I/O one above: its own method, its own catch-all, one awaited
           statement, outside the TimescaleDB gate (plain tables), budget-bounded to 2 minutes, ahead of the PLAN_REGRESSION builder. */
        /* #12181: the stored statement text stamp, same contract (its own method, its own catch-all, one awaited statement), 60 s budget. It runs first:
           the rollup builds a server's older hours once the server's text rows are stamped. */
        await StampPgStatementTextAsync(stoppingToken);
        await BuildPgStatementFingerprintHourlyAsync(stoppingToken);

        /* #10435: the ninth tenant, same contract: its own method, its own catch-all, one awaited statement. The Overview baseline writer
           needs no TimescaleDB, so it sits outside the gate, ahead of the PLAN_REGRESSION builder, and its 60 s budget bounds what it holds. */
        await WriteOverviewBaselinesAsync(stoppingToken);

        /* #10531: the saved PerfCast projection checks, their own pass (StorePassSteps.PerfCastChecksPass) with their own 60 s deadline, never
           a step of the retention re-evaluation pass or the store-maintenance pass. Its own method, its own catch-all, one awaited statement,
           ahead of the PLAN_REGRESSION builder, which stays last. They need no TimescaleDB. */
        await CheckPerfCastProjectionsAsync(stoppingToken);

        /* #10531: the PerfCast mark rules, after the projection checks and in the same shape: their own pass with their own 60 s deadline, their
           own method, their own catch-all, one awaited statement, ahead of the PLAN_REGRESSION builder. */
        await CheckPerfCastMarksAsync(stoppingToken);

        /* #10536: the PerfCast applied-change pass, after the mark rules and in the same shape: its own 60 s deadline, its own method, its own
           catch-all, one awaited statement, ahead of the PLAN_REGRESSION builder. */
        await MeasurePerfCastAppliedChangesAsync(stoppingToken);

        /* #9960: the recent module-map refresh (#4605, the sixth tenant) is no longer a tenant of this tick. It runs on its own 15-minute timer
           (TryStartModuleMapRecentTick): at one run an hour the map's watermark was up to an hour old, and the overlay a composed panel reads
           from the watermark on was 10 to 70 minutes wide. */

        /* #5448: the seventh tenant, same contract — its own method, its own catch-all, one awaited statement, LAST.
           The PLAN_REGRESSION per-day totals builder needs no TimescaleDB either (collect.plan_regression_daily and
           its built table are plain tables), so it sits outside the gate, directly after the I/O rollup: a builder
           that runs out its budget never makes the cheaper tenants above it wait, and a fault here skips nothing. */
        await BuildPlanRegressionDailyAsync(stoppingToken);

        /* #11499: the index rebuild, after every hourly builder of this tick (the host and heatmap rollups inside the TimescaleDB gate above, the
           PostgreSQL I/O rollup before the PLAN_REGRESSION builder), so it never rebuilds an index a builder is deleting from and inserting into. It
           takes the builders' gate, which keeps it from a catch-up run. Its own method, its own catch-all. */
        await RebuildBloatedStoreIndexesAsync(stoppingToken);

        /* #12193: the one-time rebuild of the stored statement text table's indexes, after the stamp and the fingerprint rollup above and after the
           rebuild above (each is awaited, so no two rebuilds overlap). Its own method, its own catch-all. */
        await RebuildPgStatementTextIndexesAsync(stoppingToken);
    }

    /// <summary>
    /// #9411: the recorder the passes write each step's row through (<see cref="StorePassSteps"/>). Made on first use, after the store is open, and
    /// never fails or slows a step: a write that fails is logged and the pass goes on.
    /// </summary>
    private StorePassSteps.Recorder PassSteps => _passSteps ??= new StorePassSteps.Recorder(_postgres!, _logger, shutdown: _stoppingToken);

    private StorePassSteps.Recorder? _passSteps;

    /// <summary>#9411: the host's stopping token, kept so the step recorder can tell a shutdown from a step that ran out its own time slice.</summary>
    private CancellationToken _stoppingToken;

    /// <summary>#9411: the step row's note for builds a tick left to the next one, or null when it left none.</summary>
    private static string? DeferredText(int deferred) => deferred > 0 ? $"{deferred} left for the next tick" : null;

    /// <summary>
    /// #9711: the host hourly rollup tick as step counts. A prune slice that failed is caught inside the tick so the builds still run. It counts as
    /// one failure here and its text leads the detail, ahead of the deferred note, so the step records as failed while the rollup grows past its horizon.
    /// </summary>
    internal static StorePassSteps.StepCounts HostHourlyStepCounts(QueryStatsHostHourly.TickResult tick)
    {
        var deferred = DeferredText(tick.Deferred);
        var detail = tick.PruneFailure is null ? deferred : deferred is null ? tick.PruneFailure : $"{tick.PruneFailure}; {deferred}";
        return new StorePassSteps.StepCounts(Built: tick.HoursBuilt, Removed: tick.RowsRemoved, Failed: tick.Failed + (tick.PruneFailure is null ? 0 : 1), Detail: detail);
    }

    /// <summary>
    /// The Query Store daily summary tick as step counts. Built is the days processed. The detail gives the days found unchanged
    /// and the summary rows written of those computed, so a tick that only checked days is not read as rows written.
    /// </summary>
    internal static StorePassSteps.StepCounts QueryStoreTopDailyStepCounts(QueryStoreTopDaily.TickResult tick)
    {
        var parts = new List<string>();
        if (tick.Built > 0)
        {
            parts.Add($"{tick.Unchanged} of {tick.Built} day(s) unchanged, {tick.RowsWritten} of {tick.RowsComputed} summary row(s) written");
        }

        if (DeferredText(tick.Deferred) is { } deferred)
        {
            parts.Add(deferred);
        }

        return new StorePassSteps.StepCounts(
            Built: tick.Built, Removed: tick.DaysRemoved, Failed: tick.Failed, Detail: parts.Count == 0 ? null : string.Join(", ", parts));
    }

    /// <summary>
    /// #10216: the collection log hourly pass as step counts. Built is the rows written. The detail adds the rows recomputed,
    /// because an unchanged pass recomputes rows and writes none.
    /// </summary>
    internal static StorePassSteps.StepCounts CollectionLogHourlyStepCounts(CollectionLogHourly.RollUpResult pass) =>
        new(Built: pass.Written, Detail: $"recomputed {pass.Recomputed} hour rows, wrote {pass.Written}");

    /// <summary>
    /// The recent module-map refresh's tick body (#4605, own 15-minute timer since #9960): keeps the <c>collect.module_map</c>
    /// watermark within about 15 minutes of procedure_stats (<see cref="DarlingModuleMap.RefreshRecentAsync"/>). It can overlap the
    /// daily repair (<c>RefreshAsync</c>) because the statement is concurrency-safe (ordered upsert, a watermark that only moves forward).
    /// </summary>
    private async Task RefreshModuleMapRecentAsync(CancellationToken stoppingToken)
    {
        try
        {
            await PassSteps.StepAsync(StorePassSteps.ModuleMapRecentPass, "module_map_refresh", async () =>
            {
                await using var connection = await _postgres!.OpenConnectionAsync(StoreSessionNames.ModuleMap, stoppingToken);
                var rows = await DarlingModuleMap.RefreshRecentAsync(connection, _logger, stoppingToken);
                return new StorePassSteps.StepCounts(Built: rows);
            });
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning("module_map recent refresh could not run; the next 15-minute tick retries: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// The stored top query lists' tick body (#13613, see <see cref="QueryStatsTopLists.RunTickAsync"/>). It records a pass step only when
    /// a list was due or the tick threw, because the timer runs every minute.
    /// </summary>
    private async Task BuildQueryStatsTopListsAsync(CancellationToken stoppingToken)
    {
        var full = _queryStatsTopListsFull;
        var started = DateTime.UtcNow;
        var clock = Stopwatch.StartNew();
        QueryStatsTopLists.TickResult? tick = null;
        string? failure = null;
        try
        {
            tick = await QueryStatsTopLists.RunTickAsync(_postgres!, started, full, _logger, stoppingToken);
        }
        catch (Exception ex) when (!stoppingToken.IsCancellationRequested)
        {
            failure = ex.Message;
            _logger.LogWarning("The stored top query lists could not be built, and a later tick retries: {Message}", ex.Message);
        }
        finally
        {
            var next = NextQueryStatsTopListsTick(full, tick);
            _queryStatsTopListsFull = next.Full;
            _nextQueryStatsTopListsUtc = DateTime.UtcNow + next.Wait;
        }

        if (failure is not null || tick is { Due: > 0 })
        {
            var counts = tick is null
                ? default
                : new StorePassSteps.StepCounts(
                    Built: tick.Built, Failed: tick.Failed, Skipped: tick.Skipped,
                    Detail: tick.Skipped
                        ? "a manual refresh held the lock"
                        : $"{tick.Due} due, {tick.Deferred} left for the next tick, {tick.Failed} failed");
            await PassSteps.RecordAsync(
                StorePassSteps.QueryStatsTopListsPass, "query_stats_top_lists", started, clock.Elapsed, counts, failure);
        }
    }

    /// <summary>
    /// Whether the next tick of the stored top query lists also looks for missing older days, and how long it waits.
    /// <paramref name="last"/> is null when the tick threw. A full look that did not finish is owed again.
    /// </summary>
    internal static (bool Full, TimeSpan Wait) NextQueryStatsTopListsTick(bool wasFull, QueryStatsTopLists.TickResult? last)
    {
        if (last is null)
        {
            return (wasFull, QueryStatsTopListsRetryInterval);
        }

        return (
            last.Deferred > 0 || (wasFull && (last.Skipped || last.Failed > 0)),
            last is { Due: > 0, Built: 0 } ? QueryStatsTopListsRetryInterval : QueryStatsTopListsInterval);
    }

    /// <summary>
    /// The hourly store-maintenance tick's rollup of the differenced PostgreSQL I/O counters that long <c>get_pg_io_stats</c> windows
    /// read (#5495, see <see cref="PgIoStatsHourlyBuilder.RunTickAsync(NpgsqlDataSource, DateTime, ILogger, CancellationToken)"/>).
    /// The fill is bounded by <see cref="PgIoStatsHourlyBuilder.TickBudget"/>.
    /// </summary>
    private async Task BuildPgIoStatsHourlyAsync(CancellationToken stoppingToken)
    {
        try
        {
            await PassSteps.StepAsync(StorePassSteps.StoreMaintenancePass, "pg_io_stats_hourly", async () =>
            {
                var tick = await PgIoStatsHourlyBuilder.RunTickAsync(_postgres!, DateTime.UtcNow, _logger, stoppingToken);
                return new StorePassSteps.StepCounts(Built: tick.Built, Failed: tick.Failed, Detail: DeferredText(tick.Deferred));
            });
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning("PostgreSQL I/O hourly rollup could not run; the next hourly tick retries: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Hourly store-maintenance tenant (#12181): stamps stored statement text rows with their fingerprint, ahead of the fingerprint
    /// rollup (<see cref="PgStatementTextStamp.RunTickAsync(NpgsqlDataSource, ILogger, CancellationToken)"/>).
    /// </summary>
    private async Task StampPgStatementTextAsync(CancellationToken stoppingToken)
    {
        try
        {
            await PassSteps.StepAsync(StorePassSteps.StoreMaintenancePass, "pg_statement_text_stamp", async () =>
            {
                var tick = await PgStatementTextStamp.RunTickAsync(_postgres!, _logger, stoppingToken);
                return new StorePassSteps.StepCounts(
                    Built: tick.Stamped, Failed: tick.Failed,
                    Detail: tick.Left > 0 ? $"{tick.Finished} server(s) finished, {tick.Left} left for the next tick" : null);
            });
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning("PostgreSQL stored statement text stamp could not run; the next hourly tick retries: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// The step detail of the fingerprint rollup: the hours the tick's budget did not reach, the older hours held for the stored text stamp, the hours the repair rebuilt in the tick, the hours still to repair after the
    /// stamp (#12181) and the servers whose repair made no progress for a run of ticks (#12215).
    /// </summary>
    internal static string? FingerprintHourlyDetail(int deferred, int held, int repaired, int repairLeft, int repairStalled)
    {
        var parts = new List<string>();
        if (DeferredText(deferred) is { } deferredText)
        {
            parts.Add(deferredText);
        }

        if (held > 0)
        {
            parts.Add($"{held} older hour(s) held until the stored statement text is stamped");
        }

        if (repaired > 0)
        {
            parts.Add($"{repaired} hour(s) repaired");
        }

        if (repairLeft > 0)
        {
            parts.Add($"{repairLeft} hour(s) left to repair");
        }

        if (repairStalled > 0)
        {
            parts.Add($"{repairStalled} server(s) with no repair progress for {PgStatementFingerprintHourlyBuilder.RepairStalledHours} hours or more");
        }

        return parts.Count == 0 ? null : string.Join(", ", parts);
    }

    /// <summary>
    /// Hourly store-maintenance tenant (#12050): the rollup of PostgreSQL statement activity by fingerprint that
    /// <c>get_query_fleet_summary</c> reads
    /// (<see cref="PgStatementFingerprintHourlyBuilder.RunTickAsync(NpgsqlDataSource, DateTime, ILogger, CancellationToken)"/>).
    /// </summary>
    private async Task BuildPgStatementFingerprintHourlyAsync(CancellationToken stoppingToken)
    {
        try
        {
            await PassSteps.StepAsync(StorePassSteps.StoreMaintenancePass, "pg_statement_fingerprint_hourly", async () =>
            {
                var tick = await PgStatementFingerprintHourlyBuilder.RunTickAsync(_postgres!, DateTime.UtcNow, _logger, stoppingToken);
                return new StorePassSteps.StepCounts(Built: tick.Built + tick.Repaired, Failed: tick.Failed, Detail: FingerprintHourlyDetail(tick.Deferred, tick.Held, tick.Repaired, tick.RepairLeft, tick.RepairStalled));
            });
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning("PostgreSQL statement fingerprint hourly rollup could not run; the next hourly tick retries: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Hourly store-maintenance tenant (#10435): writes the day's stored Overview baselines for the CPU and I/O lanes, bounded by
    /// <see cref="OverviewBaselineWriter.TickBudget"/> (<see cref="OverviewBaselineWriter.RunTickAsync"/>). The provider shares the
    /// process's baseline tier, so a written entry is also the day's cached answer.
    /// </summary>
    private async Task WriteOverviewBaselinesAsync(CancellationToken stoppingToken)
    {
        try
        {
            var provider = _overviewBaselineProvider ??= new PgBaselineProvider(_postgres!, _logger, _baselineCache);
            await PassSteps.StepAsync(StorePassSteps.StoreMaintenancePass, "overview_baselines", async () =>
            {
                var tick = await OverviewBaselineWriter.RunTickAsync(
                    _postgres!, provider.ComputeEntryToStoreAsync, DateTime.UtcNow, OverviewBaselineWriter.TickBudget, TimeProvider.System, _logger, stoppingToken);
                return new StorePassSteps.StepCounts(
                    Built: tick.Written, Failed: tick.Failed,
                    Detail: tick.Due ? $"{tick.Skipped} already written{(tick.Deferred > 0 ? $", {tick.Deferred} left for the next tick" : "")}" : "not due before 00:15 UTC");
            });
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning("Overview baselines could not be written; the next hourly tick retries: {Message}", ex.Message);
        }
    }

    /// <summary>#10435: the Overview baseline writer's provider, made on the first tick.</summary>
    private PgBaselineProvider? _overviewBaselineProvider;

    /// <summary>#10531: the saved projection check pass's deadline. It stops there and the next hourly pass resumes.</summary>
    internal static readonly TimeSpan PerfCastCheckPassBudget = TimeSpan.FromSeconds(60);

    /// <summary>#10531: perfCast.guardrailToleranceCpuPoints, set from darling.json at start.</summary>
    private double _perfCastToleranceCpuPoints = PerformanceMonitor.Analysis.PerfCast.PerfCastProjectionCheckRules.DefaultToleranceCpuPoints;

    /// <summary>
    /// #10531: the hourly check of saved PerfCast projections against what happened, on its own deadline
    /// (<see cref="PerfCastCheckPassBudget"/>, see <see cref="PerfCastProjectionCheckStore.RunPassAsync"/>). Its own catch-all.
    /// </summary>
    private async Task CheckPerfCastProjectionsAsync(CancellationToken stoppingToken)
    {
        try
        {
            await PassSteps.StepAsync(StorePassSteps.PerfCastChecksPass, "perfcast_projection_checks", async () =>
            {
                var pass = await PerfCastProjectionCheckStore.RunPassAsync(
                    _postgres!, DateTime.UtcNow, _perfCastToleranceCpuPoints, PerfCastCheckPassBudget, TimeProvider.System, _logger, stoppingToken);
                return new StorePassSteps.StepCounts(
                    Built: pass.Checked, Failed: pass.Failed,
                    Detail: $"{pass.Missed} missed, {pass.Skipped} skipped, {pass.Outcomes} outcomes{(pass.Deferred > 0 ? $", {pass.Deferred} left for the next pass" : "")}");
            });
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning("PerfCast projection checks could not run; the next hourly pass retries: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// #10531: the hourly rule pass over PerfCast marks of resolved (<see cref="PerfCastMarkRulePass.RunPassAsync"/>), on its own
    /// deadline (<see cref="PerfCastMarkRulePass.Budget"/>), recorded as a step of the PerfCast checks pass. Its own catch-all.
    /// </summary>
    private async Task CheckPerfCastMarksAsync(CancellationToken stoppingToken)
    {
        try
        {
            await PassSteps.StepAsync(StorePassSteps.PerfCastChecksPass, "perfcast_mark_rules", async () =>
            {
                var pass = await PerfCastMarkRulePass.RunPassAsync(
                    _postgres!, DateTime.UtcNow, PerfCastMarkRulePass.Budget, TimeProvider.System, _logger, stoppingToken);
                return new StorePassSteps.StepCounts(
                    Built: pass.Seen + pass.Checked, Failed: pass.Failed,
                    Detail: $"{pass.Seen} still in the data, {pass.Checked} not raised, {pass.Skipped} not evaluated{(pass.Deferred > 0 ? $", {pass.Deferred} left for the next pass" : "")}");
            });
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning("PerfCast mark rules could not run; the next hourly pass retries: {Message}", ex.Message);
        }
    }

    /// <summary>#10536: the row the last applied-change pass's deadline stopped on (<see cref="PerfCastAppliedChangePassResult.ResumeAfterId"/>),
    /// 0 when the last pass reached every row. Held in the process: a restart reads every open row in id order again.</summary>
    private long _perfCastAppliedResumeAfterId;

    /// <summary>
    /// #10536: the hourly PerfCast applied-change pass (<see cref="PerfCastAppliedChangePass.RunPassAsync"/>), on its own deadline
    /// (<see cref="PerfCastAppliedChangePass.Budget"/>), a step of the PerfCast checks pass.
    /// </summary>

    private async Task MeasurePerfCastAppliedChangesAsync(CancellationToken stoppingToken)
    {
        try
        {
            await PassSteps.StepAsync(StorePassSteps.PerfCastChecksPass, "perfcast_applied_changes", async () =>
            {
                var pass = await PerfCastAppliedChangePass.RunPassAsync(
                    _postgres!, DateTime.UtcNow, PerfCastAppliedChangePass.Budget, TimeProvider.System, _logger, stoppingToken,
                    resumeAfterId: _perfCastAppliedResumeAfterId);
                _perfCastAppliedResumeAfterId = pass.ResumeAfterId;
                return new StorePassSteps.StepCounts(
                    Built: pass.Started + pass.Measured + pass.Unmeasured, Failed: pass.Failed,
                    Detail: $"{pass.Started} started, {pass.Measured} measured, {pass.Unmeasured} unmeasured, {pass.StillMeasuring} still measuring{(pass.StartedElsewhere > 0 ? $", {pass.StartedElsewhere} started by another service" : "")}{(pass.Reopened > 0 ? $", {pass.Reopened} reopened by a later record" : "")}{(pass.Deferred > 0 ? $", {pass.Deferred} left for the next pass" : "")}");
            });
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning("PerfCast applied changes could not be measured; the next hourly pass retries: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Hourly tenant for the io daily's stored per-day unique-query count (#11247): <see cref="QueryStatsIoDailyCount.RunPassAsync"/>.
    /// A pass that cannot run (no io daily, an unreadable refresh window, a manual refresh holding the lock) records itself as
    /// skipped with the reason.
    /// </summary>
    private async Task BuildQueryStatsIoDailyCountAsync(CancellationToken stoppingToken)
    {
        try
        {
            await PassSteps.StepAsync(StorePassSteps.StoreMaintenancePass, "query_stats_io_daily_count", async () =>
            {
                var pass = await QueryStatsIoDailyCount.RunPassAsync(_postgres!, _logger, stoppingToken);
                return new StorePassSteps.StepCounts(Built: pass.Counted, Removed: pass.Removed, Failed: pass.Failed, Detail: pass.Detail, Skipped: pass.Skipped);
            });
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning("Query stats io daily counts could not run; the next hourly tick retries: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// #11750, #11751: merges the daily rollups' compressed 1-day chunks and the five raw event tables' compressed chunks into 7-day
    /// chunks (<see cref="DailyChunkMerge.MergeWeeksAsync(NpgsqlDataSource, ILogger, DateTime, CancellationToken)"/>). A week held by
    /// another session, and weeks the time share left, are named in the detail. TimescaleDB below 2.19.0 records the step as skipped.
    /// </summary>
    private async Task MergeDailyRollupChunksAsync(CancellationToken stoppingToken)
    {
        try
        {
            await PassSteps.StepAsync(StorePassSteps.StoreMaintenancePass, "daily_chunk_merge", async () =>
            {
                var pass = await DailyChunkMerge.MergeWeeksAsync(_postgres!, _logger, DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified), stoppingToken);
                return DailyChunkMergeStepCounts(pass);
            });
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning("Daily rollup chunk merge could not run; the next hourly tick retries: {Message}", ex.Message);
        }
    }

    /// <summary>#11750: the chunk merge pass as step counts. A week left to the next tick (held by another session, or past the time share) is named in the detail.</summary>
    internal static StorePassSteps.StepCounts DailyChunkMergeStepCounts(DailyChunkMerge.MergePassResult pass)
    {
        if (pass.Skipped)
        {
            return new StorePassSteps.StepCounts(Skipped: true, Detail: pass.Detail);
        }

        var parts = new List<string>();
        if (pass.LockSkipped > 0)
        {
            parts.Add($"{pass.LockSkipped} week(s) held by another session");
        }

        if (pass.Deferred > 0)
        {
            parts.Add($"{pass.Deferred} week(s) left for the next tick");
        }

        return new StorePassSteps.StepCounts(Built: pass.Merged, Failed: pass.Failed, Detail: parts.Count == 0 ? null : string.Join(", ", parts));
    }

    /// <summary>The step's detail when the builders' gate is busy: a catch-up run never rebuilds an index, so the next hourly tick is what retries it.</summary>
    private const string IndexRebuildBusyDetail = "a catch-up tick was still running, so the next hourly tick retries the index rebuild";

    /// <summary>
    /// #11499: rebuilds the bloated indexes of the tables the hourly builders clear and fill (<see cref="StoreIndexRebuild"/>), after
    /// every hourly builder and under their gate, so a catch-up run holding the gate makes this pass record itself as skipped. It
    /// holds the gate for up to indexes times <see cref="StoreIndexRebuild.RebuildCommandTimeoutSeconds"/>, delaying a catch-up run.
    /// </summary>
    private async Task RebuildBloatedStoreIndexesAsync(CancellationToken stoppingToken)
    {
        try
        {
            await PassSteps.StepAsync(StorePassSteps.StoreMaintenancePass, StoreIndexRebuild.StepName, async () =>
            {
                var result = default(StoreIndexRebuild.Result);
                var ran = await _queryStatsCatchUp.TryRunExclusiveAsync(
                    async () => result = await StoreIndexRebuild.RunAsync(_postgres!, _logger, StoreIndexRebuild.RebuildThresholdBytes, stoppingToken),
                    stoppingToken);
                if (!ran)
                {
                    return new StorePassSteps.StepCounts(Skipped: true, Detail: IndexRebuildBusyDetail);
                }

                return new StorePassSteps.StepCounts(Built: result.Rebuilt, Removed: result.Dropped, Failed: result.Failed, Detail: result.Detail);
            });
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning("Store index rebuild could not run; the next hourly tick retries: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// #12193: rebuilds the stored statement text table's indexes once, after the stamp has written every enabled server's rows
    /// (<see cref="PgStatementTextIndexRebuild"/>). A tick that finds it done or the stamp running records a skipped step, and one
    /// that must retry a failed step (<see cref="PgStatementTextIndexRebuild.StepCountsFor"/>).
    /// </summary>
    private async Task RebuildPgStatementTextIndexesAsync(CancellationToken stoppingToken)
    {
        try
        {
            await PassSteps.StepAsync(StorePassSteps.StoreMaintenancePass, PgStatementTextIndexRebuild.StepName, async () =>
            {
                var result = await PgStatementTextIndexRebuild.RunOnceAsync(_postgres!, _logger, stoppingToken);
                return PgStatementTextIndexRebuild.StepCountsFor(result);
            });
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning("PostgreSQL stored statement text index rebuild could not run; the next hourly tick retries: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// The hourly tick's seventh tenant (#5448): builds the per-day per-plan totals PLAN_REGRESSION reads for closed days (see
    /// <see cref="PlanRegressionDaily.RunTickAsync(NpgsqlDataSource, DateTime, ILogger, CancellationToken)"/>). Its own catch-all.
    /// </summary>
    private async Task BuildPlanRegressionDailyAsync(CancellationToken stoppingToken)
    {
        try
        {
            await PassSteps.StepAsync(StorePassSteps.StoreMaintenancePass, "plan_regression_daily", async () =>
            {
                var tick = await PlanRegressionDaily.RunTickAsync(_postgres!, DateTime.UtcNow, _logger, stoppingToken);
                return new StorePassSteps.StepCounts(
                    Built: tick.Built + tick.BlocksBuilt, Removed: tick.DaysRemoved + tick.BlocksRemoved,
                    Failed: tick.Failed + tick.BlocksFailed, Detail: DeferredText(tick.Deferred));
            });
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning("PLAN_REGRESSION daily totals could not run; the next hourly tick retries: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// The Query Store compose rollup's tick body (#5582, #7762): the stamp-grain rollup the composer's Query Store panels read for
    /// hours before the last <see cref="QueryStoreComposeStamp.BuildLag"/>
    /// (<see cref="QueryStoreComposeStamp.RunTickAsync(Npgsql.NpgsqlDataSource, DateTime, int, ILogger, CancellationToken)"/>). At most
    /// <see cref="QueryStoreComposeStamp.MaxBuildsPerTick"/> hours per tick, stale hours first.
    /// </summary>
    private async Task BuildQueryStoreComposeStampAsync(CancellationToken stoppingToken)
    {
        try
        {
            await PassSteps.StepAsync(StorePassSteps.QueryStoreComposePass, "query_store_compose_stamp", async () =>
            {
                var tick = await QueryStoreComposeStamp.RunTickAsync(
                    _postgres!, DateTime.UtcNow, DarlingRetention.QueryStoreIntervalWideRetentionDays, _logger, stoppingToken);
                return new StorePassSteps.StepCounts(
                    Built: tick.Built + tick.DaysBuilt, Removed: tick.HoursRemoved, Failed: tick.Failed + tick.DaysFailed, Detail: DeferredText(tick.Deferred));
            });
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning("Query Store compose rollup could not run; the next 15-minute tick retries: {Message}", ex.Message);
        }

        /* #5867: the hours whose build now waits a day between attempts raise the Compose Rollup Hours Stuck self-alert, from its own
           read after the tick. */
        if (_selfAlerts is not null)
        {
            await EvaluateComposeHoursStuckAsync(stoppingToken);
        }
    }

    /// <summary>
    /// #5867: hands the compose builder's failure record to <see cref="DarlingSelfAlertEvaluator.EvaluateComposeHoursStuckAsync"/>. A
    /// failed read sends no report, so the standing alert is held, not resolved on uncertainty. Exempt from #3013's swallowed-read
    /// counter, which would add a read to the fleet-scoped inventory the get_collection_health descriptions carry.
    /// </summary>
    private async Task EvaluateComposeHoursStuckAsync(CancellationToken cancellationToken)
    {
        IReadOnlyList<QueryStoreComposeStamp.HourFailure> failures;
        try
        {
            await using var connection = await _postgres!.OpenConnectionAsync(StoreSessionNames.ComposeStuckCheck, cancellationToken);
            failures = await QueryStoreComposeStamp.ReadFailuresAsync(connection, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning(
                "Query Store compose rollup: the failure record could not be read for the self-alert; the standing alert is held this tick: {Message}",
                ex.Message);
            return;
        }

        await _selfAlerts!.EvaluateComposeHoursStuckAsync(failures, cancellationToken);
    }

    /// <summary>
    /// The hourly tick's fifth tenant (#5094): builds the per-day Query Store summary the long windows of
    /// <c>get_query_store_top</c> read (see <see cref="QueryStoreTopDaily.RunTickAsync"/>). Its own catch-all.
    /// </summary>
    private async Task BuildQueryStoreTopDailyAsync(CancellationToken stoppingToken)
    {
        try
        {
            await PassSteps.StepAsync(StorePassSteps.StoreMaintenancePass, "query_store_top_daily", async () =>
            {
                var tick = await QueryStoreTopDaily.RunTickAsync(
                    _postgres!, DateTime.UtcNow, DarlingRetention.QueryStoreIntervalWideRetentionDays, _logger, stoppingToken);
                return QueryStoreTopDailyStepCounts(tick);
            });
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning("Query Store top daily summary could not run; the next hourly tick retries: {Message}", ex.Message);
        }

        /* #8784: the per-day module execution summary is copied from the days the pass above just built, so it runs straight after it, on the
           same tick. Its own catch, so a failure here leaves the Query Store summary's work standing. */
        try
        {
            await PassSteps.StepAsync(StorePassSteps.StoreMaintenancePass, "object_executions_daily", async () =>
            {
                var tick = await ObjectExecutionsDaily.RunTickAsync(_postgres!, DateTime.UtcNow, _logger, stoppingToken);
                return new StorePassSteps.StepCounts(Built: tick.Copied, Failed: tick.Failed, Detail: DeferredText(tick.Deferred));
            });
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning("Object executions daily summary could not run; the next hourly tick retries: {Message}", ex.Message);
        }

        /* #8784 part 2: the per-day summary of the names Query Store statements referenced, built from the same days and applying the
           retention the pass above just applied, so it runs straight after it. Its own catch, so a failure here leaves the work above standing. */
        try
        {
            await PassSteps.StepAsync(StorePassSteps.StoreMaintenancePass, "object_references_daily", async () =>
            {
                var tick = await ObjectReferencesDaily.RunTickAsync(_postgres!, DateTime.UtcNow, _logger, stoppingToken);
                return new StorePassSteps.StepCounts(Built: tick.Built, Failed: tick.Failed, Detail: DeferredText(tick.Deferred));
            });
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning("Object references daily summary could not run; the next hourly tick retries: {Message}", ex.Message);
        }

        /* #9110: the per-day successful job outcomes the Job History read's per-job average and last success read whole days from, built by collection_time against a watermark. It reads
           job_history, not the Query Store tables, so it has no dependence on the passes above; it sits here to run on the same hourly tick,
           with its own catch so a failure leaves their work standing. */
        try
        {
            await PassSteps.StepAsync(StorePassSteps.StoreMaintenancePass, "job_outcome_daily", async () =>
            {
                var tick = await JobOutcomeDaily.RunTickAsync(_postgres!, null, _logger, stoppingToken);
                return new StorePassSteps.StepCounts(
                    Built: tick.Steps, Removed: tick.DaysRemoved, Failed: tick.Failed, Detail: tick.Deferred ? "the rest follows on the next tick" : null);
            });
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning("Job outcome daily summary could not run; the next hourly tick retries: {Message}", ex.Message);
        }

        /* #9349: the persisted object usage chain get_object_usage reads: each pair's new index_object_stats snapshots are folded forward in
           the builder's own transactions. It reads index_object_stats, not the Query Store tables, so it has no dependence on the passes above;
           bounded by its step cap and MaxTickDuration, with its own catch so a failure leaves their work standing. Never on a request path. */
        try
        {
            var chain = default(ObjectUsageChainTick.TickResult);
            await PassSteps.StepAsync(StorePassSteps.StoreMaintenancePass, "object_usage_chain", async () =>
            {
                chain = await ObjectUsageChainTick.RunTickAsync(_postgres!, _logger, stoppingToken);
                return new StorePassSteps.StepCounts(
                    Built: chain.Steps, Failed: chain.Failed, Detail: chain.Deferred ? "the rest follows on the next tick" : null);
            });
            if (chain.Steps > 0 || chain.Failed > 0 || chain.Deferred)
            {
                _logger.LogInformation(
                    "Object usage chain: {Steps} snapshot(s) folded over {Pairs} pair(s), {Failed} failed{Deferred}",
                    chain.Steps, chain.PairsBuilt, chain.Failed, chain.Deferred ? "; the rest follows on the next tick" : string.Empty);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning("Object usage chain could not run; the next hourly tick retries: {Message}", ex.Message);
        }

        /* #9111: the closed-day rollups the Query Store grid and its slicer read whole UTC days from. It reads the interval table the
           daily summary above reads and writes its own three tables, so it has its own catch and a failure leaves the passes above standing. */
        await RunQueryStoreClosedDayTickAsync(stoppingToken);

        /* #9164: the hourly host rollup of query_stats the top-queries read ranks whole hours from (HostHourlyBuilder). It reads query_stats and
           the count ledger, and writes its own two tables, so it has its own catch and a failure leaves the passes above standing. #9993: this
           is one capped tick, under the gate it shares with the heatmap builder and the catch-up. A tick that leaves work behind is followed by
           the catch-up run, which the launch loop starts once this hourly tick has ended (TryStartQueryStatsCatchUp). */
        try
        {
            await _queryStatsCatchUp.RunHourlyTickAsync(HostHourlyBuilder(buildPacerFactory: null), WriteStoreMaintenanceStepAsync, stoppingToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning("Query stats host hourly rollup could not run; the next hourly tick retries: {Message}", ex.Message);
        }

        /* #9993: the Query Heatmap's hourly cells, built from the same raw rows and held to the same horizon as the host rollup above
           (HeatmapHourlyBuilder). It has its own tables and its own catch, so a failure here leaves the host rollup standing and the reverse.
           One capped tick under the same gate, followed by the same catch-up run when it leaves work behind. */
        try
        {
            await _queryStatsCatchUp.RunHourlyTickAsync(HeatmapHourlyBuilder(buildPacerFactory: null), WriteStoreMaintenanceStepAsync, stoppingToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning("Query heatmap hourly could not run; the next hourly tick retries: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// #9690: the step row for one closed-day tick. A prune slice that failed counts as one failure and its text leads the detail, ahead of the deferred
    /// text: the tick goes on to the builds, but a prune that fails every tick must show as a failed step and not as an ok one.
    /// </summary>
    internal static StorePassSteps.StepCounts QueryStoreClosedDayStepCounts(QueryStoreClosedDayRollup.TickResult tick)
    {
        var deferred = DeferredText(tick.Deferred + tick.HoursDeferred);
        var detail = tick.PruneFailure is null ? deferred : deferred is null ? tick.PruneFailure : $"{tick.PruneFailure}. {deferred}";
        return new StorePassSteps.StepCounts(
            Built: tick.Built + tick.HoursBuilt + tick.ClutterDaysFolded, Removed: tick.DaysRemoved + tick.HoursRemoved,
            Failed: tick.Failed + tick.HoursFailed + tick.ClutterDaysFailed + (tick.PruneFailure is null ? 0 : 1), Detail: detail);
    }

    /// <summary>
    /// The closed-day rollup pass of the hourly tick (#9111), with its own catch so earlier passes stand. The clutter step uses
    /// <see cref="DarlingRetention.QueryStoreStatsPurgeRetentionDays"/> so it agrees with the purge (#9173, #9221).
    /// </summary>
    internal async Task RunQueryStoreClosedDayTickAsync(CancellationToken stoppingToken)
    {
        try
        {
            await PassSteps.StepAsync(StorePassSteps.StoreMaintenancePass, "query_store_closed_day", async () =>
            {
                var tick = await QueryStoreClosedDayRollup.RunTickAsync(
                    _postgres!, DateTime.UtcNow, DarlingRetention.QueryStoreIntervalWideRetentionDays,
                    DarlingRetention.QueryStoreStatsPurgeRetentionDays(_scheduleOverrides),
                    _logger, stoppingToken,
                    async token => new AttentionLegacyCopyPacer(await RetentionWalPacer.CreateAsync(_postgres!, _logger, token)));
                return QueryStoreClosedDayStepCounts(tick);
            });
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning("Query Store closed-day rollups could not run; the next hourly tick retries: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// The plain-text collection_log run-record for <c>purge_now</c>'s raw-table step (#4825). Status is WARNING when a relation ended
    /// <c>gate_error</c> or <c>run_failed</c>, otherwise SUCCESS: a relation the gate holds on purpose (<c>not_covered</c>,
    /// <c>hole</c>, <c>epoch_stale</c>, <c>gate_unknown</c>) is not a failure.
    /// </summary>
    internal static (string Status, string Message) BuildRawPurgeNowRunRecord(
        string runLabel, IReadOnlyList<RawPurgeNowEntry> entries)
    {
        var lines = new List<string>(entries.Count + 1) { $"{runLabel}, raw tables:" };
        var failed = false;
        foreach (var entry in entries)
        {
            lines.Add($"{entry.Relation}: {entry.Outcome} - {entry.Note}");
            failed |= entry.Outcome is "gate_error" or "run_failed";
        }

        return (failed ? "WARNING" : "SUCCESS", string.Join("\n", lines));
    }

    /// <summary>One relation's line in <c>purge_now</c>'s raw-table report (#4427, #4825).</summary>
    internal readonly record struct RawPurgeNowEntry(string Relation, string Outcome, string Note);

    /// <summary>
    /// Wraps a purge delegate (the daily one or <c>purge_now</c>, #4825) so <see cref="_purgeTask"/> never faults unobserved,
    /// since nothing awaits it while it runs. <see cref="OperationCanceledException"/> is swallowed: it is the normal shutdown drain.
    /// </summary>
    private async Task RunTrackedAsync(Func<CancellationToken, Task> startPurge, CancellationToken stoppingToken)
    {
        try
        {
            await startPurge(stoppingToken);
        }
        catch (OperationCanceledException)
        {
            /* Expected on shutdown drain. */
        }
        catch (Exception ex) when (IsStopping(ex, stoppingToken))
        {
            /* #9392: a dependency the host disposed while the purge was still using it, once the service is stopping. */
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "retention purge failed");
        }
    }

    /// <summary>#6044: the module map repair runs at most once per this span.</summary>
    internal static readonly TimeSpan ModuleMapRepairInterval = TimeSpan.FromHours(24);

    private DateTime? _lastModuleMapRepairUtc;

    /// <summary>Whether the retention pass has read its last run times from the store. Used only inside the purge slot.</summary>
    private bool _purgeTimesRestored;

    /// <summary>
    /// #14046: reads when the purge and the module map repair last finished, so a restart does not repeat them. When the purge is not
    /// due, moves <c>_nextPurgeUtc</c> to 24 hours after its start and returns that start. Null means purge and repair at once.
    /// </summary>
    private async Task<DateTime?> RestorePurgeTimesAsync(DateTime nowUtc, NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        _purgeTimesRestored = true;
        DateTime? purgeUtc;
        DateTime? repairUtc;
        try
        {
            var sinceUtc = nowUtc - s_purgeInterval;
            purgeUtc = await StorePassSteps.NewestRunIfOkAsync(
                postgres, StorePassSteps.RetentionPurgePass, StorePassSteps.PurgeStep, sinceUtc, cancellationToken);
            repairUtc = await StorePassSteps.NewestRunIfOkAsync(
                postgres, StorePassSteps.RetentionPurgePass, StorePassSteps.ModuleMapRepairStep, sinceUtc, cancellationToken);
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            _logger.LogWarning("The last retention purge and module map repair times could not be read, so both run now: {Message}", ex.Message);
            return null;
        }

        if (purgeUtc is not { } purgedUtc || CollectorCadence.IntervalElapsed(purgedUtc, nowUtc, s_purgeInterval))
        {
            return null;
        }

        /* Only a repair from this purge's own pass counts, and it counts from the pass start: an older one, or its own later start,
           would miss the next daily pass and leave more than DarlingModuleMap.DailyRepairSlack between two repairs. */
        _lastModuleMapRepairUtc = repairUtc > purgedUtc && repairUtc <= nowUtc ? purgedUtc : null;

        var nextUtc = purgedUtc + s_purgeInterval;
        lock (_purgeTaskLock)
        {
            _nextPurgeUtc = nextUtc;
        }

        _logger.LogInformation(
            "The retention purge that started at {StartedUtc:O} finished before the service restarted, so the next one is due at {DueUtc:O}",
            purgedUtc, nextUtc);
        return purgedUtc;
    }

    /// <summary>#14046: the purge's step row. A purge that left tables, on its time budget or by a failure, is not ok.</summary>
    internal static StorePassSteps.StepCounts PurgeStepCounts(PurgeSummary summary) => new(
        Removed: summary.TotalPurged,
        Failed: summary.Failures + summary.TablesLeftOnBudget,
        Detail: summary.StoppedOnBudget
            ? $"stopped on its time budget with {CountText.Plural(summary.TablesLeftOnBudget, "table")} left, {summary.Failures} failed"
            : null);

    /// <summary>#14046: the end of a <c>purge_now</c>. One that stopped on its time budget records a failed purge step, so a restart before
    /// its follow-up still purges at once. One that finished records nothing: it does less than the daily pass.</summary>
    internal async Task NoteManualPurgeEndedAsync(PurgeSummary summary, DateTime startedUtc, DateTime endUtc)
    {
        NotePurgePassEnded(summary, endUtc);
        if (summary.StoppedOnBudget)
        {
            await PassSteps.RecordAsync(
                StorePassSteps.RetentionPurgePass, StorePassSteps.PurgeStep, startedUtc, endUtc - startedUtc, PurgeStepCounts(summary));
        }
    }

    /// <summary>#6044: whether the repair is due. No known run, or a run at least
    /// <see cref="ModuleMapRepairInterval"/> ago, or a clock that stepped back past the stamp. Internal so a test can pin it.</summary>
    internal static bool IsModuleMapRepairDue(DateTime? lastSuccessUtc, DateTime nowUtc) =>
        lastSuccessUtc is not { } last || nowUtc < last || nowUtc - last >= ModuleMapRepairInterval;

    /// <summary>#6044: runs <paramref name="repair"/> when due and stamps the run with <paramref name="passStartUtc"/>, the start of its
    /// daily pass, only when it returns true (a failed or cancelled repair leaves the stamp, so the next pass retries). The purge slot is
    /// single, so passes do not overlap. Returns whether it ran.</summary>
    internal async Task<bool> RunModuleMapRepairIfDueAsync(
        DateTime nowUtc, DateTime passStartUtc, Func<CancellationToken, Task<bool>> repair, CancellationToken cancellationToken)
    {
        if (!IsModuleMapRepairDue(_lastModuleMapRepairUtc, nowUtc))
        {
            return false;
        }

        if (await repair(cancellationToken))
        {
            _lastModuleMapRepairUtc = passStartUtc;
        }

        return true;
    }

    /// <summary>
    /// The daily retention purge's work, run by <see cref="TryStartScheduledPurge"/> as one delegate (#4130):
    /// <see cref="DarlingRetention.PurgeAsync"/>, the AN3 findings cleanup, the #1652 log-file sweep and the module-map refresh.
    /// The first pass after a start purges only when the last purge is due again (#14046). <paramref name="nowUtc"/> is the launch time.
    /// </summary>
    internal async Task RunScheduledPurgeAsync(DateTime nowUtc, NpgsqlDataSource postgres, DarlingConfig config, CancellationToken stoppingToken)
    {
        var clock = Stopwatch.StartNew();
        if (!_purgeTimesRestored && await RestorePurgeTimesAsync(nowUtc, postgres, stoppingToken) is { } purgedUtc)
        {
            await RunModuleMapRepairIfDueAsync(nowUtc, purgedUtc, token => RepairModuleMapAsync(postgres, token), stoppingToken);
            return;
        }

        /* Honor fleet-wide retention overrides (config_collector_schedules, server_id NULL) layered
           on CollectorScheduleDefaults; a per-server override can't apply to a shared-table purge.
           Empty overrides (Stage 1 seeds none) resolve to the defaults — identical behavior. */
        var overrides = _scheduleOverrides;

        /* #4823: the daily sweep paces its WAL. Its deletes used to run flat out and put 6.89 GB of WAL into
           one checkpoint interval, which stalled collection while that checkpoint caught up. This runs off
           the collection loop (_purgeTask), so a longer, paced purge delays nothing. */
        PurgeSummary purgeSummary = default;
        await PassSteps.StepAsync(StorePassSteps.RetentionPurgePass, StorePassSteps.PurgeStep, async () =>
        {
            purgeSummary = await DarlingRetention.PurgeAsync(
                postgres, _timescaleAvailable, _logger, stoppingToken,
                name => StoreConfigProvider.ResolveFleetRetentionDays(name, overrides),
                config.PlanContentRetentionDays,
                paceWal: true,
                collectionPressure: _collectionPressure,
                queryTextPruneGate: _queryTextPruneGate,
                livenessAdopt: _livenessAdopt,
                sightings: _runner?.QueryTagSightings);
            return PurgeStepCounts(purgeSummary);
        });

        /* #5592: a pass the wall budget stopped brings the next scheduled pass forward to within the hour. */
        NotePurgePassEnded(purgeSummary, DateTime.UtcNow);

        /* AN3: findings retention. Both apps' finding stores declare a cleanup but neither
           app schedules it (Lite's DuckDB archive-reset bounds it incidentally); a 24/7
           service must actually invoke it or analysis_findings grows unbounded. Rides the
           daily purge; never throws (logs + degrades). The horizon is the shared base window
           rather than a literal of the same value, so findings stay worth exactly as long as
           the metric data they are correlated against instead of holding at 30 on their own
           if that window ever moves. */
        await new PgFindingStore(postgres, _logger).CleanupOldFindingsAsync(
            retentionDays: DarlingRetention.DataRetentionBaseDays);

        /* #1652: sweep the service's own rolling log files. The provider swept only in its
           constructor, so a service up for months — the normal case — swept once at startup and
           never again while writing a file a day. Rides the daily purge like every other
           maintenance chore; static + best-effort, so the worker needs no reference to the
           provider the host owns and a locked file can never break the tick. */
        DarlingFileLoggerProvider.SweepOldFiles(DarlingFileLoggerProvider.DefaultLogDirectory());

        /* Keep the retained sql_handle->module map current (object_name attribution for old query_stats
           CAGG windows). #6044: the repair is once per 24 hours, not once per pass: a pass the wall budget stopped
           brings the next one forward (#5592), and each repair read 13 to 17 GB, so six a day on a large store.
           The pass still does all its purge work; only this step is skipped. Failure-isolated inside RefreshAsync,
           which reports a failed read so it does not count as a run. #5519: with a watermark it re-reads from
           DailyRepairSlack behind it, not a flat two days; that span is the repair for rows the hourly path
           missed by committing more than WatermarkSlack late. */
        await RunModuleMapRepairIfDueAsync(
            nowUtc + clock.Elapsed, nowUtc, token => RepairModuleMapAsync(postgres, token), stoppingToken);

        /* #4211: the raw hypertable chunk-interval reconcile. Rides the daily purge tick like every other
           maintenance chore above. TimescaleDB-only (chunk_time_interval has no meaning on plain PostgreSQL) and
           behind its own off switch; never throws — a bad reading on one run degrades to "no changes" on the
           next, the same failure shape as the AN3 cleanup just above. */
        if (_timescaleAvailable && config.RawChunkIntervalReconcileEnabled)
        {
            try
            {
                var budgetBytes = await ResolveRawChunkIntervalBudgetBytesAsync(postgres, config, stoppingToken);
                if (budgetBytes is double resolvedBudget)
                {
                    await using var reconcileConnection = await postgres.OpenConnectionAsync(StoreSessionNames.RetentionPurge, stoppingToken);
                    await RawChunkIntervalReconciler.ReconcileAsync(
                        reconcileConnection, resolvedBudget, DateTime.UtcNow, _logger, stoppingToken);
                }
            }
            catch (OperationCanceledException)
            {
                /* Expected on shutdown drain. */
            }
            catch (Exception ex) when (IsStopping(ex, stoppingToken))
            {
                /* #9392: a dependency the host disposed while the reconcile was still using it, once the service is stopping. */
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "raw chunk interval reconcile failed");
            }
        }
    }

    /// <summary>The daily module map repair, recorded as its own step (#14046). Returns false when its read failed.</summary>
    private async Task<bool> RepairModuleMapAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        var outcome = new ModuleMapRefreshOutcome();
        await PassSteps.StepAsync(StorePassSteps.RetentionPurgePass, StorePassSteps.ModuleMapRepairStep, async () =>
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.ModuleMap, cancellationToken);
            var rows = await DarlingModuleMap.RefreshAsync(connection, _logger, outcome, cancellationToken);
            return new StorePassSteps.StepCounts(Built: rows, Failed: outcome.Failed ? 1 : 0);
        });
        return !outcome.Failed;
    }

    /// <summary>
    /// Budget B for <see cref="RawChunkIntervalReconciler.ReconcileAsync"/> (#4211). A managed store uses host RAM
    /// (<c>Memory.TotalBytes</c>), not <see cref="DarlingManagedPostgres.MemorySettings.SharedBuffersMb"/>, which is capped at 1 GB
    /// (#1559). A bring-your-own store reads <c>pg_settings</c>. Null when that fails, and the caller skips the pass.
    /// </summary>
    internal static async Task<double?> ResolveRawChunkIntervalBudgetBytesAsync(
        NpgsqlDataSource postgres, DarlingConfig config, CancellationToken cancellationToken)
    {
        if (config.Postgres.Managed)
        {
            var hostFacts = DarlingStoreHostProfile.GatherHostFacts();
            return RawChunkIntervalPlanner.ManagedBudgetBytes(DarlingManagedPostgres.QuantizeRam(hostFacts.Memory.TotalBytes));
        }

        await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RetentionPurge, cancellationToken);
        await using var command = new NpgsqlCommand(
            "SELECT pg_size_bytes(current_setting('shared_buffers')), pg_size_bytes(current_setting('effective_cache_size'))",
            connection)
        { CommandTimeout = 30 };
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (await reader.ReadAsync(cancellationToken))
        {
            return RawChunkIntervalPlanner.BringYourOwnBudgetBytes(reader.GetInt64(0), reader.GetInt64(1));
        }

        return null;
    }

    /// <summary>
    /// The <c>purge_now</c> command handler: starts <see cref="RunPurgeNowBackgroundAsync"/> in the daily purge's slot
    /// (<see cref="TryStartPurgeNow"/>) and answers at once with <c>started</c> or <c>alreadyRunning</c>. Fleet-wide, and takes no
    /// collection gate because a purge writes no collector state and races no delta baseline.
    /// </summary>
    private CommandOutcome StartPurgeNow(DarlingConfig config, int? customRetentionDays, CancellationToken stoppingToken)
    {
        return TryStartPurgeNow(
            token => RunPurgeNowBackgroundAsync(_postgres!, _timescaleAvailable, config, customRetentionDays, token),
            customRetentionDays,
            stoppingToken);
    }

    /// <summary>
    /// The work behind <c>purge_now</c> (#4825): the paced <see cref="DarlingRetention.PurgeAsync"/>, then the #4427 raw-table step.
    /// <paramref name="customRetentionDays"/> purges every collector to that horizon (PurgeAsync clamps a sub-1-day one at its
    /// destructive sink), else <see cref="StoreConfigProvider.ResolveFleetRetentionDays"/> applies.
    /// <paramref name="writeRawRunRecord"/> is a test seam.
    /// </summary>
    internal async Task RunPurgeNowBackgroundAsync(
        NpgsqlDataSource postgres, bool timescaleAvailable, DarlingConfig config, int? customRetentionDays,
        CancellationToken stoppingToken, Func<string, long, string, CancellationToken, Task>? writeRawRunRecord = null)
    {
        /* Reference read of the live overrides, matching the daily purge caller (never held under a lock —
           the reload swaps the whole list atomically). */
        var overrides = _scheduleOverrides;
        Func<string, int> resolver = customRetentionDays is int days
            ? _ => days
            : name => StoreConfigProvider.ResolveFleetRetentionDays(name, overrides);
        var runLabel = DarlingRetention.BuildManualPurgeLabel(customRetentionDays);
        var startedUtc = DateTime.UtcNow;

        try
        {
            /* #4825: paced, like the daily sweep. This used to run inline on the command loop, unpaced (#4823's
               note), because a paced purge would have held pause, resume and test_connect for as long as the pacing
               takes. It runs off the command loop now, in the daily purge's slot, so it can pace its WAL and delay
               nothing. */
            var summary = await DarlingRetention.PurgeAsync(
                postgres, timescaleAvailable, _logger, stoppingToken, resolver,
                config.PlanContentRetentionDays,
                paceWal: true,
                runLabel: runLabel,
                collectionPressure: _collectionPressure,
                livenessAdopt: _livenessAdopt,
                sightings: _runner?.QueryTagSightings);

            _logger.LogInformation(
                "{Label} purged {Tables} table(s), {Rows} row(s)/chunk(s)",
                runLabel, summary.TablesPurged, summary.TotalPurged);

            /* #5592: a manual pass the wall budget stopped leaves the same rows behind a scheduled one would. */
            await NoteManualPurgeEndedAsync(summary, startedUtc, DateTime.UtcNow);

            /* #4427: the sweep above (DarlingRetention.PurgeAsync) no longer drops the three raw tables on a
               TimescaleDB store — they left its drop path entirely. purge_now must not go silent about them:
               run the SAME gated trigger the daily fleet-loop tick uses (TriggerRawPurgeCoreAsync), on a pooled
               connection, then read back what each relation's pass just decided (or held at). Plain-PostgreSQL
               mode has no gate and no rollups — the sweep's DELETE fallback already purged raw there, so no raw
               record is written rather than reporting on a trigger that never runs off Timescale.

               The whole raw step is wrapped: if opening rawConnection or the trigger itself throws, the sweep
               record above already ran and must not be discarded — the raw record carries a single gate_error line
               rather than the whole purge failing over a step that is, from the caller's side, purely additional
               reporting. A shutdown OperationCanceledException still propagates; that is the service stopping, not
               a raw-step failure to report around. */
            if (!timescaleAvailable)
            {
                return;
            }

            var rawTimer = Stopwatch.StartNew();
            List<RawPurgeNowEntry> rawTables;
            try
            {
                await using var rawConnection = await postgres.OpenConnectionAsync(StoreSessionNames.PurgeNow, stoppingToken);

                /* #4427 H1: read the clock BEFORE the trigger runs, on the SAME connection the trigger and the
                   report both use. RecordRawLastPurgeOutcomeAsync never throws (TimescaleSupport, logs at
                   Debug on a write failure) — if THIS pass's write fails, ReadRawLastPurgeStateAsync falls
                   back to whatever the PREVIOUS pass recorded, and without this stamp the report would claim
                   that stale record as this run's decision. Comparing against a time taken right here, rather
                   than DateTime.UtcNow, keeps the comparison honest under clock skew between the app host and
                   the database server. */
                DateTime passStartUtc;
                await using (var nowCommand = new NpgsqlCommand("SELECT now()", rawConnection) { CommandTimeout = 30 })
                {
                    passStartUtc = (DateTime)(await nowCommand.ExecuteScalarAsync(stoppingToken))!;
                }

                await TriggerRawPurgeCoreAsync(rawConnection, _logger, stoppingToken);
                rawTables = await BuildRawTablePurgeNowReportAsync(rawConnection, customRetentionDays, passStartUtc, _logger, stoppingToken);
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "purge_now's raw-table reporting step failed; the sweep above still ran and is recorded");
                rawTables = new List<RawPurgeNowEntry>
                {
                    new("(all three raw tables)", "gate_error", $"Could not report on the gated raw purge this pass: {ex.Message}"),
                };
            }

            foreach (var entry in rawTables)
            {
                _logger.LogInformation(
                    "{Label} raw table {Relation}: {Outcome} - {Note}",
                    runLabel, entry.Relation, entry.Outcome, entry.Note);
            }

            var (rawStatus, rawMessage) = BuildRawPurgeNowRunRecord(runLabel, rawTables);
            var writeRecord = writeRawRunRecord
                ?? ((status, durationMs, message, token) =>
                    DarlingObservability.LogRetentionRunAsync(postgres, status, 0, durationMs, message, _logger, token));
            await writeRecord(rawStatus, rawTimer.ElapsedMilliseconds, rawMessage, stoppingToken);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            /* The service is stopping. RunTrackedAsync swallows this as the normal shutdown drain, and the command
               row already said "purge started", so without this line a purge cut short would leave no trace. It may
               have written its totals record already (a stop during the raw step), or neither record. The next daily
               purge uses the configured horizons, not this run's custom one, and purges whatever this one left. */
            _logger.LogWarning(
                "{Label} was cut short because the service is stopping; its run record may be missing or incomplete. "
                + "The next daily purge uses the configured retention horizons",
                runLabel);
            throw;
        }
    }

    /// <summary>
    /// #4427: <c>purge_now</c>'s raw-table report: per <see cref="TimescaleSupport.RawRelations"/> entry, the outcome the trigger
    /// pass recorded. A record missing, unreadable or with <c>At</c> earlier than <paramref name="passStartUtc"/> is <c>gate_unknown</c>.
    /// <paramref name="passStartUtc"/> is read on <paramref name="connection"/> BEFORE the trigger ran, because a failed outcome
    /// write never throws and would hand back the previous pass's record. If <paramref name="customRetentionDays"/> differs from
    /// <see cref="TimescaleSupport.RawRetentionSpan"/>, each note says the gate decides when raw purges.
    /// </summary>
    internal static async Task<List<RawPurgeNowEntry>> BuildRawTablePurgeNowReportAsync(
        NpgsqlConnection connection, int? customRetentionDays, DateTime passStartUtc, ILogger? logger, CancellationToken cancellationToken)
    {
        var gatedHorizonDays = (int)TimescaleSupport.RawRetentionSpan.TotalDays;
        var customDiffersFromGatedHorizon = customRetentionDays is int days && days != gatedHorizonDays;
        var customBelowGatedHorizon = customRetentionDays is int belowDays && TimeSpan.FromDays(belowDays) < TimescaleSupport.RawRetentionSpan;
        var reports = new List<RawPurgeNowEntry>(TimescaleSupport.RawRelations.Count);

        foreach (var relation in TimescaleSupport.RawRelations)
        {
            var (state, record) = await TimescaleSupport.ReadRawLastPurgeStateAsync(connection, relation, logger, cancellationToken);

            string outcome;
            string note;
            if (record is not null && record.At < passStartUtc)
            {
                /* #4427 H1: a record exists, but it predates this pass's own start — it is the PREVIOUS pass's
                   outcome, not this one's. Report honestly rather than pass it off as "ran this pass". */
                outcome = "gate_unknown";
                note = "No outcome was recorded for this pass; the last recorded outcome is from an earlier pass and is not reported here.";
            }
            else
            {
                outcome = record?.Outcome ?? "gate_unknown";
                note = DescribeRawPurgeNowOutcome(outcome, state);
            }

            if (customDiffersFromGatedHorizon)
            {
                note += customBelowGatedHorizon
                    ? $" Raw tables are purged only at the gated horizon ({gatedHorizonDays} days) and only when the gate passes; the custom retention was not applied to them."
                    : $" Raw tables are purged only at the gated horizon ({gatedHorizonDays} days) and only when the gate passes; the longer custom retention does not apply to them.";
            }

            reports.Add(new RawPurgeNowEntry(relation, outcome, note));
        }

        return reports;
    }

    /// <summary>
    /// Plain-language text for one <see cref="BuildRawTablePurgeNowReportAsync"/> entry's <c>outcome</c>, the vocabulary
    /// <see cref="TriggerRawPurgeCoreAsync"/> records. <paramref name="readState"/> tells "never written" from "could not be read"
    /// when <paramref name="outcome"/> is <c>gate_unknown</c>.
    /// </summary>
    internal static string DescribeRawPurgeNowOutcome(string outcome, TimescaleSupport.RawLastPurgeReadState readState) => outcome switch
    {
        "ran" => "The gated purge ran this pass.",
        "not_covered" => "Held: the rollup does not yet cover the oldest rows.",
        "hole" => "Held: a hole was found inside the range the gate would have dropped.",
        "epoch_stale" => "Held: no materialization repair has finished under the current start yet.",
        "gate_error" => "Held: the gate's own check failed partway through.",
        "no_chunks" => "Nothing to purge: no chunks exist yet.",
        "run_failed" => "Held: the gate passed, but the purge run itself failed.",
        _ => readState == TimescaleSupport.RawLastPurgeReadState.NeverWritten
            ? "Held: a successor's materialization could not be resolved, or no purge pass has recorded an outcome for it yet."
            : "Held: a successor's materialization could not be resolved, or the last outcome could not be read.",
    };

    /// <summary>
    /// The worker's <see cref="IDarlingCommandHost"/> adapter: lets the command executor reach snapshot_now and analyze_now, which need
    /// the LIVE loop, without holding the worker's mutable loop state. The worker methods it calls take <see cref="_serversLock"/>.
    /// </summary>
    private sealed class WorkerCommandHost : IDarlingCommandHost
    {
        private readonly DarlingWorker _worker;
        private readonly List<ServerLoopState> _servers;
        private readonly DarlingCollectorRunner _runner;
        private readonly PgPlanFetcher _planFetcher;
        private readonly AnalysisNotificationService _notificationService;
        private readonly DarlingConfig _config;
        private readonly CancellationToken _stoppingToken;

        public WorkerCommandHost(
            DarlingWorker worker, List<ServerLoopState> servers, DarlingCollectorRunner runner,
            PgPlanFetcher planFetcher, AnalysisNotificationService notificationService, DarlingConfig config,
            CancellationToken stoppingToken)
        {
            _worker = worker;
            _servers = servers;
            _runner = runner;
            _planFetcher = planFetcher;
            _notificationService = notificationService;
            _config = config;
            _stoppingToken = stoppingToken;
        }

        public Task<CommandOutcome> SnapshotNowAsync(int serverId, IReadOnlyList<string>? collectors, CancellationToken cancellationToken)
            => _worker.RunSnapshotAsync(_servers, _runner, serverId, cancellationToken, collectors);

        public Task<CommandOutcome> AnalyzeNowAsync(int serverId, CancellationToken cancellationToken)
            => _worker.RunAnalyzeNowAsync(_servers, _planFetcher, _notificationService, _config, serverId, cancellationToken);

        public Task<CommandOutcome> PurgeNowAsync(int? customRetentionDays, CancellationToken cancellationToken)
        {
            /* #4825: starts the purge in the background and answers at once. The purge outlives this command,
               so it gets the service's own stopping token — the command's token ends with the command. */
            return Task.FromResult(_worker.StartPurgeNow(_config, customRetentionDays, _stoppingToken));
        }

        public Task<CommandOutcome> FetchPlanAsync(int serverId, PlanFetchRequest request, CancellationToken cancellationToken)
            => _worker.RunFetchPlanAsync(_servers, _planFetcher, serverId, request, cancellationToken);

        public Task<CommandOutcome> ExecuteActualPlanAsync(int serverId, ActualPlanRequest request, CancellationToken cancellationToken)
            => _worker.RunExecuteActualPlanAsync(_servers, serverId, request, cancellationToken);

        public Task<CommandOutcome> FetchActiveQueriesLiveAsync(int serverId, CancellationToken cancellationToken)
            => _worker.RunFetchActiveQueriesLiveAsync(_servers, _runner, serverId, cancellationToken);

        public Task<CommandOutcome> TestHypotheticalIndexAsync(int serverId, HypotheticalIndexRequest request, CancellationToken cancellationToken)
            => _worker.RunTestHypotheticalIndexAsync(_servers, serverId, request, cancellationToken);

        public Task<CommandOutcome> TestHypotheticalIndexesAsync(int serverId, HypotheticalIndexBatchRequest request, CancellationToken cancellationToken)
            => _worker.RunTestHypotheticalIndexesAsync(_servers, serverId, request, cancellationToken);
    }
}
