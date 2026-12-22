/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
/* The whole per-check loop (CPU → blocking → deadlocks → poison waits → long-running queries →
   tempdb → volume free space → anomalous jobs → failed jobs) lives in the shared
   PerformanceMonitor.Alerting.AlertEngine (Phase-5); this file only builds the snapshot, forwards,
   and applies the sweep's badge outcomes. The app's own CpuAlertMode enum is never referenced
   here, so the namespace import cannot collide. */
using PerformanceMonitor.Alerting;

namespace PerformanceMonitorLite;

public partial class MainWindow : Window
{
    /// <summary>
    /// The engine editions that the Azure master scope is judged by, for the alert sweep below and the analysis
    /// provider alike (<see cref="KnownEngineEditions"/>).
    /// </summary>
    private readonly KnownEngineEditions _engineEditions = new();

    /// <summary>
    /// Per-server failure streaks of the engine sweep's and the Availability Group evaluation's catch-alls, so a fault
    /// that persists writes its stack once per streak rather than for every server on every tick
    /// (<see cref="FailureStreakLog{TKey}"/>). One each, because a sweep that completes says nothing about the other.
    /// </summary>
    private readonly FailureStreakLog<int> _sweepFailures = new();
    private readonly FailureStreakLog<int> _agSweepFailures = new();

    /// <summary>
    /// Seeds <see cref="_engineEditions"/> with every server's stored edition in one read. MainWindow_Loaded awaits it
    /// right after the database is initialized and before it starts anything that reads the scope: the background
    /// service (its scheduled analysis), the alert engine (a sweep returns early while it is null), the MCP server,
    /// the server list and the overview timer. So no sweep can run before a seed that is read within the limit.
    ///
    /// <para>Because all of that waits for it, it waits at most <see cref="KnownEngineEditions.StartupSeedLimit"/> for
    /// the read, and it never throws. A read that fails or runs past the limit is logged, and until a late result
    /// lands, each server has only its live edition, as before (<see cref="KnownEngineEditions.SeedFromStoreAsync"/>).</para>
    /// </summary>
    private async Task SeedKnownEngineEditionsAsync()
    {
        /* #5703: the Job History tab's Server drop-down offers exactly the servers the job history collector runs on (not a disabled
           server or an Azure SQL Database), with the edition resolved here the way the alert sweep's is. The tab reads it on each
           load, so wiring it before the seed lands is safe: an unseeded server has only its live edition, as everywhere else. */
        JobHistoryContent.OfferedServers = () => LocalDataService.BuildJobHistoryChoiceMap(
            _serverManager.GetAllServers(),
            s => _engineEditions.Resolve(KnownEngineEditions.StorageId(s), _serverManager.GetConnectionStatus(s.Id).SqlEngineEdition));

        /* Off the dispatcher, because DuckDB.NET is synchronous. It has its own LocalDataService over the initialized
           store, because _dataService is built further down MainWindow_Loaded. */
        await _engineEditions.SeedFromStoreAsync(
            () => Task.Run(() => new LocalDataService(_databaseInitializer).GetStoredEngineEditionsAsync()),
            KnownEngineEditions.StartupSeedLimit);
    }

    /// <summary>
    /// Phase-5 forwarding: one alert sweep for one overview summary. The evaluation —
    /// thresholds, edge triggers, cooldowns, mutes, watermark persistence, resolution
    /// transitions — runs in the shared <see cref="AlertEngine"/> (the same code the headless
    /// Darling service runs); Lite-specific delivery (tray toasts, the #1141/#1236 per-event
    /// split, the one-combined-history-row send) lives behind <see cref="LiteAlertDeliverer"/>,
    /// and this method keeps only what never left the app: the suppression input
    /// (<see cref="AlertStateService.IsDeliverySilenced"/>) and the #754/#749 server-tab badge
    /// writes fed by the engine's sweep result.
    /// </summary>
    private async Task CheckPerformanceAlerts(ServerSummaryItem summary)
    {
        /* Alerts off or the engine not wired yet — leave badge state untouched. The tray is not part of the test: a headless
           start, and a start whose tray icon could not be created, have none, and the engine's other channels still deliver
           (#9142). */
        if (!App.AlertsEnabled || _alertEngine == null) return;

        var key = summary.ServerId.ToString();

        /* Resolve the ServerConnection (the GUID identity used by the tabs/badges) for this summary,
           which carries the int DuckDB server_id. Drives the server tab badge for the low-disk /
           failed-job conditions (#754/#749); null when the server isn't in the list. */
        var badgeServer = _serverManager.GetAllServers().FirstOrDefault(s =>
            RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(s)).ToString() == key);

        /* #1128 review fix: snapshot the prior badge flags, take this sweep's values from the
           engine's result, and write them ONCE at the end — so a disabled feature / offline server
           clears a stale badge (not just the active branch), and a false->true transition clears
           the ack. */
        bool prevBadgeLowDisk = badgeServer != null && _badgeLowDisk.TryGetValue(badgeServer.Id, out var _pBadgeLd) && _pBadgeLd;
        bool prevBadgeFailedJob = badgeServer != null && _badgeFailedJob.TryGetValue(badgeServer.Id, out var _pBadgeFj) && _pBadgeFj;

        /* A silenced server is evaluated and nothing is delivered — suppression is an INPUT to the shared engine
           (evaluate-but-don't-deliver, gates don't advance). */
        bool suppressPopups = _alertStateService.IsDeliverySilenced(badgeServer);

        /* #1696 Availability Group health, evaluated alongside the engine sweep rather than inside it: AG
           conditions are judged off the COLLECTED ag_* snapshots, not the engine's live per-server snapshot
           (the same reason Darling keeps them in its self-alert evaluator). Fire-and-forget so a DuckDB read
           can never stall the UI-timer sweep, and gated on the master AG switch so a fleet with no AGs pays
           only a dictionary lookup.

           #4795: and on the live registry lookup above. A summary can outlive its server: the timer copies the
           registry, awaits, then calls this for each copy, and a server removed during those awaits has no entry
           now. The sweep reads its generation on its first line, after the removal's Forget, so it would count as
           current and write AG state and retries for a server that is gone, for a later add of the same server to
           inherit (Lite forgets on removal only). Nothing is awaited between the lookup and this launch, so a server
           found above is still registered when the sweep reads its generation. */
        if (App.NotifyAgHealth && badgeServer != null)
        {
            _ = EvaluateAvailabilityGroupAlertsAsync(summary.ServerId, summary.DisplayName, suppressPopups);
        }

        /* The failed-jobs check needs the live connection status (online + engine edition); the
           fetcher re-checks it fresh at fetch time, exactly where the old loop's gate sat. */
        var connStatus = badgeServer != null ? _serverManager.GetConnectionStatus(badgeServer.Id) : null;

        /* The Azure SQL Database edition comes from _engineEditions, the same as the analysis provider's: the live
           status when it has read one, else the edition seeded from the store before this first sweep could run.
           On the live edition alone, the first sweep after a start had none yet, so a master target was unscoped
           and counted its sibling databases' blocking and deadlocks. */
        var liveEdition = connStatus?.SqlEngineEdition ?? PerformanceMonitor.Collectors.CollectorEngineCapability.UnknownEngineEdition;

        /* #5642: when this app's connection to the server began collecting, and the recent CPU samples the shared
           gate judges one by one. The sweep observes the reading too, so a sweep that runs before the connection
           tick's first pass still stamps a value (an online server already stamped keeps its value). A server whose
           status is unknown (or offline) falls back to the app's start, never to null: the engine reads a null as
           "unknown" and collapses to the single newest sample, and nothing before the app started was watched
           anyway. */
        DateTime watchingSinceUtc;
        if (badgeServer != null && connStatus?.IsOnline != null)
        {
            _watchingSince.Observe(badgeServer.Id, connStatus.IsOnline == true, DateTime.UtcNow);
            watchingSinceUtc = _watchingSince.GetOrAppStart(badgeServer.Id);
        }
        else
        {
            watchingSinceUtc = badgeServer != null ? _watchingSince.GetOrAppStart(badgeServer.Id) : _watchingSince.AppStartUtc;
        }

        var recentCpuSamples = await ReadRecentCpuSamplesAsync(summary.ServerId);

        var snapshot = new AlertServerSnapshot(
            key,
            summary.DisplayName,
            IsOnline: connStatus?.IsOnline == true,
            SqlCpuPercent: summary.CpuPercent,
            TotalCpuPercent: summary.TotalCpuPercent,
            IsAzureSqlDb: badgeServer != null && _engineEditions.IsAzureSqlDatabase(badgeServer, liveEdition),
            Suppressed: suppressPopups,
            /* #3282: the gate counts breaching CPU SAMPLES rather than sweeps. Lite's sweep is the
               30-second overview timer and the ring-buffer sample behind CpuPercent advances about once a
               minute, so without the instant one sample would fill the streak on its own.
               #3744: the row's UTC twin where the store has one (every row since v63), the local stamp on a
               pre-rung row — the same `??` Darling's ReadLatestCpuAsync applies, so the shared gate gets one
               identity per row on both SKUs. The gate compares it for equality, so the one-time local→UTC
               switch at the upgrade reads as a single new sample rather than a freeze. */
            CpuSampleTimeUtc: summary.CpuSampleTimeUtc ?? summary.CpuSampleTime,
            SeparatelyMonitoredDatabases: badgeServer is null
                ? null
                : _engineEditions.SeparatelyMonitoredDatabases(badgeServer, liveEdition, _serverManager.GetAllServers()))
        {
            /* #5642: the TRUE UTC instant of the newest CPU sample (null on a pre-v63 row, which has only the local
               stamp), the recent samples oldest first, and when the connection began collecting. */
            CpuSampleUtcOnly = summary.CpuSampleTimeUtc,
            RecentCpuSamples = recentCpuSamples,
            WatchingSinceUtc = watchingSinceUtc
        };

        /* #4752: the app-lifetime token (_backgroundCts, cancelled once in MainWindow_Closing), so closing the app
           ends an alert post still in flight instead of leaving it to run out its timeout against an endpoint that
           never answers. Read into a local so the catch below judges the same token the engine was given. */
        var stopping = _backgroundCts?.Token ?? CancellationToken.None;

        AlertSweepResult sweep;
        try
        {
            sweep = await _alertEngine.EvaluateServerAsync(snapshot, stopping);
            _sweepFailures.Succeeded(summary.ServerId);
        }
        catch (OperationCanceledException) when (stopping.IsCancellationRequested)
        {
            /* The app is closing and the engine stopped because it was asked to: that is not a failed sweep.
               Nothing is logged as an error and the badges stay as they were, the same as the early return for a
               sweep the master switch skipped. The sweep runner (#11847) awaits this check, so the cancel must not leave it. */
            return;
        }
        catch (Exception ex)
        {
            /* The engine absorbs per-check failures itself; this catches the truly unexpected so
               a sweep can never take down the dispatcher or stop the servers after this one. Badges stay untouched. The exception
               is written on the first failure of a streak only: a fault that persists lands here for every
               server on every sweep. */
            _sweepFailures.Failed("Alerts", summary.ServerId, $"Alert sweep failed for {summary.DisplayName}: {ex.Message}", ex);
            return;
        }

        /* Master switch flipped off between our gate and the engine's — no sweep ran, so leave
           badge state untouched (the old loop's early return). */
        if (!sweep.Evaluated) return;

        /* #1128 review fix: write the badge's low-disk / failed-job flags ONCE per sweep from the
           standing conditions the engine observed. Doing it here (not only inside the
           feature-enabled / online / msdb branches) means a disabled feature or an offline server
           clears a previously-lit badge instead of leaving it stale. A false->true transition is a
           genuinely new condition, so it clears any acknowledgement — matching the Dashboard, whose
           IsWorseThanBaseline re-shows on a new disk/job condition. RefreshServerBadgeExtras
           re-renders once (no-op without a tab). */
        bool curBadgeLowDisk = sweep.LowDiskConditionPresent;
        bool curBadgeFailedJob = sweep.FailedJobConditionPresent;
        if (badgeServer != null)
        {
            _badgeLowDisk[badgeServer.Id] = curBadgeLowDisk;
            _badgeFailedJob[badgeServer.Id] = curBadgeFailedJob;
            if ((curBadgeLowDisk && !prevBadgeLowDisk) || (curBadgeFailedJob && !prevBadgeFailedJob))
                _alertStateService.ClearAcknowledgementForNewCondition(badgeServer.Id);
            RefreshServerBadgeExtras(badgeServer.Id);
        }
    }

    /// <summary>
    /// The server's recent CPU samples for the shared gate (#5642), oldest first, off the dispatcher (DuckDB.NET is
    /// synchronous). A failed read returns null, which the engine reads as "no list": it judges the single latest
    /// sample as it did before, so a read failure can only make the alert fire later, never stop the sweep.
    /// </summary>
    private async Task<IReadOnlyList<AlertCpuSample>?> ReadRecentCpuSamplesAsync(int serverId)
    {
        var dataService = _dataService;
        if (dataService == null) return null;

        try
        {
            var now = DateTime.UtcNow;
            return await Task.Run(() => dataService.GetRecentCpuSamplesAsync(serverId, now));
        }
        catch (Exception ex)
        {
            AppLogger.Warn("Alerts", $"Recent CPU samples read failed for server {serverId}: {ex.Message}");
            return null;
        }
    }

    /// <summary>
    /// Delivers a connection-edge alert — email + webhook + the <c>config_alert_log</c> row — for one server
    /// (#1506). Called from <see cref="CheckConnectionsAndNotify"/>'s existing edge-triggered transitions,
    /// which keep showing their tray balloon; this is purely ADDITIVE, and closes the gap where Lite was the
    /// only app of the three that could not tell you your server had gone down unless you were watching the
    /// tray (the Dashboard emails on the same edge, and Darling's <c>DarlingSelfAlertEvaluator</c> emails and
    /// webhooks it).
    ///
    /// <para>The metric names — "Server Unreachable" / "Server Restored" — are the ones the shared severity
    /// map and <see cref="PerformanceMonitor.Common.AlertMetricClassifier"/> already understand, so the alert
    /// renders CRITICAL-red / RESOLVED-green and the history grid classifies the restore as a resolution
    /// without any new naming.</para>
    ///
    /// <para><b>Fires once per edge.</b> The caller's <c>_previousConnectionStates</c> dictionary is the edge
    /// trigger: a server that stays offline is offline→offline and does not re-enter this method, so an
    /// 8-hour outage produces ONE "Server Unreachable", not one per poll. There is deliberately no cooldown
    /// re-fire here — an edge is a single event. The only ways back in for a standing outage are the opt-in
    /// re-fire (#1659) and, since #4795, the retry of a "Server Unreachable" that no channel delivered. The method
    /// returns the send's task so the caller can record what the channels did without waiting on them.</para>
    ///
    /// <para>Suppression matches Lite's other alerts: a mute rule flags the row muted and skips the channels
    /// (<see cref="EmailAlertService.TrySendAlertEmailAsync"/>'s own contract — the history row is still
    /// written), and a silenced server sends no email or webhook. Never throws: the send is fire-and-forget (SMTP/HTTP
    /// off a UI-timer tick) and <c>TrySendAlertEmailAsync</c> absorbs its own failures.</para>
    /// </summary>
    private Task<PerformanceMonitor.Notifications.AlertDelivery?> SendConnectionAlert(
        ServerConnection server, string metricName, string currentValue, string detailText)
    {
        try
        {
            /* The name every other Lite alert keys on: the sweep's serverName is summary.DisplayName, which
               MainWindow builds from DisplayNameWithIntent — so mute rules and history rows written here
               match the ones the engine writes for the same server. */
            var serverName = server.DisplayNameWithIntent;
            var serverId = RemoteCollectorService.GetDeterministicHashCode(
                RemoteCollectorService.GetServerNameForStorage(server));

            /* A silenced server suppresses the channels, as it suppresses the sweep's. The tray balloon in the caller is
               left alone: it never consults the silence. */
            if (_alertStateService.IsDeliverySilenced(server))
            {
                return Task.FromResult<PerformanceMonitor.Notifications.AlertDelivery?>(null);
            }

            bool isMuted = _muteRuleService.IsAlertMuted(new AlertMuteContext
            {
                ServerName = serverName,
                MetricName = metricName
            });

            /* #1681: log the FIRING. Connection alerts bypass both the shared engine and its logging funnel
               (they fire from the connect edge, not the sweep), so without this they were invisible in the
               log while their resolution toast was not. */
            /* #10047: "Server Restored" is a recovery, so it is logged at Information as RESOLVED, with the
               detail text ("Connection restored") as its message. "Server Unreachable" stays a Warning. */
            var firing = PerformanceMonitor.Alerting.AlertFiringLine.For(
                serverName, metricName, "Critical", currentValue, isMuted, recoveryMessage: detailText);
            if (firing.IsRecovery)
            {
                AppLogger.Info("Alerts", firing.Line);
            }
            else
            {
                AppLogger.Warn("Alerts", firing.Line);
            }

            /* #3430: the effective delivery mode, so this alert obeys the same per-metric repeat ceiling
               every alert the deliverer carries obeys. A network blip that drops several monitored servers
               at once is exactly the fan-out that bound exists for — without this the connection edge would
               be the one family on this store still costing one post per affected server. Read straight off
               the ServerConnection in hand rather than through ServerManager's scan, which exists for the
               callers that only have the hashed id. */
            /* #5320 (part of #4348): this send bypasses LiteAlertDeliverer, so it runs the statement filter itself.
               The mute check above matched the raw text; only what leaves the process is filtered. */
            var filtered = AlertStatementFilter.Apply(new AlertOutcome(
                serverId.ToString(CultureInfo.InvariantCulture), serverName, metricName, currentValue, "Online",
                Context: null, DetailText: detailText, NumericCurrentValue: null, NumericThresholdValue: null,
                Muted: isMuted, Severity: null, ShortMessage: currentValue));

            return _emailAlertService.TrySendAlertEmailAsync(
                metricName,
                serverName,
                filtered.ShortMessage ?? currentValue,
                "Online",
                serverId,
                context: null,
                muted: isMuted,
                detailText: filtered.DetailText ?? detailText,
                deliveryMode: AlertDeliveryModeResolver.Resolve(
                    server.AlertDeliveryModeOverride, App.AlertDeliveryMode));
        }
        catch (Exception ex)
        {
            AppLogger.Error("ConnectionAlerts", $"Connection alert delivery failed for {metricName}: {ex.Message}", ex);
            return Task.FromResult<PerformanceMonitor.Notifications.AlertDelivery?>(null);
        }
    }

    /// <summary>
    /// Records what a "Server Unreachable" send reported (#4795), off the connection loop: the loop never waits on
    /// SMTP or a webhook. When every channel failed the alert is due again after the failed-send delay (a minute,
    /// doubling, never more than the alert cooldown) while the server stays down, with re-fire off or on; any other
    /// answer clears it. The step runs on the UI thread, after the loop has stored this poll's state, and does
    /// nothing if the server came back while the send was in flight: the outage it would retry is over.
    /// The loop marked the server in <c>_connectionAlertSends</c> before it handed the send over, so no tick offers
    /// the retry while the send runs; this step lifts the mark once the answer is recorded (or the step gave up),
    /// in a <c>finally</c>, so no exit leaves the server held back.
    /// </summary>
    private async Task NoteConnectionAlertSentAsync(string serverId, Task<PerformanceMonitor.Notifications.AlertDelivery?> send)
    {
        try
        {
            await Task.Yield();
            var delivery = await send;
            if (!_previousConnectionStates.TryGetValue(serverId, out var onlineNow) || onlineNow)
            {
                return;
            }

            if (_connectionAlertRetries.Record(
                    serverId, delivery, DateTime.UtcNow, TimeSpan.FromMinutes(App.AlertCooldownMinutes),
                    out var delay, out var failures))
            {
                AppLogger.Info("ConnectionAlerts",
                    $"Every channel failed for the Server Unreachable alert (failure {failures}); trying again in {delay}");
            }
        }
        catch (Exception ex)
        {
            AppLogger.Error("ConnectionAlerts", $"Recording the Server Unreachable delivery failed: {ex.Message}", ex);
        }
        finally
        {
            _connectionAlertSends.End(serverId);
        }
    }

    /// <summary>
    /// Resolves a server's EFFECTIVE cadence (minutes) for one collector, feeding the read adapter's
    /// snapshot-freshness bounds (#1812 running_jobs, #1839 dmv_blocking_snapshot). The adapter keys
    /// servers by the deterministic int hash while ScheduleManager keys by the connection GUID, so this
    /// resolves through <see cref="ScheduleManager.GetFrequencyForStorageServer"/> — the hash-match
    /// <see cref="FetchFailedJobsForAlertAsync"/> also does, and the one #3896's analysis lookback shares.
    /// Returns 0 — "no answer, use the shipped default" — for an unknown server or an unscheduled collector.
    /// </summary>
    private int ResolveCollectorCadenceForAlerts(int serverId, string collectorName) =>
        _scheduleManager.GetFrequencyForStorageServer(_serverManager, serverId, collectorName) ?? 0;

    /// <summary>
    /// The engine's live-msdb failed-jobs fetcher. Failure outcomes aren't part of the collected
    /// running_jobs snapshot, so this queries the monitored server directly at alert-check time via
    /// the collector's connection path (async SqlClient, already off the UI thread; MFA
    /// serialization / throttle / retry handled inside). The pre-forwarding gate moved here intact:
    /// only online, non-Azure-SQL-DB servers whose login has msdb access are queried — Azure SQL DB
    /// has no SQL Agent; a login without msdb can't read sysjobhistory — every other case degrades
    /// to an empty list (per the engine's fetcher contract), which also keeps the #749 badge dark.
    /// </summary>
    private async Task<List<FailedJobInfo>> FetchFailedJobsForAlertAsync(
        string serverKey, int lookbackMinutes, CancellationToken cancellationToken)
    {
        var server = _serverManager.GetAllServers().FirstOrDefault(s =>
            RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(s)).ToString() == serverKey);
        var connStatus = server != null ? _serverManager.GetConnectionStatus(server.Id) : null;
        var collector = _collectorService;

        /* #9084: a server whose collection is off is never read, whatever its last connection check said. The gate
           (DisabledServerGate) is the one place the whole rule lives, so a test drives it with a spy for the read.
           GetRecentlyFailedJobsAsync degrades every read failure (permissions, transient) to an
           empty list itself, so a broken msdb read can't fail the sweep. */
        return await DisabledServerGate.FetchFailedJobsAsync(
            server,
            connStatus,
            collector == null ? null : target => collector.GetRecentlyFailedJobsAsync(target, lookbackMinutes, cancellationToken));
    }

    /// <summary>
    /// The engine's #3497 Agent-job name resolver for the Long-Running Query card — the live-msdb seam
    /// beside <see cref="FetchFailedJobsForAlertAsync"/>, with its exact gate: only online,
    /// non-Azure-SQL-DB servers whose login has msdb access are queried (Azure SQL DB has no SQL Agent;
    /// a login without msdb can't read sysjobs), and every other case answers an EMPTY map, which the
    /// card renders as the unresolved form — annotation, never suppression: the card already fired, and
    /// this read can only ever add the job's name to it.
    /// </summary>
    private async Task<IReadOnlyDictionary<AgentJobStepKey, AgentJobStepNames>> FetchAgentJobStepNamesForAlertAsync(
        string serverKey, IReadOnlyList<AgentJobStepKey> keys, CancellationToken cancellationToken)
    {
        var server = _serverManager.GetAllServers().FirstOrDefault(s =>
            RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(s)).ToString() == serverKey);
        var connStatus = server != null ? _serverManager.GetConnectionStatus(server.Id) : null;

        /* #9084: the failed-jobs fetcher's gate, collection-off included. */
        if (server == null
            || _collectorService == null
            || !DisabledServerGate.MayReadLiveMsdb(server, connStatus))
        {
            return new Dictionary<AgentJobStepKey, AgentJobStepNames>();
        }

        /* GetAgentJobStepNamesAsync degrades every read failure (permissions, transient) to an empty
           map itself, so a broken msdb read can't fail the sweep — the failed-jobs fetcher's rule. */
        return await _collectorService.GetAgentJobStepNamesAsync(server, keys, cancellationToken);
    }

    /// <summary>
    /// The tray half of the engine's resolution callback (wired through <see cref="LiteAlertResolutionRecorder.Callback"/>,
    /// which writes the resolution history row first, #6010 part 2). The engine supplies the pre-forwarding loop's exact title/message strings and already applied the
    /// old gates (only on an active→inactive transition, never suppressed/disabled); every
    /// resolution toast was Success severity.
    /// </summary>
    private Task ShowAlertResolutionToastAsync(AlertResolution resolution, CancellationToken cancellationToken)
    {
        /* #1681: Lite logged NEITHER half — the toast is transient and nothing reached the log file, so an
           operator reading logs after the fact saw no alert history at all. Now the engine's funnel logs the
           firing and this logs the clear, in the shared shape, so the pair greps together. */
        AppLogger.Info("Alerts", AlertFiringLog.Resolved(
            resolution.ServerName, resolution.MetricName, resolution.Message));

        var tray = _trayService;
        if (tray != null)
        {
            if (Dispatcher.CheckAccess())
            {
                tray.ShowStyledNotification(resolution.Title, resolution.Message, ToastSeverity.Success);
            }
            else
            {
                Dispatcher.Invoke(() => tray.ShowStyledNotification(resolution.Title, resolution.Message, ToastSeverity.Success));
            }
        }
        return Task.CompletedTask;
    }

    /// <summary>
    /// Evaluates the four Availability Group conditions for one server from its latest collected snapshots
    /// and delivers whatever fired (#1696) — Lite's half of AG alert parity with Darling.
    ///
    /// <para>Each grain is freshness-gated on its OWN snapshot time, because the two AG collectors carry
    /// independent schedule entries: a disabled or failing database-grain collector must not have the replica
    /// grain's healthy timestamp vouch for its stale rows and keep re-firing "AG Sync Fell Behind" off
    /// days-old lag readings. A missing or stale snapshot is NO SIGNAL — neither fire nor clear — which is
    /// also the normal state on a server that simply has no Availability Groups (zero rows collected).</para>
    ///
    /// <para>Never throws: this runs unawaited off a UI-timer tick, so a DuckDB read failure logs and returns
    /// rather than surfacing as an unobserved task exception.</para>
    /// </summary>
    private async Task EvaluateAvailabilityGroupAlertsAsync(int serverId, string serverName, bool suppressed)
    {
        /* Captured once and null-checked, the same shape as the tray capture above. _dataService is
           nullable and unset until the local store opens, and this method runs UNAWAITED off a UI-timer
           tick — so it can land before the service is wired, and an NRE on a fire-and-forget task is an
           unobserved exception nobody ever sees. The symptom would have been AG alerts silently not
           evaluating on some launches with nothing in the log. Capturing also removes the gap a bare
           field check leaves: the field could be reassigned across either await below. */
        var data = _dataService;
        if (data is null)
        {
            return;
        }

        /* #4795: the sweep now waits for each send's answer before it records it, so a second sweep for the same
           server that starts meanwhile would decide the same alert again. One evaluation per server at a time; the
           skipped one is harmless, the AG snapshots only change with the collectors. UI thread only. The server's
           generation is read before the first read is awaited and handed to both evaluations, so a sweep that was
           reading when its server was removed records nothing for it. */
        if (!_agSweepsRunning.Add(serverId))
        {
            return;
        }

        try
        {
            var alerts = new List<AgAlert>();
            var now = DateTime.UtcNow;
            var generation = _agAlertEvaluator.GenerationOf(serverId);

            var (replicaTimeUtc, replicas) = await data.GetLatestAgReplicaStatesAsync(serverId);
            if (IsFresh(replicaTimeUtc))
            {
                /* #12592: a replica that reconnected while Lite was closed is found in the history first. */
                await _agAlertEvaluator.SeedReplicasAsync(serverId, replicas, sweepGeneration: generation);
                alerts.AddRange(_agAlertEvaluator.EvaluateReplicas(
                    serverId,
                    replicas,
                    App.AgDisconnectRefireMinutes > 0
                        ? TimeSpan.FromMinutes(App.AgDisconnectRefireMinutes)
                        : null,
                    sweepGeneration: generation));
            }

            var (databaseTimeUtc, databases) = await data.GetLatestAgDatabaseReplicaStatesAsync(serverId);
            if (IsFresh(databaseTimeUtc))
            {
                /* #7068: a lag that was already announced before this start is seeded from the history first. */
                await _agAlertEvaluator.SeedStandingAsync(
                    serverId, databases, App.AgLagAlertSeconds, App.AgRedoQueueAlertKb, sweepGeneration: generation);
                alerts.AddRange(_agAlertEvaluator.EvaluateDatabases(
                    serverId,
                    databases,
                    App.AgLagAlertSeconds,
                    App.AgRedoQueueAlertKb,
                    /* #5493: a state alert, repeated only per connection_refire_minutes (0 = off), as "Server Unreachable". */
                    TimeSpan.FromMinutes(App.ConnectionRefireMinutes),
                    sweepGeneration: generation));
            }

            /* #12342: the distributed availability group link grains, each gated on its own snapshot time. A server with no
               distributed group has no rows, so these are two empty reads. They share the AG sweep, its notify_ag_health gate and its send. */
            var dagAlerts = new List<AgAlert>();
            var (linkTimeUtc, links) = await data.GetLatestDagLinkStatesAsync(serverId);
            if (IsFresh(linkTimeUtc))
            {
                dagAlerts.AddRange(_dagAlertEvaluator.EvaluateLinks(
                    serverId,
                    links,
                    App.AgDisconnectRefireMinutes > 0 ? TimeSpan.FromMinutes(App.AgDisconnectRefireMinutes) : null,
                    TimeSpan.FromMinutes(App.ConnectionRefireMinutes),
                    linkTimeUtc));
            }

            var (dagDatabaseTimeUtc, dagDatabases) = await data.GetLatestDagDatabaseStatesAsync(serverId);
            if (IsFresh(dagDatabaseTimeUtc))
            {
                dagAlerts.AddRange(_dagAlertEvaluator.EvaluateLag(
                    serverId,
                    dagDatabases,
                    App.AgLagAlertSeconds,
                    TimeSpan.FromMinutes(App.ConnectionRefireMinutes),
                    dagDatabaseTimeUtc));
            }

            if (suppressed)
            {
                /* #12638: nothing is delivered. A failover and a recovery are past events, so they go to history as muted
                   rows. A standing condition is put back and announced when the silence ends. */
                foreach (var alert in alerts)
                {
                    if (alert.IsResolution || alert.MetricName == PerformanceMonitor.Common.AgAlertPolicy.FailoverMetric)
                    {
                        await SendAgAlert(serverId, serverName, alert, silenced: true);
                    }

                    _agAlertEvaluator.NoteSuppressed(alert);
                }

                foreach (var alert in dagAlerts)
                {
                    if (alert.IsResolution)
                    {
                        await SendAgAlert(serverId, serverName, alert, silenced: true);
                    }

                    _dagAlertEvaluator.NoteSuppressed(alert);
                }

                _agSweepFailures.Succeeded(serverId);
                return;
            }

            foreach (var alert in dagAlerts)
            {
                /* #12342: NoteSent opens the re-fire window on delivery, so a link alert the suppressed branch above skipped
                   is decided again once the silence ends. */
                var delivery = await SendAgAlert(serverId, serverName, alert);
                _dagAlertEvaluator.NoteSent(alert, delivery, TimeSpan.FromMinutes(App.AlertCooldownMinutes));
            }

            foreach (var alert in alerts)
            {
                var delivery = await SendAgAlert(serverId, serverName, alert);

                /* #2426: the re-fire window opens on DELIVERY. #4795: an alert whose every channel failed is not a delivery
                   either: NoteSent leaves its window closed, puts its marker back and holds it until the failed-send delay is up. */
                _agAlertEvaluator.NoteSent(alert, delivery, TimeSpan.FromMinutes(App.AlertCooldownMinutes));
            }

            _agSweepFailures.Succeeded(serverId);

            bool IsFresh(DateTime? snapshotUtc) =>
                snapshotUtc.HasValue && now - snapshotUtc.Value < DagAlertEvaluator.SnapshotFreshness;
        }
        catch (Exception ex)
        {
            /* The exception is written on the first failure of a streak only: a store fault that persists lands here
               for every server on every sweep. */
            _agSweepFailures.Failed("AgAlerts", serverId, $"Availability Group alert evaluation failed for {serverName}: {ex.Message}", ex);
        }
        finally
        {
            _agSweepsRunning.Remove(serverId);
        }
    }

    /// <summary>Servers whose Availability Group evaluation is running (#4795), so a slow send cannot overlap the
    /// next sweep's decision for the same server.</summary>
    private readonly HashSet<int> _agSweepsRunning = new();

    /// <summary>
    /// Delivers one AG alert through the SAME path every other Lite alert uses — mute check, then
    /// <see cref="EmailAlertService.TrySendAlertEmailAsync"/>, which writes the one combined
    /// <c>config_alert_log</c> row and fans out to email + webhook. Metric names come from the shared
    /// <see cref="PerformanceMonitor.Common.AgAlertPolicy"/> consts, so a webhook keyed on "AG Failover"
    /// matches whether the alert came from Lite or from Darling.
    /// </summary>
    private Task<PerformanceMonitor.Notifications.AlertDelivery?> SendAgAlert(
        int serverId, string serverName, AgAlert alert, bool silenced = false)
    {
        try
        {
            bool isMuted = silenced || _muteRuleService.IsAlertMuted(new AlertMuteContext
            {
                ServerName = serverName,
                MetricName = alert.MetricName
            });

            /* #1681: AG alerts also bypass the engine funnel, so they log here. A resolution notice logs as
               RESOLVED rather than TRIGGERED, which is what makes the pair readable — an "AG Replica
               Reconnected" with no preceding "AG Replica Disconnected" is the exact half-story this fixes. */
            if (alert.IsResolution)
            {
                AppLogger.Info("Alerts", AlertFiringLog.Resolved(serverName, alert.MetricName, alert.DetailText));
            }
            else
            {
                AppLogger.Warn("Alerts", AlertFiringLog.Fired(
                    serverName, alert.MetricName, "Warning", alert.CurrentValue, isMuted));
            }

            /* #3430: the effective delivery mode, for the reason the connection edge above gives — AG
               replicas on one availability group flap together, so this family fans out across servers the
               same way. Through ServerManager's scan because this path carries the hashed id, not the
               ServerConnection. */
            /* #5320 (part of #4348): this send bypasses LiteAlertDeliverer too, so it runs the statement filter itself. */
            var filtered = AlertStatementFilter.Apply(new AlertOutcome(
                serverId.ToString(CultureInfo.InvariantCulture), serverName, alert.MetricName, alert.CurrentValue,
                alert.ThresholdValue, Context: alert.Context, DetailText: alert.DetailText,
                NumericCurrentValue: null, NumericThresholdValue: null, Muted: isMuted, Severity: null,
                ShortMessage: alert.CurrentValue));

            return _emailAlertService.TrySendAlertEmailAsync(
                alert.MetricName,
                serverName,
                filtered.ShortMessage ?? alert.CurrentValue,
                alert.ThresholdValue,
                serverId,
                context: filtered.Context,
                muted: isMuted,
                detailText: filtered.DetailText ?? alert.DetailText,
                deliveryMode: AlertDeliveryModeResolver.Resolve(
                    _serverManager.ResolveAlertDeliveryModeOverride(serverId), App.AlertDeliveryMode));
        }
        catch (Exception ex)
        {
            AppLogger.Error("AgAlerts", $"AG alert delivery failed for {alert.MetricName}: {ex.Message}", ex);
            return Task.FromResult<PerformanceMonitor.Notifications.AlertDelivery?>(null);
        }
    }

}
