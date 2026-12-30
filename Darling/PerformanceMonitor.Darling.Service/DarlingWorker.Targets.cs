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
    /// Live-msdb failed-jobs feed: runs <see cref="FailedJobsQuery"/> on the target's own connection, never on Azure SQL DB.
    /// No msdb-access probe. A login that cannot read the msdb job tables logs Info, any other failure Warning, and both
    /// return an empty list so the alert cycle never fails.
    /// </summary>
    private async Task<List<FailedJobInfo>> FetchFailedJobsAsync(
        List<ServerLoopState> servers, string serverKey, int lookbackMinutes, CancellationToken cancellationToken)
    {
        /* Lookup only — held briefly under the lock (the command loop reconciles the list concurrently),
           then the connection I/O runs outside it. */
        ServerRuntime? runtime;
        lock (_serversLock)
        {
            runtime = servers
                .Select(s => s.Runtime)
                .FirstOrDefault(r => r is not null
                    && string.Equals(r.ServerId.ToString(CultureInfo.InvariantCulture), serverKey, StringComparison.Ordinal));
        }

        /* Engine first: msdb, SQL Agent and the whole FailedJobsQuery are SQL Server concepts, and this
           opens a SqlConnection below. On a PostgreSQL target it threw "Keyword not supported: 'host'" once
           per alert cycle. The IsAzureSqlDb arm stays for the same reason it always did — Azure SQL DB has
           no msdb either. */
        if (runtime is null
            || runtime.Target.Engine != CollectorTargetEngine.SqlServer
            || runtime.Target.IsAzureSqlDb)
        {
            return new List<FailedJobInfo>();
        }

        try
        {
            using var connection = new SqlConnection(runtime.ConnectionString);
            await connection.OpenAsync(cancellationToken);

            using var command = new SqlCommand(FailedJobsQuery.Sql, connection) { CommandTimeout = 10 };
            command.Parameters.Add(new SqlParameter(FailedJobsQuery.LookbackMinutesParameter, SqlDbType.Int) { Value = lookbackMinutes });
            using var reader = await command.ExecuteReaderAsync(cancellationToken);

            return await FailedJobsQuery.ReadAsync(reader, cancellationToken);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (SqlException ex) when (SqlServerPermissionErrors.IsPermissionDenied(ex.Number))
        {
            /* #2512: routed through the shared set rather than a fourth copy of it — this one had
               916 but neither 262 nor 8189, which is the drift the set exists to end. Widening is safe
               in the only direction that matters here: every number in it means the login cannot read
               what it asked for, and the response is to return no jobs rather than fail the alert
               cycle. A 262 naming msdb is exactly this case and used to fall through to the warning.
               Expected for read-only monitoring accounts; hit every alert cycle, so Info. The named
               remedy is direct table SELECTs, NOT SQLAgentReaderRole: that role gates the sp_help_job*
               interface only and confers nothing on the base tables this query reads — a #1823 field
               box had the role and still landed here every cycle. */
            _logger.LogInformation("[{Server}] Skipping recently-failed-job check (needs SELECT on msdb.dbo.sysjobs and sysjobhistory — SQLAgentReaderRole alone is not enough; see the monitoring-login grants in the README): {Message}",
                runtime.Config.DisplayName, ex.Message);
            return new List<FailedJobInfo>();
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: this reads the MONITORED SERVER's msdb over its own
               connection and its own timeout, not the store over the alert pass's deadline. It is a swallowed alert
               read, but not one #3013's mechanism can produce, and pooling the two would put a target-side outage
               in a number the operator reads as store contention. */
            _logger.LogWarning("[{Server}] Recently-failed-job check errored: {Message}",
                runtime.Config.DisplayName, ex.Message);
            return new List<FailedJobInfo>();
        }
    }

    /// <summary>
    /// One <see cref="AgentJobStepQuery"/> round trip to the target's msdb for the job names a Long-Running Query card shows (#3497).
    /// Gated and degraded like <see cref="FetchFailedJobsAsync"/>, and skipped for a PostgreSQL target. A denied or failed
    /// read returns an empty map and the card renders the raw job-id marker: annotation, never suppression.
    /// </summary>
    private async Task<IReadOnlyDictionary<AgentJobStepKey, AgentJobStepNames>> FetchAgentJobStepNamesAsync(
        List<ServerLoopState> servers, string serverKey, List<AgentJobStepKey> keys, CancellationToken cancellationToken)
    {
        /* Lookup only — held briefly under the lock (the command loop reconciles the list concurrently),
           then the connection I/O runs outside it. */
        ServerRuntime? runtime;
        lock (_serversLock)
        {
            runtime = servers
                .Select(s => s.Runtime)
                .FirstOrDefault(r => r is not null
                    && string.Equals(r.ServerId.ToString(CultureInfo.InvariantCulture), serverKey, StringComparison.Ordinal));
        }

        if (keys.Count == 0
            || runtime is null
            || runtime.Target.Engine != CollectorTargetEngine.SqlServer
            || runtime.Target.IsAzureSqlDb)
        {
            return new Dictionary<AgentJobStepKey, AgentJobStepNames>();
        }

        try
        {
            using var connection = new SqlConnection(runtime.ConnectionString);
            await connection.OpenAsync(cancellationToken);

            using var command = new SqlCommand(AgentJobStepQuery.BuildSql(keys.Count), connection) { CommandTimeout = 10 };
            for (int i = 0; i < keys.Count; i++)
            {
                /* Bound as uniqueidentifier so the ENGINE's type system does the compare — the byte-order
                   conversion already happened once, in AgentJobStepQuery.TryParseProgramName, and binding a
                   string here would invite a second, divergent spelling of it. */
                command.Parameters.Add(new SqlParameter(AgentJobStepQuery.JobIdParameter(i), SqlDbType.UniqueIdentifier) { Value = keys[i].JobId });
                command.Parameters.Add(new SqlParameter(AgentJobStepQuery.StepIdParameter(i), SqlDbType.Int) { Value = keys[i].StepId });
            }

            using var reader = await command.ExecuteReaderAsync(cancellationToken);
            return await AgentJobStepQuery.ReadAsync(reader, cancellationToken);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (SqlException ex) when (SqlServerPermissionErrors.IsPermissionDenied(ex.Number))
        {
            /* Same shared set, same reasoning, same remedy naming as the failed-jobs arm: every number in
               it means the login cannot read what it asked for, the response is to answer nothing rather
               than fail the alert cycle, and SQLAgentReaderRole is NOT the remedy (it gates sp_help_job*
               only). Info because a read-only monitoring login hits this on every Agent-annotated fire. */
            _logger.LogInformation("[{Server}] Skipping the Agent job-name lookup for the Long-Running Query card (needs SELECT on msdb.dbo.sysjobs and sysjobsteps — SQLAgentReaderRole alone is not enough; see the monitoring-login grants in the README). The card renders the unresolved form: {Message}",
                runtime.Config.DisplayName, ex.Message);
            return new Dictionary<AgentJobStepKey, AgentJobStepNames>();
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter, for FetchFailedJobsAsync's exact reason: this
               reads the MONITORED SERVER's msdb, not the store, and pooling the two would put a target-side
               outage in a number the operator reads as store contention. */
            _logger.LogWarning("[{Server}] Agent job-name lookup for the Long-Running Query card errored — the card renders the unresolved form: {Message}",
                runtime.Config.DisplayName, ex.Message);
            return new Dictionary<AgentJobStepKey, AgentJobStepNames>();
        }
    }

    /// <summary>How old a cached failed-jobs list may be and still be served (#5642). Older than this the body has
    /// stopped refreshing it (a stuck body, a dropped server), and an old list must not read as the current one.</summary>
    internal static readonly TimeSpan s_msdbCacheMaxAge = TimeSpan.FromMinutes(10);

    private static ServerLoopState? FindStateByServerKey(List<ServerLoopState> servers, string serverKey, object gate)
    {
        lock (gate)
        {
            return servers.FirstOrDefault(s => s.AlertRuntime is { } r
                && string.Equals(r.ServerId.ToString(CultureInfo.InvariantCulture), serverKey, StringComparison.Ordinal));
        }
    }

    /// <summary>
    /// The engine's failed-jobs feed (#5642), served from the list the collection body last read, no I/O. Records the lookback
    /// the engine asked for. Empty when nothing was read yet or the list is older than <see cref="s_msdbCacheMaxAge"/>.
    /// </summary>
    internal List<FailedJobInfo> ServeFailedJobsFromCache(List<ServerLoopState> servers, string serverKey, int lookbackMinutes)
    {
        var state = FindStateByServerKey(servers, serverKey, _serversLock);
        if (state is null)
        {
            return new List<FailedJobInfo>();
        }

        state.FailedJobsLookbackWanted = lookbackMinutes;
        var entry = state.FailedJobsCache;
        if (entry is null || DateTime.UtcNow - entry.FetchedUtc > s_msdbCacheMaxAge)
        {
            return new List<FailedJobInfo>();
        }

        return new List<FailedJobInfo>(entry.Jobs);
    }

    /// <summary>
    /// The engine's Agent-job name lookup (#5642), from the cache the body fills. An unresolved key is recorded as wanted for
    /// the next refresh and left out, so that card renders unresolved once (annotation, never suppression).
    /// </summary>
    internal IReadOnlyDictionary<AgentJobStepKey, AgentJobStepNames> ServeStepNamesFromCache(
        List<ServerLoopState> servers, string serverKey, IReadOnlyList<AgentJobStepKey> keys)
    {
        var found = new Dictionary<AgentJobStepKey, AgentJobStepNames>();
        var state = FindStateByServerKey(servers, serverKey, _serversLock);
        if (state is null)
        {
            return found;
        }

        foreach (var key in keys)
        {
            if (state.StepNamesCache.TryGetValue(key, out var names))
            {
                found[key] = names;
            }
            else
            {
                state.StepNamesWanted[key] = 0;
            }
        }

        return found;
    }

    /// <summary>
    /// Reads the msdb facts the alert engine wants (#5642) into the server's cache, after the collectors at the alert cadence,
    /// so the fleet pass stays store reads only. Each read degrades to an empty answer on denial or failure.
    /// </summary>
    private async Task RefreshMsdbCacheAsync(ServerLoopState server, CancellationToken cancellationToken)
    {
        var runtime = server.Runtime;
        if (runtime is null
            || runtime.Target.Engine != CollectorTargetEngine.SqlServer
            || runtime.Target.IsAzureSqlDb
            || !StampIsDue(server.NextMsdbRefresh, s_alertSweepInterval, DateTime.UtcNow))
        {
            return;
        }

        server.NextMsdbRefresh = DateTime.UtcNow.Add(s_alertSweepInterval);
        var one = new List<ServerLoopState> { server };
        var serverKey = runtime.ServerId.ToString(CultureInfo.InvariantCulture);

        if (server.FailedJobsLookbackWanted > 0)
        {
            var jobs = await FetchFailedJobsAsync(one, serverKey, server.FailedJobsLookbackWanted, cancellationToken);
            server.FailedJobsCache = new MsdbCacheEntry(DateTime.UtcNow, jobs);
        }

        if (!server.StepNamesWanted.IsEmpty)
        {
            var wanted = server.StepNamesWanted.Keys.Take(16).ToList();
            var names = await FetchAgentJobStepNamesAsync(one, serverKey, wanted, cancellationToken);
            if (server.StepNamesCache.Count > 1000)
            {
                server.StepNamesCache.Clear();
            }

            foreach (var pair in names)
            {
                server.StepNamesCache[pair.Key] = pair.Value;
            }

            foreach (var key in wanted)
            {
                server.StepNamesWanted.TryRemove(key, out _);
            }
        }
    }

    private async Task TryConnectAsync(ServerLoopState server, DarlingCollectorRunner runner, DarlingConfig config, ConnectAttempt? attempt, CancellationToken cancellationToken)
    {
        /* #4710: the attempt was made before the fleet gate (see ProcessServerSweepAsync), and the due check
           with it. No attempt means the server was not due for one, or was retired. */
        if (attempt is null)
        {
            return;
        }

        /* #4710: the attempt ran before the fleet permit, and a reload can replace the definition while it
           ran or while this body waited for the permit. A runtime built from the OLD definition must not be
           installed on an edited server: ReconcileServers already cleared Runtime and NextConnectAttempt for
           the edit, so nothing would reconnect and the server would keep collecting from the old target. A
           failed OLD attempt must not put the NEW definition into backoff either. ServerDefinitionEquals, not
           reference equality: a cost or alert-delivery edit replaces the held definition too, and that attempt
           is still good. The failure count is left alone (the edit's reconcile already reset it). */
        if (!ServerDefinitionEquals(server.Config, attempt.Value.Config))
        {
            _logger.LogInformation(
                "[{Server}] Definition changed during the connect attempt - connecting again with the new one",
                server.Config.DisplayName);
            server.NextConnectAttempt = DateTime.MinValue;
            return;
        }

        try
        {
            if (attempt.Value.Failure is { } connectFailure)
            {
                /* Rethrown into the catch below so a failed attempt takes the same path it always did. */
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(connectFailure).Throw();
            }

            var runtime = attempt.Value.Runtime!;

            /* #6771: the plan-capture setting is not part of ServerDefinitionEquals (an edit must not reconnect), so the
               attempt's runtime can carry the value from before an edit that landed while this body waited for the permit,
               and ReconcileServers had no runtime to re-stamp. The held definition is the current one: copy from it. */
            runtime.CapturePlans = server.Config.CapturePlans;
            server.Runtime = runtime;
            server.LastKnownRuntime = runtime;
            server.WatchingSinceUtc = DateTime.UtcNow;

            /* #4732: the definition comparison again, now that the runtime is on the state. ReconcileServers runs on
               the loop thread and clears Runtime when it replaces a definition, so an edit that lands between the check
               above and this assignment finds nothing to clear: this runtime, built from the old definition, would stay
               installed and nothing would reconnect it. An edit that lands later clears it, and the checks below (before
               the store writes, before the extended events DDL, before the first collector pass) each ask again so none
               of them runs against a connection string the server no longer has. */
            bool ConnectionIsStale() => !ConnectedRuntimeIsCurrent(server.Config, attempt.Value.Config, server.Runtime, runtime);
            if (ConnectionIsStale())
            {
                DiscardStaleConnection(server, runtime);
                return;
            }

            server.ConsecutiveConnectFailures = 0;

            /* #2255: cleared on success so a LATER failure prints in full even when it carries the same
               message as one from before this connect. Without this, a fixed-then-broken-again cause would be
               suppressed as a repeat of something the operator had already scrolled past. */
            server.LastConnectFailureLogged = null;

            /* #7067: how long the server was down and how many attempts it took, for the "Connected" line below. */
            var recoveryNote = TakeConnectRecoveryNote(server);

            /* #2228: the tripwire. The connection just told us which database it actually landed in, so this
               is the one moment the registration's claim can be checked against the server's own answer.
               Identity is registration-derived and never verified against the connection, so without this a
               registration pointing somewhere else collects that other database's rows under its own id,
               indefinitely and silently — and if a sibling registration names that database too, both collect
               it and the history is duplicated under two identities (#2220's byte-identical graphs).

               ERROR, not Warning: nothing clears this on its own and every sweep in the meantime stores
               mis-attributed rows. Logged on the TRANSITION so a standing misconfiguration does not bury
               itself. */
            var mismatch = DarlingServerConnector.DescribeDatabaseMismatch(
                server.Config.Database, runtime.ConnectedDatabase, server.Config.DisplayName);

            if (!string.Equals(server.LastDatabaseMismatchLogged, mismatch, StringComparison.Ordinal))
            {
                server.LastDatabaseMismatchLogged = mismatch;
                if (mismatch is not null)
                {
                    _logger.LogError("[{Server}] {Mismatch}", server.Config.DisplayName, mismatch);
                }
                else
                {
                    /* The transition BACK is worth one line too: it is the confirmation that an operator's
                       edit actually took, which otherwise requires trusting silence. */
                    _logger.LogInformation(
                        "[{Server}] now connected to the database it is registered for ('{Database}') — the " +
                        "earlier mismatch (#2228) is resolved.",
                        server.Config.DisplayName, runtime.ConnectedDatabase);
                }
            }
            /* Force the long-query trace (#1496) to re-reconcile on the next sweep after every (re)connect:
               an Azure database-scoped session can stop on reconnect, so a still-"applied" flag would
               otherwise skip restarting it. Cheap — the reconcile no-ops unless the desired state differs
               from what actually exists (ensure is IF-NOT-running START; drop is IF EXISTS). */
            server.LongQueryTraceApplied = null;
            /* #3754: and the two run-record slots the reconcile fills, for the same reason - they describe
               the sessions as of the LAST reconcile, and the next one is about to run against a fresh
               connection. A fault left standing here would classify the first post-reconnect run
               SESSION_MISSING before the reconcile had a chance to succeed; a stale partial note would
               name databases the reconnect may have just fixed. */
            server.LongQueryTraceFault = null;
            server.LongQueryTracePartialNote = null;
            server.LongQueryTraceAppliedKey = null;
            server.LongQueryTraceAppliedAtUtc = null;
            server.LongQueryTraceDropRetry.Reset();
            /* #4964: and the create side's "already warned" state, so a failure after the reconnect is a new one. */
            server.LongQueryTraceCreateWarned = false;
            /* #4961: and the always-on sessions' clock, so the connect path ensures them and stamps it again. */
            server.XeSessionsEnsuredAtUtc = null;
            /* Capture the id once, while the connection is freshly established and non-null: an on-load
               RunOneAsync below can drop server.Runtime on a mid-collection connection-level failure, so any
               later read of server.Runtime.ServerId (the schedule resolve, the connection edge) would NRE. */
            var serverId = runtime.ServerId;

            /* Retired containment (#1553 D1), the CONNECT-path re-check: a reconcile-remove may have retired this
               server while this connect body sat QUEUED on the fleet gate or ran the connect I/O (3+ min under
               distress). The connect SUCCEEDED, but a just-disabled server must incur ZERO durable side-effects —
               so bail BEFORE the registry upsert, the XE CREATE SESSION DDL, and the Server-Restored edge,
               dropping the runtime we just took. The entry check in ProcessServerSweepAsync covers the queued-
               dequeue case; this closes the window where removal lands DURING the connect itself. */
            if (server.Retired)
            {
                server.Runtime = null;
                server.LastKnownRuntime = null;
                return;
            }

            _logger.LogInformation("[{Server}] Connected ({Facts}, server_id {ServerId}){Recovery}",
                server.Config.DisplayName,
                DarlingServerConnector.DescribeConnectedFacts(runtime.Target, runtime.EngineEdition, runtime.EditionName,
                    AzureResourceSettings.IsHorizonDbHost(server.Config.Host)),
                serverId,
                recoveryNote);

            /* Stage 4: the offline->online connection edge (Server Restored) — fired HERE, right after the
               connection is established and BEFORE the on-load collectors run, using the captured serverId.
               The connect succeeded regardless of what the on-load collectors do next, so this is the correct
               point to record "online" (and it can't NRE on a Runtime the on-load loop might drop). Fires only
               if the server was previously seen offline; the first-ever connect is a silent baseline (the
               state machine mirrors the Dashboard's skip-first-check). */
            await _selfAlerts!.ApplyConnectionOutcomeAsync(
                serverId, server.Config.DisplayName, online: true, error: null, cancellationToken);

            /* Same edge, second consumer: discard anything we concluded about this server while it was
               unreachable. An Azure SQL DB firewall rejection or failover is reported with the same error
               numbers as "this login may not read master", so a verdict formed during the outage can be
               wrong — and used to persist until the service restarted, quietly degrading database-scoped
               collection (#1506). */
            runner.OnServerReconnected(serverId);

            /* #4732: an edit that landed during the store writes above has already cleared Runtime; do not write the old
               target's facts into the registry or create its extended events sessions. */
            if (ConnectionIsStale())
            {
                DiscardStaleConnection(server, runtime);
                return;
            }

            await DarlingObservability.UpsertServerAsync(_postgres!, runtime, _logger, cancellationToken);

            /* Extended Events are a SQL Server feature. Ungated, this ran SqlClient against a PostgreSQL
               target on every connect and logged "Failed to ensure XE sessions: Keyword not supported:
               'host'. - deadlock/blocked-process collection will read zero rows until resolved" — a warning
               that is both alarming and meaningless on an engine that has no XE, on a target whose deadlock
               collectors are engine-gated off anyway. Confirmed on a live PostgreSQL target. */
            if (runtime.Target.Engine == CollectorTargetEngine.SqlServer)
            {
                var attentionEnabled = StoreConfigProvider.ResolveSchedule("attention", server.Config.ServerId, _scheduleOverrides).Enabled;
                var captureOutcome = new DarlingXeSessions.CaptureEnsureOutcome();
                var attentionFault = await DarlingXeSessions.EnsureAllAsync(runtime, runner, _logger, cancellationToken, attentionEnabled, captureOutcome, server.XeOpenFailures);
                server.AttentionXeEnsuredWhileEnabled = attentionEnabled;
                server.XeSessionsEnsuredAtUtc = DateTime.UtcNow;

                /* #8528: the same hand-off as the sweep's ensure, so a session this connect's ensure started awaits its read too. A
                   capture run that recorded SESSION_MISSING before the connection was dropped is not a capture that is down once the
                   reconnect has started its session. */
                ApplyCaptureEnsure(server, captureOutcome, attentionFault, DateTime.UtcNow);
            }

            /* On-load config snapshots (effective FrequencyMinutes 0) run once per connect, then every
               scheduled collector becomes immediately due — mirrors Lite's server-open behavior. The
               effective schedule layers config_collector_schedules overrides on CollectorScheduleDefaults;
               a collector disabled by an override is neither run on-load nor scheduled.

               These on-load runs are NOT under the per-server CollectionGate (unlike the scheduled sweep and
               snapshot_now). Safe today: this path only runs while Runtime is null, and a snapshot_now needs
               a non-null Runtime, so the two never overlap for one server. If TryConnect's timing ever changes
               so a connect can race a snapshot, gate this loop too.

               #4999: they ARE under the per-(server, collector) slot a detached daily run holds, which the
               CollectionGate never covered. The scheduled run of each on-load collector is detached and outlives its
               pass, so a fault and a reconnect while that run is still going would start a second run beside it.
               RunOnLoadAsync takes the slot for the run's length and leaves out a collector whose slot is held;
               the next-due seeding below still happens for it. */
            var now = DateTime.UtcNow;
            /* #1575: seed each scheduled collector's first post-connect due time from its persisted last-run
               watermark so a restart RESUMES the real cadence instead of re-phasing it up to a full interval
               forward (which starved long-frequency collectors like the daily index_object_stats across a
               restart-heavy window). ONE batched round-trip reads every collector's MAX(collection_time) for this
               server; ComputeSeededNextDue turns each into a due time — a recently-run collector waits out the
               remaining interval, an overdue / never-run one runs promptly under a small per-server jitter that
               de-clusters the fleet WITHOUT the old full-interval defer (#1553's anti-herd intent, capped). The
               steady-state advance in RunDueCollectorsAsync stays on the exact interval. */
            var watermarks = await ReadCollectorWatermarksAsync(_postgres!, serverId, _scheduleOverrides, _logger, cancellationToken);

            /* #4938: the server's own clock, read once here and held on the server's state, so a collector that has a run
               time is seeded on this server's wall clock and no tick ever queries for it. A failed read keeps the clock
               already held (UTC for a server seen the first time); the post-run refresh of server_properties and
               pg_server_config (RunOneAsync) updates it as those rows arrive. */
            if (await TryReadServerClockAsync(_postgres!, serverId, runtime.Target.Engine, _logger, cancellationToken) is { } connectClock)
            {
                server.Clock = connectClock;
            }

            /* #4732: the first collector pass on this connection is the one the edit check exists for. */
            if (ConnectionIsStale())
            {
                DiscardStaleConnection(server, runtime);
                return;
            }

            foreach (var name in CollectorScheduleDefaults.All.Keys)
            {
                /* The SAME pre-dispatch engine gate the scheduled sweep applies (see RunDueCollectorsAsync),
                   which this loop never got. Without it, the on-load pass dispatches every foreign-engine
                   collector once per connect: a PostgreSQL target ran server_config, database_config,
                   database_scoped_config, trace_flags and server_properties as T-SQL and logged five fake
                   SUCCESS rows with zero rows collected — confirmed on a live PostgreSQL target. Those rows
                   feed the health bands and analysis, which key on status, so a fake success is worse than an
                   error. Re-read from server.Runtime because a preceding RunOneAsync in this loop can have
                   nulled it on a connection-level failure. */
                if (server.Runtime is null
                    || !CollectorCatalog.EngineMatches(name, server.Runtime.Target)
                    /* And the within-engine gate, on EVERY engine — same reasoning as the scheduled sweep,
                       and extended to SQL Server with it (#2579). This loop runs on every connect and
                       reconnect, so leaving it PostgreSQL-scoped would keep landing fake SUCCESS rows for
                       gated-off SQL Server collectors at exactly the moments an operator is watching. */
                    || !CollectorCatalog.AppliesTo(name, server.Runtime.Target))
                {
                    continue;
                }

                /* Captured serverId, not server.Runtime.ServerId: an earlier on-load RunOneAsync in this loop
                   can null server.Runtime on a connection-level failure, which would otherwise NRE here. */
                var effective = StoreConfigProvider.ResolveSchedule(name, serverId, _scheduleOverrides);
                if (!effective.Enabled)
                {
                    continue;
                }

                await SeedCollectorAtConnectAsync(server, runner, name, serverId, effective, watermarks, now, cancellationToken);
            }

            /* #5597: every due stamp above was seeded from the clock read before the on-load runs, and this body is the
               server's only body, so a slot that came due while it ran could not have run. Slots count as skipped from
               here on (RunDueCollectorsAsync). The stamps themselves are not moved: when the first rows land is unchanged. */
            Interlocked.Exchange(ref server.SeedFinishedTicks, DateTime.UtcNow.Ticks);

            /* Phase the first scheduled analysis over a SMALL fixed sub-2.5-minute window (#1553 jitter site 3):
               at a fleet restart every freshly connected server would otherwise become analysis-due in the same
               sweep, and with N=4 concurrency that clusters 4 analysis passes at once. A deterministic per-server
               offset de-clusters them while keeping post-restart analysis prompt (state-M3). The window is a
               fixed 150s, NOT the full analysis interval — full-interval phasing would break the "already-
               populated store analyzes promptly" promise by up to the interval, and is redundant since analysis
               already runs inside the N=4-bounded body. Left at MinValue when analysis is disabled so re-enabling
               still runs immediately (the sweep gates on config.Analysis.Enabled). */
            server.NextAnalysisDue = config.Analysis.Enabled
                ? DateTime.UtcNow.Add(CadencePhaseOffset(serverId, 150))
                : DateTime.MinValue;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            server.Runtime = null;

            /* Retired containment (#4795), mirroring the CONNECT-path re-check on the online path above: a removal
               (Retired, then Forget) that lands during a failed connect must leave no alert state and send nothing.
               Applying the offline outcome below would write Offline under the removed server's key AFTER Forget
               cleared it, and a re-added server (same storage name, same server_id) would inherit that Offline.
               The check sits ahead of the failure count, the backoff and the retry log for the same reason: a
               removed server is never retried, so counting the failure, scheduling a retry or logging "retrying
               in Ns" for it would be false. server.Runtime = null above still runs first. */
            if (server.Retired)
            {
                return;
            }

            /* #4710: back off while the server stays down (60 s doubling to a 240 s cap, jittered), rather
               than a fixed 60 s. A definition edit or a successful connect resets the count. */
            server.ConsecutiveConnectFailures++;
            var retryDelay = ServerConnectBackoff.NextDelay(server.ConsecutiveConnectFailures, Random.Shared.NextDouble());
            server.NextConnectAttempt = DateTime.UtcNow.Add(retryDelay);
            var retrySeconds = (int)Math.Round(retryDelay.TotalSeconds);
            var failure = LogConnectFailure(server, ex, retrySeconds);

            /* Stage 4: the online->offline connection edge (Server Unreachable) — fires once when a
               previously-connected server can no longer be reached; a repeated failed reconnect does NOT
               re-fire (the state machine dedups). server_id comes from the CONFIG rather than the runtime,
               because Runtime is null here by definition -- and post-#2218 the config carries the STORED id,
               so an alert on a server that has never once connected keys on the same identity its collected
               history does. */
            /* #7590: the same fact on the registry, so the web pages, the viewer and MCP read an unreachable server as Offline with the
               reason instead of waiting out the 30 minute collection age. Written before the alert call, which can wait on a slow send. */
            await DarlingObservability.MarkConnectFailedAsync(_postgres!, server.Config, failure, _logger, cancellationToken, server.NextConnectAttempt);
            /* The registry write above awaits, and a removal can land in it: re-check right before the alert so a removed server never raises one. */
            if (server.Retired)
            {
                return;
            }

            await _selfAlerts!.ApplyConnectionOutcomeAsync(
                server.Config.ServerId,
                server.Config.DisplayName, online: false, error: failure, cancellationToken);
        }
    }

    /// <summary>
    /// Logs one failed connect attempt and returns the failure text. #2255: full text on a new cause. #7067: while the cause
    /// stays the same, the "still failing" line is written at most once an hour with the attempts and downtime.
    /// </summary>
    internal string LogConnectFailure(ServerLoopState server, Exception ex, int retrySeconds)
    {
        var now = RepeatLog.Clock();
        server.ConnectDownSinceUtc ??= now;
        server.ConnectAttemptsSinceDown++;

        /* #2255: full text on a NEW cause, one line while it persists. A credential that cannot be
           decrypted on this host is not a transient connect failure, so its explanation is worth Error
           once and worth almost nothing on the 1,440th repeat. */
        /* #6183: SqlClient's native network library not loading breaks every SQL Server connection from this
           install, and "The type initializer for 'TdsParser' threw an exception" does not say why. The shared
           explanation replaces the raw text, and it is logged once for the whole process (it is the same cause
           for every server), not once per server with a retry line. The retry loop itself is unchanged. */
        var nativeLoadFailure = SqlClientNativeLoadFailure.Describe(ex, AppContext.BaseDirectory);
        /* #9692: a server certificate this machine rejects gets the shared sentence that says so after the driver's text. */
        var failure = nativeLoadFailure ?? ServerCertificateTrustFailure.Append(ex.Message, ex, DarlingServerConnector.ConnectsStrict(server.Config));
        if (nativeLoadFailure is not null)
        {
            server.LastConnectFailureLogged = failure;
            server.LastConnectFailureLineUtc = now;
            if (Interlocked.Exchange(ref _nativeLoadFailureLogged, 1) == 0)
            {
                _logger.LogError("Connect failed and will keep failing until fixed: {Message}", failure);
            }
        }
        else if (!string.Equals(server.LastConnectFailureLogged, failure, StringComparison.Ordinal))
        {
            server.LastConnectFailureLogged = failure;
            server.LastConnectFailureLineUtc = now;
            if (ex is SavedSecretUnavailableException)
            {
                /* Error, not Warning: a saved password this host cannot open (the key file gone, a different key held, the connection
                   changed, a DPAPI blob from another machine, #9749) does not clear on its own, so it needs an operator. The type, not
                   the sentence, says so. */
                _logger.LogError("[{Server}] Connect failed and will keep failing until fixed: {Message}",
                    server.Config.DisplayName, failure);
            }
            else
            {
                _logger.LogWarning("[{Server}] Connect failed, retrying in {Delay}s: {Message}",
                    server.Config.DisplayName, retrySeconds, failure);
            }
        }
        else if (now - server.LastConnectFailureLineUtc >= StillFailingInterval)
        {
            server.LastConnectFailureLineUtc = now;
            _logger.LogWarning(
                "[{Server}] Connect still failing after {Attempts} attempts over {Down}, retrying in {Delay}s (same cause as logged above)",
                server.Config.DisplayName, server.ConnectAttemptsSinceDown, RepeatLogGate.FormatSpan(now - server.ConnectDownSinceUtc.Value), retrySeconds);
        }

        return failure;
    }

    /// <summary>
    /// Warning for a classified PostgreSQL fault (#7067): logged when first seen and when the text changes, then once a day.
    /// The collection_log row is written every run, and a success clears the memory.
    /// </summary>
    internal void LogPostgresFault(string serverName, string collectorName, string status, string? sqlState, string explanation)
    {
        if (RepeatLog.ShouldLog(serverName, collectorName, RepeatLogChannel.PostgresFault, $"{status}|{sqlState}|{explanation}"))
        {
            _logger.LogWarning("  [{Server}] {Collector} => {Status} ({SqlState}): {Message}",
                serverName, collectorName, status, sqlState, explanation);
        }
    }

    /// <summary>#7067: how long the "still failing" connect line stays quiet.</summary>
    internal static readonly TimeSpan StillFailingInterval = TimeSpan.FromHours(1);

    /// <summary>
    /// #7067: the tail of the "Connected" line after failed connects, and the reset of the failure bookkeeping. Empty when the
    /// server connected first time.
    /// </summary>
    internal string TakeConnectRecoveryNote(ServerLoopState server)
    {
        var downSince = server.ConnectDownSinceUtc;
        var attempts = server.ConnectAttemptsSinceDown;
        server.ConnectDownSinceUtc = null;
        server.ConnectAttemptsSinceDown = 0;
        server.LastConnectFailureLineUtc = default;
        return downSince is null
            ? string.Empty
            : $", after {attempts} failed attempt(s) over {RepeatLogGate.FormatSpan(RepeatLog.Clock() - downSince.Value)} down";
    }

    /// <summary>1 once the native-library load failure (#6183) has been logged. It is one cause for every server.</summary>
    private int _nativeLoadFailureLogged;

    /// <summary>
    /// One collector's part of the connect pass: an on-load collector (frequency 0) runs now and is seeded to its daily recapture,
    /// then the early recapture of #9270 is applied AFTER that seed. Every other collector is seeded from its watermark.
    /// </summary>
    internal async Task SeedCollectorAtConnectAsync(
        ServerLoopState server, DarlingCollectorRunner runner, string name, int serverId, EffectiveSchedule effective,
        IReadOnlyDictionary<string, DateTime> watermarks, DateTime now, CancellationToken cancellationToken)
    {
        if (effective.FrequencyMinutes == 0)
        {
            var onLoadOutcome = new RunOutcome();
            var ranAtConnect = await RunOnLoadAsync(server, runner, name, serverId, effective, cancellationToken, onLoadOutcome);

            /* #3929/#3930: ALSO becomes due again on CollectorScheduleDefaults.OnLoadRecaptureMinutes,
               seeded from the SAME pre-dispatch watermark used below - the run just above updates it
               moments from now, but seeding from the watermark read at the top of this method means a
               collector that already ran recently (a quick reconnect) is not re-phased a full day
               forward. Without this, a long-lived connection never re-captures: its on-load config
               snapshot ages out of retention (#3930) and a cleared trace flag has nothing to overwrite
               its stale ON row (#3929) until the next reconnect. */
            var onLoadInterval = CollectorScheduleDefaults.OnLoadRecaptureMinutes;
            var onLoadLastRun = watermarks.TryGetValue(name, out var w0) ? w0 : (DateTime?)null;
            var onLoadJitter = SeedJitter(serverId, onLoadInterval * 60);
            if (effective.RunAtMinute is int onLoadRunAt)
            {
                SeedOnLoadRunTime(server, name, serverId, onLoadRunAt, onLoadInterval, ranAtConnect, onLoadLastRun);
            }
            else
            {
                lock (server.ScheduleLock)
                {
                    server.RunTimeSlots.TryRemove(name, out _);
                    server.NextDue[name] = ComputeSeededNextDue(onLoadLastRun, onLoadInterval, now, onLoadJitter);
                }
            }

            /* #9270: after the seed above, which would otherwise put the next capture a day out. */
            ApplyTransitionalRecapture(server, name, onLoadOutcome.RecaptureEarly);
        }
        else
        {
            var lastRun = watermarks.TryGetValue(name, out var w) ? w : (DateTime?)null;
            var jitter = SeedJitter(serverId, effective.FrequencyMinutes * 60);

            /* #4938: with a run time the seed is the slot (ComputeSeededNextDue holds the rules), on this
               server's clock as read above; the slot's inputs are kept beside the stamp so a reload or a clock
               change computes it again from the same last run. */
            if (effective.RunAtMinute is int runAt)
            {
                var clock = server.Clock;
                lock (server.ScheduleLock)
                {
                    /* #5033: a daily run of the previous connection can still be recording, so its last run counts. */
                    server.RunTimeSlots.TryGetValue(name, out var heldSlot);
                    var seedLastRun = Newer(heldSlot?.LastRunUtc, lastRun);
                    server.NextDue[name] = ComputeSeededNextDue(
                        seedLastRun, effective.FrequencyMinutes, now, jitter, new RunTimeRule(runAt, serverId, clock.ToUtc));
                    server.RunTimeSlots[name] = new RunTimeSlot(runAt, effective.FrequencyMinutes, clock.Id, seedLastRun);
                }
            }
            else
            {
                lock (server.ScheduleLock)
                {
                    server.RunTimeSlots.TryRemove(name, out _);
                    server.NextDue[name] = ComputeSeededNextDue(lastRun, effective.FrequencyMinutes, now, jitter);
                }
            }
        }
    }

    /// <summary>
    /// #4999: the at-connect run of ONE on-load collector (frequency 0), inline in <see cref="TryConnectAsync"/>. A detached scheduled
    /// run can outlive its pass, so this takes the (server, collector) slot (<see cref="TryTakeInlineDailySlot"/>) and leaves the
    /// collector out when it is held. The caller still seeds its next due time. Internal for tests (<see cref="RunOneBodyOverride"/>).
    /// </summary>
    /// <param name="serverId">The id the connect captured, still valid after a run nulls the server's runtime.</param>
    /// <param name="effective">The collector's effective schedule, resolved by the caller.</param>
    /// <returns>True when the collector ran and succeeded, false when its slot was held or the run failed.</returns>
    internal async Task<bool> RunOnLoadAsync(
        ServerLoopState server, DarlingCollectorRunner runner, string collectorName, int serverId, EffectiveSchedule effective,
        CancellationToken cancellationToken, RunOutcome? outcome = null)
    {
        using var slot = TryTakeInlineDailySlot(serverId, collectorName, effective);
        if (slot is null)
        {
            _logger.LogInformation(
                "  [{Server}] {Collector} not run at connect: its scheduled daily run is still going (#4999)",
                server.Config.DisplayName, collectorName);
            return false;
        }

        /* null, not the live mark: the on-load dispatch is not a scheduled sweep body and
           never resets it, so folding it in would mix a previous body's bookkeeping
           into these rows - the cross-body contamination the reset exists to prevent. */
        var runOutcome = outcome ?? new RunOutcome();
        await RunOneAsync(server, runner, collectorName, peerMaxAtDispatchMs: null, cancellationToken, runOutcome: runOutcome);
        return runOutcome.Succeeded;
    }

    /// <summary>
    /// #9270: a <c>database_config</c> capture taken while a database is restoring or recovering holds engine defaults, and the
    /// next capture is a day away. When the stored captures say so (<paramref name="recaptureEarly"/> true,
    /// <see cref="TransitionalDatabaseRuns.RecaptureIsDue"/>) the collector is due again in
    /// <see cref="CollectorScheduleDefaults.TransitionalRecaptureMinutes"/>. Null changes nothing. A run time keeps its time of day.
    /// </summary>
    internal void ApplyTransitionalRecapture(ServerLoopState server, string collectorName, bool? recaptureEarly)
    {
        if (recaptureEarly is not true)
        {
            return;
        }

        lock (server.ScheduleLock)
        {
            if (server.RunTimeSlots.ContainsKey(collectorName) || !server.NextDue.ContainsKey(collectorName))
            {
                return;
            }

            server.NextDue[collectorName] = DateTime.UtcNow.AddMinutes(CollectorScheduleDefaults.TransitionalRecaptureMinutes);
        }
    }

    private static bool IsTransitionalCaptureCollector(string collectorName) =>
        string.Equals(collectorName, DatabaseConfigCollector.Instance.Name, StringComparison.Ordinal);

    /// <summary>
    /// #9270: decides the early recapture after a successful <c>database_config</c> run. A caller passing a
    /// <paramref name="runOutcome"/> gets the answer there and applies it itself. Without one (the detached daily run) it is applied here.
    /// </summary>
    private async Task SettleTransitionalRecaptureAsync(
        ServerLoopState server, ServerRuntime runtime, string collectorName, RunOutcome? runOutcome, CancellationToken cancellationToken)
    {
        var recaptureEarly = await ReadRecaptureDueAsync(runtime, cancellationToken);
        if (runOutcome is not null)
        {
            runOutcome.RecaptureEarly = recaptureEarly;
        }
        else
        {
            ApplyTransitionalRecapture(server, collectorName, recaptureEarly);
        }
    }

    /// <summary>
    /// #9270: <see cref="TransitionalDatabaseRuns.RecaptureIsDue"/> over the stored <c>database_config</c> captures of the databases
    /// transitional in the newest one. Null when the read failed, which leaves the schedule alone.
    /// </summary>
    private async Task<bool?> ReadRecaptureDueAsync(ServerRuntime runtime, CancellationToken cancellationToken)
    {
        if (RecaptureDueOverride is { } answer)
        {
            return answer(runtime.ServerId);
        }

        if (_postgres is null)
        {
            return null;
        }

        try
        {
            return await QueryRecaptureDueAsync(_postgres, runtime.ServerId, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogDebug("Observability: transitional database read for server_id {ServerId} failed: {Message}", runtime.ServerId, ex.Message);
            return null;
        }
    }

    /// <summary>#9270: the store read behind <see cref="ReadRecaptureDueAsync"/>.</summary>
    internal static async Task<bool> QueryRecaptureDueAsync(NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        var states = string.Join(", ", ConfigChangeDiff.TransitionalDatabaseStates.Select(state => "'" + state + "'"));
        await using var command = postgres.CreateCommand(
            "SELECT d.database_name, d.capture_time, d.state_desc FROM v_database_config AS d WHERE d.server_id = $1 " +
            "AND d.database_name IN (SELECT n.database_name FROM v_database_config AS n WHERE n.server_id = $1 " +
            "AND n.capture_time = (SELECT max(m.capture_time) FROM v_database_config AS m WHERE m.server_id = $1) " +
            "AND upper(n.state_desc) IN (" + states + "))");
        command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
        command.Parameters.AddWithValue(serverId);
        var captures = new List<TransitionalDatabaseRuns.Capture>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            if (!reader.IsDBNull(0) && !reader.IsDBNull(1))
            {
                captures.Add(new TransitionalDatabaseRuns.Capture(reader.GetDateTime(1), reader.GetString(0), reader.IsDBNull(2) ? null : reader.GetString(2)));
            }
        }

        return TransitionalDatabaseRuns.RecaptureIsDue(captures);
    }

    /// <summary>
    /// #4938: seeds an on-load collector's daily re-run. A successful at-connect run counts for today when it fell at or after
    /// today's slot, else for the day before, so a connect just after the slot cannot run it twice. A failed or never-started run
    /// is not a run: the slot is seeded from the last run on record.
    /// </summary>
    internal void SeedOnLoadRunTime(
        ServerLoopState server, string name, int serverId, int runAtMinute, int intervalMinutes, bool ranAtConnect, DateTime? watermark)
    {
        var jitter = SeedJitter(serverId, intervalMinutes * 60);
        var clock = server.Clock;
        var rule = new RunTimeRule(runAtMinute, serverId, clock.ToUtc);
        var now = DateTime.UtcNow;
        lock (server.ScheduleLock)
        {
            var lastRun = watermark;
            if (ranAtConnect)
            {
                lastRun = now;
            }
            else if (server.RunTimeSlots.TryGetValue(name, out var held) && held.LastRunUtc is { } heldRun && (lastRun is null || heldRun > lastRun))
            {
                lastRun = heldRun;
            }

            server.NextDue[name] = ComputeSeededNextDue(lastRun, intervalMinutes, now, jitter, rule);
            server.RunTimeSlots[name] = new RunTimeSlot(runAtMinute, intervalMinutes, clock.Id, lastRun);
        }
    }

    /// <summary>
    /// #8361: whether the server's role leaves <c>query_store_hints</c> nothing to read: every Query Store database in its newest
    /// <c>query_store_health</c> capture is a readable secondary, or, with none, its newest stored replica role is Secondary. Never
    /// when a <c>query_store_replica</c> is set. Same store facts as <see cref="DarlingQueryStoreReadableSecondary"/>.
    /// With the <c>query_store_health</c> collector disabled the capture is frozen (#8402): a PRIMARY or SECONDARY role overrules it,
    /// else the newest query_store run decides. #8541: the collector's newest run that stored no row keeps the gate closed for an hour
    /// (a distributed AG forwarder reads PRIMARY), then one run reads <c>readonly_reason</c> again.
    /// False when the store cannot answer, so the collector runs.
    /// </summary>
    internal async Task<bool> QueryStoreHintsStandsDownAsync(ServerLoopState server, ServerRuntime runtime, CancellationToken cancellationToken)
    {
        if (QueryStoreReadableSecondaryOverride is { } answer)
        {
            return answer(runtime.ServerId);
        }

        if (_postgres is null)
        {
            return false;
        }

        var healthCaptureRefreshes = StoreConfigProvider.ResolveSchedule(QueryStoreHealthCollector.Instance.Name, runtime.ServerId, _scheduleOverrides).Enabled;
        return await DarlingQueryStoreReadableSecondary.GateStandsDownAsync(
            _postgres, runtime.ServerId, server.Config.DisplayName, healthCaptureRefreshes, ServiceCommandDeadlines.CollectionSweepSeconds, cancellationToken);
    }

    /// <summary>
    /// One server's scheduled collector pass: runs or detaches every due collector. Internal (#4938) so a test can drive it with
    /// <see cref="RunOneBodyOverride"/>.
    /// </summary>
    internal async Task RunDueCollectorsAsync(ServerLoopState server, DarlingCollectorRunner runner, CancellationToken cancellationToken)
    {
        var runtime = server.Runtime;
        if (runtime is null)
        {
            return;
        }

        /* Non-blocking: if an on-demand snapshot_now holds this server's gate, skip its scheduled sweep
           this pass (the due collectors run next sweep) — the main loop NEVER blocks on the gate, so a
           long snapshot cannot starve collection of the OTHER servers. */
        if (!await server.CollectionGate.WaitAsync(0, cancellationToken))
        {
            return;
        }

        try
        {
            var now = DateTime.UtcNow;

            /* #5735: what the PREVIOUS body measured is the cause of any slot this one steps over, so it is read before this
               body overwrites it. The daily-run permit backlog is read as it stands now, so a row that carries a lost daily
               slot can state it beside the loss. */
            var priorCauses = new CycleSkipCauses(
                server.LastBodyMs, server.LastBodySlowestName, server.LastBodySlowestMs, server.LastGateWaitMs,
                server.LastAnalysisMs, server.LastGateWaitAnalysisHolders,
                _dailyRunPermits.Waiting,
                _dailyRunPermits.OldestWaitUtc is { } oldestDailyWait ? (long)Math.Max(0, (now - oldestDailyWait).TotalMilliseconds) : 0,
                server.LastGateWaitHolder);
            var bodyStarted = Stopwatch.GetTimestamp();
            var bodySlowestName = (string?)null;
            var bodySlowestMs = 0L;

            /* #9192: this body's longest collector run as the collection log measures it, kept for the bodies that wait for the
               slot it holds (FleetSlotHolds). Its own tally, apart from the wall-clock one above. */
            SlotHold? heldLongest = null;

            /* #2864: the peer high-water mark describes ONE body. Reset here rather than decayed, because
               the comparison it feeds is 'were this sweep's other collectors slow', and a mark carried
               across bodies would answer a different question with the same number. */
            server.SweepPeerMaxMs = -1;
            foreach (var name in CollectorScheduleDefaults.All.Keys)
            {
                if (cancellationToken.IsCancellationRequested)
                {
                    return;
                }

                /* Wrong-engine collectors are dropped BEFORE dispatch, not gated inside the runner: a
                   definition whose dialect the target does not speak must leave no trace at all. The
                   runner's own CollectorCatalog.AppliesTo check returns 0 rows, which RunOneAsync would
                   record as SUCCESS — fine for the handful of Azure-gated collectors, but with a second
                   engine in the catalog every target would log a fake success per foreign collector per
                   cycle (most are 1-minute), flooding collection_log and feeding phantom successes to the
                   health bands and analysis, which key on status. This is Darling's equivalent of Lite's
                   pre-dispatch SKIPPED path: no dispatch, no log row, no NextDue churn. */
                if (!CollectorCatalog.EngineMatches(name, runtime.Target))
                {
                    continue;
                }

                /* WITHIN-engine gates get the same treatment, on EVERY engine.
                   EngineMatches above drops the wrong DIALECT; it says nothing about a collector that is
                   right-dialect but inapplicable to this particular target — pg_wait_stats reads Aurora's own
                   wait instrumentation, so on stock PostgreSQL it dispatched, came back with 0 rows, and
                   RunOneAsync recorded SUCCESS. At a 1-minute cadence that is ~1,440 fake successes a day per
                   server, and the PR promised "a graceful skip with an explanation" instead. (pg_statement_stats
                   was the second such collector until #2625 gave it a vanilla pg_stat_statements path; it now
                   applies to every PostgreSQL target and reaches this gate on none of them.)

                   #2579 EXTENDS THIS TO SQL SERVER, which the PostgreSQL change deliberately left alone as
                   "its own decision" because it changes a shipping SKU's log semantics for the Azure-gated
                   collectors. Here is that decision, and what settled it is that the cost turned out to be
                   the opposite of cosmetic. On an AWS RDS fleet the SQL Server gates are not a handful: 84
                   instances x agent_status and running_jobs x a 5-minute cadence is ~24,000 rows a day that
                   say SUCCESS about collectors deliberately not running. A gated-off run recorded as SUCCESS
                   is byte-identical to a real one — same status, zero rows, no note — so nothing downstream
                   can tell them apart. That is not merely noise: it is the shape the whole miss vocabulary
                   exists to prevent, and it read as evidence of working collection convincingly enough to
                   produce an issue and a PR built on it before the 0ms durations gave it away.

                   No log row is the honest outcome, and it is not silent: --test-connection names exactly
                   which collectors do not apply to a target, and why, before the service ever runs. */
                if (!CollectorCatalog.AppliesTo(name, runtime.Target))
                {
                    continue;
                }

                /* Effective schedule = config_collector_schedules override layered on the code default.
                   A disabled collector is skipped; the frequency the NextDue stamp advances by is the
                   EFFECTIVE one, so an override takes effect immediately. An on-load collector (freq 0) is
                   NOT skipped here (#3929/#3930): it also reruns on
                   CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes, in addition to the immediate
                   on-connect run TryConnectAsync's on-load loop still does — a long-lived connection would
                   otherwise never refresh it again, aging its config snapshot out of retention (#3930) and
                   leaving a cleared trace flag with no later row to overwrite its stale ON one (#3929). */
                var effective = StoreConfigProvider.ResolveSchedule(name, runtime.ServerId, _scheduleOverrides);
                if (!effective.Enabled
                    || !server.NextDue.TryGetValue(name, out var due))
                {
                    continue;
                }

                var interval = CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(effective.FrequencyMinutes);
                var intervalSpan = TimeSpan.FromMinutes(interval);

                /* #4938: a collector that has a run time is scheduled on its slot, not on the interval grid below. The
                   slot is the run time on this server's clock plus the server's spread, one a day (RunTimeSlots holds what
                   the stamp was computed from). The pass hands the run off from the slot until an hour after it and never
                   later: a day it could not hand off is skipped, not replayed, like any missed slot (#4636). A run handed
                   off is detached below with every other daily collector, so it waits for the fleet cap and is never
                   dropped for waiting. The clock is read from memory (ServerLoopState.Clock); a clock that has changed
                   since the stamp was computed, such as a server's own zone arriving after its first
                   server_properties row, computes the slot again from the last run held beside the stamp. */
                RunTimeHandOff? handOff = null;
                if (effective.RunAtMinute is int runAtMinute)
                {
                    var clock = server.Clock;
                    var rule = new RunTimeRule(runAtMinute, runtime.ServerId, clock.ToUtc);
                    var jitter = SeedJitter(runtime.ServerId, interval * 60);
                    /* #5033: the slot is read, seeded or re-seeded and stepped under the server's schedule lock, so a
                       reload's recompute or a run's record never lands between the read and the write. The lock covers only
                       these in-memory steps; the log lines and the gate-stat count follow it. */
                    RunTimeSlot slot = null!;
                    RunTimeStep step = default;
                    var stampGone = false;
                    var floor = _skipCreditFloor.Floor;
                    lock (server.ScheduleLock)
                    {
                        if (!server.NextDue.TryGetValue(name, out due))
                        {
                            stampGone = true;
                        }
                        else
                        {
                            if (!server.RunTimeSlots.TryGetValue(name, out slot!))
                            {
                                slot = new RunTimeSlot(runAtMinute, interval, clock.Id, null);
                                server.RunTimeSlots[name] = slot;
                            }
                            else if (!string.Equals(slot.ClockId, clock.Id, StringComparison.Ordinal))
                            {
                                due = ComputeSeededNextDue(slot.LastRunUtc, interval, now, jitter, rule);
                                server.NextDue[name] = due;
                                slot = slot with { ClockId = clock.Id };
                                server.RunTimeSlots[name] = slot;
                            }

                            step = StepRunTimeCollector(due, now, floor, interval, rule, jitter);
                            if (step.Action == RunTimeAction.SkipDay)
                            {
                                server.NextDue[name] = step.NextDue;
                            }
                        }
                    }

                    if (stampGone || step.Action == RunTimeAction.NotDue)
                    {
                        continue;
                    }

                    if (step.Action == RunTimeAction.SkipDay)
                    {
                        _fleetGateStats?.RecordSkippedSlots(step.Skipped);
                        server.CycleSkips.AddDailyLost(name, step.Skipped, due);
                        _logger.LogInformation(
                            "  [{Server}] {Collector} skipped today's run: the pass could not hand it off within {Grace} minutes of its run time, so it waits for its next run time, {Next:u} (#4938)",
                            server.Config.DisplayName, name, CollectorRunTime.GraceMinutes, step.NextDue);
                        continue;
                    }

                    /* Yesterday's run still holds the (server, collector) slot, going or queued for a permit: today's run
                       would be refused at once, so it is not handed off, and the slot stays unserved with its stamp where it
                       is. The next tick asks again inside the grace. */
                    if (_detachedCollectorGates.TryGetValue((runtime.ServerId, name), out var heldGate) && heldGate.IsHeld)
                    {
                        _logger.LogDebug(
                            "  [{Server}] {Collector} not handed off this tick: its previous daily run still holds its slot (#4938)",
                            server.Config.DisplayName, name);
                        continue;
                    }

                    /* Today's slot is served only when today's run takes its (server, collector) slot, so the stamp, the
                       slot's last run and the count of a run wait for it (RunOneAsync records them through this). When
                       yesterday's run still holds the slot, nothing is recorded and the stamp stays where it is: the next
                       tick hands the run off again inside the grace, and past the grace it counts as one skipped slot. */
                    handOff = new RunTimeHandOff(slot, step.NextDue);
                }
                else
                {
                    /* #4732: a due time more than one interval ahead can only be a wall clock that stepped backwards after
                       the time was stamped; left alone it pauses this collector for as long as the step. Treated as due
                       now. (RecomputeNextDueAsync, on a schedule reload, does the milder thing: it caps a stored due time
                       at now plus the interval, so that stamp waits one interval instead of running at once.) */
                    due = CollectorCadence.ClampDue(due, now, intervalSpan);
                    if (now < due)
                    {
                        continue;
                    }

                    /* #4636: advance on a fixed grid from the previous due time, not from this body's start, so a
                       late start is not carried into the next slot; a slot missed in a stall is skipped, not replayed.
                       #4732: and the skipped slots are counted, next to the slot that ran, so a fleet that cannot keep
                       its cadence shows up as a share of skipped slots instead of one Info line per collector. Only the
                       slots that came due while the sweep loop was running count (SkipCreditFloor): a host that slept, a
                       clock that stepped forward or a pause leaves this stamp hours old, and none of those slots was
                       skipped by a gate that was too narrow. A body that starts late because the gate was full, while the
                       loop keeps ticking, still counts them all. */
                    var seeded = new DateTime(SkipCreditFloor.ClampSeedStamp(ref server.SeedFinishedTicks, now), DateTimeKind.Utc);
                    var gridSkipped = _skipCreditFloor.Skipped(due, now, intervalSpan, seeded);
                    _fleetGateStats?.RecordSlot(gridSkipped);
                    server.CycleSkips.AddGrid(name, gridSkipped, due);
                    server.NextDue[name] = CollectorCadence.NextDue(due, now, intervalSpan);

                    /* #6186: a collector the server refused with the same answer run after run waits out its backoff instead
                       of writing a PERMISSIONS row every interval, and so does one whose statement times out run after run
                       (#8891), which would otherwise hold up the collectors after it in this pass for its whole timeout. The
                       slot is served like any other: counted above, with the
                       grid slots the loop stepped over, and the stamp moved on, because the fleet gate measures whether the
                       sweep loop keeps cadence and those slots are real whether or not this collector then runs. The backoff
                       only decides not to run it, so the first try after the wait is an ordinary slot, not a burst of missed
                       ones. The continue skips the whole run for this pass (the detached query_store and daily dispatches
                       below included), so no collection_log row is written. */
                    if (server.RefusedBackoff.IsBackedOff(name, now, intervalSpan))
                    {
                        _logger.LogDebug(
                            "  [{Server}] {Collector} not run this slot: it has been refused, or timed out, {Streak} times in a row, so it is tried less often until that changes (#6186, #8891)",
                            server.Config.DisplayName, name, server.RefusedBackoff.Streak(name));
                        continue;
                    }

                    /* #8361: query_store_hints on a server whose every Query Store database is a readable secondary. The collector's
                       statement skips such a database (readonly_reason & 8), so a run there reads the database list, collects
                       nothing and logs a success with zero rows every slot, which get_collection_health reads as a run that needs
                       a look. The slot is served like the backoff's above (counted, the stamp moved on) and the run is skipped, so
                       no collection_log row is written. The answer comes from three facts in the store: the
                       newest query_store_health capture, the stored replica role when that capture has no database Query Store is read
                       for, and the collector's own newest run, which is the only one left once the capture has aged out of
                       retention. It is asked again at every slot. A server that becomes a secondary stops at its next slot; one
                       stood down on its own run that stored no row runs again once that run is an hour old, so a promoted
                       forwarder is found within the hour.
                       A store that cannot answer runs the collector. get_collection_health lists the collector as not_collected
                       with the same sentence. */
                    if (string.Equals(name, QueryStoreHintsCollector.Instance.Name, StringComparison.Ordinal)
                        && await QueryStoreHintsStandsDownAsync(server, runtime, cancellationToken))
                    {
                        _logger.LogDebug(
                            "  [{Server}] {Collector} not run this slot: its last run found no database to capture, or every Query Store database on the server is a readable secondary, so there is nothing for it to read (#8361, #8541)",
                            server.Config.DisplayName, name);
                        continue;
                    }
                }

                /* #2700: query_store is split off this sequential body rather than awaited inline. Its
                   run time is bimodal — a heavy batch runs 100-230+ seconds against a ~5-35s mean, on its
                   own 5-minute cadence — and every OTHER due collector in this foreach (query_stats,
                   procedure_stats, wait_stats, all 1-minute cadence) would otherwise queue behind that one
                   await for the rest of the body's duration. Worse, this body IS the unit the outer launch
                   loop will not relaunch while it is still running (INV-2, "one body per server"), so a
                   single heavy query_store run stalled the server's ENTIRE collection for its duration, not
                   just query_store's own row — confirmed via get_collection_health's BODY_OVERRUN
                   diagnostic as the mechanism that pushed several servers' last_collection stale enough to
                   false-trip the fleet's 15-minute Offline threshold while every collector was otherwise
                   healthy (zero failures, a pure scheduling overrun). Fire-and-forget is safe here
                   specifically because RunOneAsync already gates query_store through the per-server
                   QueryStoreServerGate (#2165) — a still-in-flight previous tick skips rather than
                   overlapping — and query_store's own window is watermark-driven (#1960), so a detached run
                   that outlives this sweep resumes correctly from its own gate rather than dropping rows.
                   RunOneAsync's catch-all already contains every fault but cancellation, so
                   RunDetachedAsync exists only to keep a shutdown-time OperationCanceledException from
                   surfacing as an unobserved task exception. */
                /* #2717: plan_correction gets the identical treatment for the identical reason. Its own
                   SQL is already correctly seek-based (#2687) and averages ~1 second, but on a server
                   whose Query Store carries the same workload-class distinct-plan-population signature
                   already root-caused for query_store on multi-03/OMEGA, it can spike to 20+ seconds — the
                   same bimodal shape, just a smaller worst case. Detached the same way, through the
                   generic DetachedCollectorGate (#2717) rather than query_store's own gate, which has an
                   orthogonal second job (excluding the backfill loop) this collector does not share.
                   plan_correction's recommendation-set read is DMV-driven with no persisted watermark, but
                   sys.dm_db_tuning_recommendations is re-read whole on every successful pass regardless —
                   a skipped tick simply re-reads the same (or since-refreshed) live set next time, the
                   same "defers, does not drop" property #1960 gives query_store's watermark. */
                /* #2864 review: snapshot the peer mark HERE, at dispatch, and hand it to the run. Reading it
                   at completion is correct only for the sequential arm; a detached run finishes 100-230s
                   later, by which time the 15s sweep has reset and rebuilt the mark from unrelated ticks. */
                var peerMaxAtDispatchMs = PeerMaxOrNull(server);
                /* #3604: pg_wait_sampling is the third, and the reason is different in kind — see
                   IsPgWaitSamplingCollector: a deliberate 30 s sampling window, not a bimodal tail. */
                /* #4999: ONE test decides whether a collector leaves this pass, RunsDetached: the four above by
                   name and every daily collector by cadence. get_collection_health asks the same test to leave
                   those collectors out of its sweep-body roll-up, so the dispatch and the reading cannot
                   disagree about what runs in the body. */
                if (!RunsDetached(name, interval))
                {
                    var collectorStarted = Stopwatch.GetTimestamp();
                    var collectorOutcome = new RunOutcome();
                    await RunOneAsync(server, runner, name, peerMaxAtDispatchMs, cancellationToken, runTimeHandOff: handOff, runOutcome: collectorOutcome);
                    ApplyTransitionalRecapture(server, name, collectorOutcome.RecaptureEarly);
                    var collectorMs = (long)Stopwatch.GetElapsedTime(collectorStarted).TotalMilliseconds;
                    var measuredMs = collectorOutcome.SqlMs is { } readMs && collectorOutcome.StorageMs is { } writeMs ? readMs + writeMs : collectorMs;
                    if (heldLongest is null || measuredMs > heldLongest.Value.TotalMs)
                    {
                        heldLongest = new SlotHold(name, measuredMs, collectorOutcome.SqlMs, collectorOutcome.StorageMs);
                    }

                    if (collectorMs > bodySlowestMs)
                    {
                        bodySlowestMs = collectorMs;
                        bodySlowestName = name;
                    }
                }
                else if (IsDetachedByName(name))
                {
                    /* #4999: tracked like the daily runs below, so the shutdown drain waits for a run that is still
                       going. Dropped on the floor, as these three used to be, nothing held them once the pass that
                       dispatched them ended. */
                    TrackDetachedRun(RunDetachedAsync(server, runner, name, peerMaxAtDispatchMs, cancellationToken, runTimeHandOff: handOff));
                }
                /* #4938: and every DAILY collector, by cadence rather than by name. index_object_stats took 43
                   minutes across 72 databases in a field case, and awaited here that stalled the server's
                   1-minute collectors for the whole run: the earlier "amortised to nil" reading counted how often
                   it runs, not how long the body waits when it does. The three above stay on their own rules
                   (the by-name arm is asked first, so a daily override on one of them changes nothing). A daily
                   run goes through the same per-(server, collector) single-flight slot, taken in RunOneAsync, and
                   a fleet-wide cap on how many run at once; a run over the cap waits and is never dropped.
                   The pass gives its fleet permit back at once, as for the detached runs above. The interval is
                   the EFFECTIVE one resolved above, where an on-load collector's 0 is already its daily
                   recapture. Only this scheduled dispatch detaches: the at-connect run of an on-load collector
                   stays inline in TryConnectAsync, because it is a short config snapshot the first sweep and
                   the analysis read right after connecting, and it runs once per connect, outside any pass. */
                else
                {
                    TrackDetachedRun(RunDetachedAsync(server, runner, name, peerMaxAtDispatchMs, cancellationToken, detachedDaily: true, runTimeHandOff: handOff, dueUtc: due));
                }
            }

            /* #9192: this body held a fleet slot for its collectors, and a body still waiting for a slot names it when its wait
               was long. Recorded before the body ends, so it is in the ledger when the slot passes on. */
            if (heldLongest is { } held)
            {
                SlotHolds.Record(held);
            }

            /* #5735: the slots this server lost since its last row, written as one row by the body that noticed (at most one in
               DarlingCycleSkip.RowMinInterval), then this body's own length is kept for the next one's cause. */
            await FlushCycleSkipAsync(server, runtime, priorCauses, cancellationToken);
            /* #12189: the TLS certificate this PostgreSQL target presented at the handshakes made so far, for its expiry warning. */
            await RecordServerCertificateAsync(runtime, cancellationToken);
            server.LastBodyMs = (long)Stopwatch.GetElapsedTime(bodyStarted).TotalMilliseconds;
            server.LastBodySlowestName = bodySlowestName;
            server.LastBodySlowestMs = bodySlowestMs;
        }
        finally
        {
            server.CollectionGate.Release();
        }
    }

    /// <summary>
    /// #5735: writes the pending stepped-over slots as one <c>collection_cycle</c> row, or nothing when there are none, the last
    /// row is under <see cref="DarlingCycleSkip.RowMinInterval"/> old, or the server is retired. A failed write keeps the counts.
    /// </summary>
    internal async Task FlushCycleSkipAsync(ServerLoopState server, ServerRuntime runtime, CycleSkipCauses causes, CancellationToken cancellationToken)
    {
        var postgres = _postgres;
        var write = CycleSkipWriteOverride;
        if ((postgres is null && write is null) || server.Retired)
        {
            return;
        }

        var now = DateTime.UtcNow;
        var taken = server.CycleSkips.TryTake(now, DarlingCycleSkip.RowMinInterval);
        if (taken is null)
        {
            /* #8539: no row from this body (nothing is pending, or the last row is under RowMinInterval old). What it
               measured stays with any slots still pending, so the row that reports them can name it. */
            server.CycleSkips.NoteCauses(causes);
            return;
        }

        var report = DarlingCycleSkip.Build(taken, causes, now);
        if (report is null)
        {
            return;
        }

        var written = write is not null
            ? await write(report)
            : await DarlingObservability.LogCycleSkipAsync(postgres!, runtime, now, report, _logger, cancellationToken);
        if (written)
        {
            server.CycleSkips.Commit(taken, now);
        }
        else
        {
            /* The slots stay pending for the next body, and so does what this one measured. */
            server.CycleSkips.NoteCauses(causes);
        }
    }

    /// <summary>Test seam: stands in for the <c>collection_cycle</c> row write in <see cref="FlushCycleSkipAsync"/>, so a test
    /// reads the row a pass flushes without a store. Returns whether the row was written.</summary>
    internal Func<CycleSkipReport, Task<bool>>? CycleSkipWriteOverride { get; set; }

    /// <summary>
    /// The <c>snapshot_now</c> handler: runs EVERY enabled collector for one connected server now, bypassing the schedule, and
    /// reports collectors run and rows. Waits for <see cref="ServerLoopState.CollectionGate"/> (the main loop skips) so an
    /// operator snapshot is not dropped.
    /// </summary>
    internal async Task<CommandOutcome> RunSnapshotAsync(
        List<ServerLoopState> servers, DarlingCollectorRunner runner, int serverId, CancellationToken cancellationToken,
        IReadOnlyList<string>? collectors = null)
    {
        /* #5941: an optional collector list. Empty or absent = the run-all form (every ENABLED collector). A list is
           the per-collector form: only those collectors, each run even when disabled (its enabled state and its
           schedule are not touched; the override map is only read). Every name is checked against the catalog first,
           so a typo refuses the whole command and names the bad name instead of running part of it. */
        var requested = new List<string>();
        foreach (var raw in collectors ?? [])
        {
            var name = raw?.Trim() ?? string.Empty;
            if (!CollectorScheduleDefaults.All.ContainsKey(name))
            {
                return new CommandOutcome(false, "unknown collector",
                    JsonError($"unknown collector '{name}'. Use a name from the collector list."));
            }

            if (!requested.Contains(name, StringComparer.Ordinal))
            {
                requested.Add(name);
            }
        }

        /* #5941 fleet cap: the snapshot takes a permit from the same gate (width 4 by default) a scheduled pass takes, so
           clicks on several servers cannot run more collection than the sweeps do. The permit comes BEFORE the
           per-server collection gate; the scheduled pass holds a permit and only TRIES the collection gate, so the two
           cannot wait on each other. */
        var sweepGate = SweepGate;
        if (sweepGate is not null)
        {
            await sweepGate.WaitAsync(cancellationToken);
        }

        try
        {
            return await RunSnapshotUnderPermitAsync(servers, runner, serverId, requested, cancellationToken);
        }
        finally
        {
            sweepGate?.Release();
        }
    }

    private async Task<CommandOutcome> RunSnapshotUnderPermitAsync(
        List<ServerLoopState> servers, DarlingCollectorRunner runner, int serverId, List<string> requested,
        CancellationToken cancellationToken)
    {
        var explicitList = requested.Count > 0;

        ServerLoopState? server;
        lock (_serversLock)
        {
            server = servers.Find(s => s.Config.ServerId == serverId);
        }

        if (server is null)
        {
            return new CommandOutcome(false, "server not monitored", JsonError($"no monitored server with server_id {serverId}"));
        }

        if (server.Runtime is null)
        {
            return new CommandOutcome(false, "server not connected",
                JsonError($"server '{server.Config.DisplayName}' is not currently connected. Snapshot skipped"));
        }

        await server.CollectionGate.WaitAsync(cancellationToken);
        try
        {
            /* Runtime can be dropped by a concurrent connection failure between the check above and here;
               re-read under the gate. */
            var runtime = server.Runtime;
            if (runtime is null)
            {
                return new CommandOutcome(false, "server not connected",
                    JsonError($"server '{server.Config.DisplayName}' disconnected before the snapshot ran"));
            }

            var collectorsRun = 0;
            var totalRows = 0;
            var skippedDaily = new List<string>();
            var skippedOther = new List<(string Collector, string Reason)>();
            foreach (var name in explicitList ? requested : CollectorScheduleDefaults.All.Keys.ToList())
            {
                cancellationToken.ThrowIfCancellationRequested();

                /* Honor a disabled-by-override collector (mirrors the on-load/scheduled gates); run every
                   enabled one NOW regardless of frequency or NextDue — that is what "snapshot" means. A collector the
                   operator NAMED is run even when disabled (#5941): that is an explicit choice, and nothing is written
                   to the override map. */
                var effective = StoreConfigProvider.ResolveSchedule(name, runtime.ServerId, _scheduleOverrides);
                if (!effective.Enabled && !explicitList)
                {
                    continue;
                }

                /* The THIRD dispatch loop, and it got neither engine gate in the first round: an operator
                   snapshot against a PostgreSQL target dispatched every SQL Server collector, whose
                   AppliesTo early-return yields zero rows and lands a burst of fake SUCCESS in
                   collection_log — the phantom-success class the other two loops (on-load, scheduled
                   sweep) were gated against. Same predicate, and since #2579 the same every-engine scoping:
                   an operator-triggered snapshot against an RDS target would otherwise land its own burst of
                   fake successes for the msdb-gated collectors. */
                if (!CollectorCatalog.EngineMatches(name, runtime.Target)
                    || !CollectorCatalog.AppliesTo(name, runtime.Target))
                {
                    /* The run-all form leaves these out without a word (a PostgreSQL target has dozens of them); a
                       collector the operator named is reported, with the reason (#5941). */
                    if (explicitList)
                    {
                        skippedOther.Add((name, "it does not apply to this server's engine"));
                    }

                    continue;
                }

                /* #4999: a daily collector's scheduled run is detached and holds its (server, collector) slot until it
                   ends, which can be hours (it may still be waiting for one of the fleet's permits). An operator
                   snapshot of the same collector would run it a second time beside that run, so the snapshot takes
                   the same slot: held means the scheduled run is still going, and the snapshot leaves that
                   collector out and says so. Free means the snapshot runs it inline, as before, holds the slot for
                   that run only, and gives it back after, so a snapshot that is over never makes the next scheduled
                   run skip. The collectors detached by name take their own slot inside RunOneAsync. */
                var snapshotSlot = TryTakeInlineDailySlot(runtime.ServerId, name, effective);
                if (snapshotSlot is null)
                {
                    skippedDaily.Add(name);
                    _logger.LogInformation(
                        "  [{Server}] snapshot_now skipped {Collector}: its scheduled daily run is still going (#4999)",
                        server.Config.DisplayName, name);
                    continue;
                }

                /* null for the same reason as the on-load loop: an operator snapshot is not a body. */
                using (snapshotSlot)
                {
                    /* #7643: a collector that tells a run the operator asked for from the sweep (the schema pass reads every database in full) sees it here. */
                    using (DarlingSnapshotScope.Enter())
                    {
                        totalRows += await RunOneAsync(server, runner, name, peerMaxAtDispatchMs: null, cancellationToken);
                    }
                }

                collectorsRun++;
            }

            _logger.LogInformation("[{Server}] snapshot_now ran {Collectors} collector(s), {Rows} row(s)",
                server.Config.DisplayName, collectorsRun, totalRows);
            var json = JsonSerializer.Serialize(new
            {
                success = true,
                server = server.Config.DisplayName,
                collectorsRun,
                rows = totalRows,
                /* #4999: the collectors the snapshot left out because their scheduled daily run is still going. */
                skipped = skippedDaily.Select(collector => new
                {
                    collector,
                    reason = "its scheduled daily run is still going",
                }).Concat(skippedOther.Select(o => new { collector = o.Collector, reason = o.Reason })).ToList(),
            });
            var skippedCount = skippedDaily.Count + skippedOther.Count;
            return new CommandOutcome(
                true,
                skippedCount == 0
                    ? "snapshot complete"
                    : $"snapshot complete; {CountText.Plural(skippedCount, "collector")} skipped",
                json);
        }
        finally
        {
            server.CollectionGate.Release();
        }
    }

    /// <summary>The <c>query_stats</c> resolver for the actual-plan command: server_id + query_hash + database_name to the latest
    /// captured text and estimated plan from the service's own store, so no SQL text rides on the command payload. Isolation
    /// level is NULL (query_stats does not capture it). Public so a test can pin its shape ($1 server_id, $2 query_hash, $3 database_name).</summary>
    public const string ResolveStoredQueryForActualPlanSql = ActualPlanStoredQuery.QueryStatsResolveSql; /* #5639: the viewer reads its prompt text with this same constant */

    /// <summary>The <c>query_store_stats</c> resolver: server_id + database_name + query_id to the captured text and stored plan.
    /// $1 server_id, $2 database_name, $3 query_id. Isolation is NULL.
    /// <para>
    /// The plan-presence tiebreak leads the sort (#1556): the plan XML is stored on one runtime-stats interval per plan_id per
    /// cycle, so <c>collection_time DESC</c> alone could land on a newer interval with a NULL plan.
    /// </para></summary>
    /* #2150: the text now comes from collect.query_store_text and only FALLS BACK to the fact row's own
       column, which is where it lived before the cutover — pre-cutover rows keep working unchanged, and
       post-cutover rows (NULL inline) resolve from the side table. The lookup is keyed on exactly the
       identifier this resolver already has, and all three keys are the statement's own parameters, so it
       is an uncorrelated scalar subquery: resolved once, then named once by the derived table so the
       IS NOT NULL filter can test the RESOLVED text rather than the raw column. Testing the raw column
       is the trap — it would exclude every post-cutover row, the whole set this change exists to serve. */
    public static readonly string ResolveStoredQueryStoreForActualPlanSql = $@"
SELECT r.query_text,
       CASE WHEN m.plan_id IS NULL THEN r.query_plan_text ELSE d.query_plan_xml END AS query_plan_text,
       NULL::text AS transaction_isolation_level,
       d.query_plan_gz
FROM
(
    SELECT
        COALESCE
        (
            (
                SELECT x.query_sql_text
                FROM query_store_text AS x
                WHERE x.server_id = $1
                AND   x.database_name = $2
                AND   x.query_id = $3
            ),
            s.query_text
        ) AS query_text,
        s.query_plan_text,
        s.plan_id,
        s.collection_time
    FROM query_store_stats AS s
    WHERE s.server_id = $1
    AND   s.database_name = $2
    AND   s.query_id = $3
) AS r
/* #5257: since #2210 the plan lives once in query_plan_dim, reached through collect.query_store_plan_map on
   its primary key (server_id, database_name, plan_id) — the fact row's own column is a NULL placeholder. The
   inline column answers ONLY for a plan_id the map has no row for (a pre-cutover plan): a map row with no
   content behind it (a NULL-digest marker, or a digest whose dimension row is gone) is an absent plan, and
   the inline column is not asked for it. */
LEFT JOIN collect.query_store_plan_map AS m
  ON  m.server_id = $1
  AND m.database_name = $2
  AND m.plan_id = r.plan_id
{PayloadDimensions.RoutedPlanContentLateral("ds", "m.digest", "d")}
WHERE r.query_text IS NOT NULL
ORDER BY ((m.plan_id IS NULL AND r.query_plan_text IS NOT NULL) OR d.query_plan_xml IS NOT NULL OR d.query_plan_gz IS NOT NULL) DESC, r.collection_time DESC
LIMIT 1";

    /// <summary>The <c>query_snapshots</c> resolver: server_id + collection_time + session_id + request_id (+ database_name, matched
    /// like the other two resolvers, a row with no database matching a request with none) to the request's text, plan (live
    /// preferred) and isolation level, and whether the matching rows hold more than one text (#13498). $1 server_id,
    /// $2 collection_time, $3 session_id, $4 database_name, $5 request_id (NULL matches every request of the session).</summary>
    public const string ResolveStoredSnapshotForActualPlanSql = @"
SELECT query_text, COALESCE(live_query_plan, query_plan), transaction_isolation_level, NULL::bytea AS query_plan_gz,
       min(query_text) OVER () <> max(query_text) OVER () AS several_texts
FROM query_snapshots
WHERE server_id = $1
AND   collection_time = $2
AND   session_id = $3
AND   database_name IS NOT DISTINCT FROM $4
AND   ($5 IS NULL OR COALESCE(request_id, 0) = $5)
AND   query_text IS NOT NULL
ORDER BY collection_time DESC
LIMIT 1";

    /// <summary>The command timeout (seconds) for the actual-plan re-execution. Bounded so a runaway query
    /// cannot pin the single-threaded command loop or outlive the stale-command reaper; comfortably under the
    /// viewer's 3-minute poll budget so the viewer sees a real "timed out" outcome rather than a poll miss.</summary>
    public const int ActualPlanCaptureTimeoutSeconds = 120;

    /// <summary>
    /// The <c>execute_actual_plan</c> handler: RE-EXECUTES a stored query with SET STATISTICS XML ON. This WRITES to the target (DML is
    /// re-applied), so the viewer gates it behind informed consent. The payload is an identifier only (<see cref="ActualPlanRequest"/>):
    /// text and estimated plan come from the service's own store (<see cref="ResolveStoredQueryForActualPlanSql"/>), so a command writer
    /// cannot smuggle SQL onto a target. The monitoring login has no SELECT on user tables, so a permission failure or timeout is an
    /// outcome, not a raw SQL exception.
    /// </summary>
    private async Task<CommandOutcome> RunExecuteActualPlanAsync(
        List<ServerLoopState> servers, int serverId, ActualPlanRequest request, CancellationToken cancellationToken)
    {
        /* #5639: a query_stats request is refused BEFORE any work unless it carries the digest of the text the
           operator confirmed and a hash that names a particular query. */
        var refusedBeforeResolve = RefuseActualPlanRequest(request);
        if (refusedBeforeResolve is not null)
        {
            return new CommandOutcome(false, "request refused", JsonError(refusedBeforeResolve));
        }

        /* Resolve the connection under the lock (the command loop reconciles the list concurrently). Capture the
           immutable connection string + Azure flag as locals — never hold the runtime across the execute. */
        bool serverExists;
        string? connectionString;
        bool isAzureSqlDb;
        string displayName;
        lock (_serversLock)
        {
            var server = servers.Find(s => s.Config.ServerId == serverId);
            serverExists = server is not null;
            connectionString = server?.Runtime?.ConnectionString;
            isAzureSqlDb = server?.Runtime?.Target.IsAzureSqlDb ?? false;
            displayName = server?.Config.DisplayName ?? serverId.ToString(CultureInfo.InvariantCulture);
        }

        if (!serverExists)
        {
            return new CommandOutcome(false, "server not monitored", JsonError($"no monitored server with server_id {serverId}"));
        }

        if (string.IsNullOrEmpty(connectionString))
        {
            return new CommandOutcome(false, "server not connected",
                JsonError($"server '{displayName}' is not currently connected. The actual plan can only be captured from a connected server"));
        }

        if (_postgres is null)
        {
            return new CommandOutcome(false, "store unavailable", JsonError("the Postgres store is not available to resolve the query text"));
        }

        /* Resolve the query text + estimated plan + isolation level from the store BY THE IDENTIFIER (the
           collector's own capture) — the identifier-only contract: the payload named a stored row; the service
           supplies the text. The SQL + bound parameters are chosen by the identifier kind (query_stats /
           query_store_stats / query_snapshots). */
        StoredActualPlanText? stored;
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.ActualPlanLookup, cancellationToken);
            stored = await ReadStoredActualPlanTextAsync(connection, serverId, request, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return new CommandOutcome(false, "store error",
                JsonError($"could not resolve the stored query text for the actual-plan request: {ex.Message}"));
        }

        if (stored?.Refusal is not null)
        {
            _logger.LogInformation("[{Server}] execute_actual_plan: the request matches more than one stored statement; nothing was run", displayName);
            return new CommandOutcome(false, "request refused", JsonError(stored.Refusal));
        }

        var queryText = stored?.QueryText;
        if (stored is null || string.IsNullOrWhiteSpace(queryText))
        {
            return new CommandOutcome(false, "no stored query",
                JsonError($"no stored query text was found for this {DescribeActualPlanIdentifier(request)} on '{displayName}'. The actual plan is captured by re-executing the stored query text, which is not available"));
        }

        /* #5639: the store picks the latest text for a hash + database, which can differ from the text the
           operator confirmed in the viewer prompt. Run it only when it is the confirmed text. */
        var refusedChangedText = RefuseChangedActualPlanText(request, queryText);
        if (refusedChangedText is not null)
        {
            _logger.LogInformation("[{Server}] execute_actual_plan: the stored query text no longer matches the confirmed text; nothing was run", displayName);
            return new CommandOutcome(false, "stored query changed", JsonError(refusedChangedText));
        }

        /* RE-EXECUTE via the SHARED executor (SET STATISTICS XML ON), as the server's stored credential. */
        try
        {
            var planXml = await ActualPlanExecutor.ExecuteForActualPlanAsync(
                connectionString,
                request.DatabaseName ?? "",
                queryText,
                stored.EstimatedPlanXml,
                isolationLevel: stored.IsolationLevel,
                isAzureSqlDb: isAzureSqlDb,
                timeoutSeconds: ActualPlanCaptureTimeoutSeconds,
                cancellationToken,
                productName: "SQL Server Performance Monitor Darling");

            if (string.IsNullOrEmpty(planXml))
            {
                _logger.LogInformation("[{Server}] execute_actual_plan: the query ran but no plan was captured", displayName);
                return new CommandOutcome(true, "no plan captured",
                    JsonSerializer.Serialize(new { success = true, planXml = (string?)null }));
            }

            _logger.LogInformation("[{Server}] execute_actual_plan captured a {Length}-char actual plan", displayName, planXml.Length);
            return PlanResultOutcome("actual plan captured", planXml);
        }
        catch (OperationCanceledException)
        {
            /* Service shutdown mid-execute — let the poller's catch stop the loop cleanly. */
            throw;
        }
        catch (SqlException ex) when (ex.Number == -2)
        {
            return new CommandOutcome(false, "timed out",
                JsonError($"the query did not finish within the {ActualPlanCaptureTimeoutSeconds}s actual-plan capture budget on '{displayName}' and was cancelled"));
        }
        catch (SqlException ex) when (IsPermissionError(ex))
        {
            return new CommandOutcome(false, "permission denied",
                JsonError($"the monitoring login for '{displayName}' lacks permission to execute this query. The least-privilege monitoring login has VIEW SERVER STATE for DMV reads but no SELECT/DML on the queried objects, so the actual plan cannot be captured. (SQL error {ex.Number}: {ex.Message})"));
        }
        catch (SqlException ex)
        {
            return new CommandOutcome(false, "sql error",
                JsonError($"executing the query on '{displayName}' to capture the actual plan failed (SQL error {ex.Number}): {ex.Message}"));
        }
        catch (Exception ex)
        {
            return new CommandOutcome(false, "error",
                JsonError($"executing the query on '{displayName}' to capture the actual plan failed: {ex.Message}"));
        }
    }

    /// <summary>The stored row an actual-plan request resolves to. <see cref="Refusal"/> is set when the request does not
    /// single out one stored statement, and nothing may run then.</summary>
    internal sealed record StoredActualPlanText(string? QueryText, string? EstimatedPlanXml, string? IsolationLevel, string? Refusal);

    /// <summary>Reads the stored text, estimated plan and isolation level the request names, or null when no row matches.</summary>
    internal static async Task<StoredActualPlanText?> ReadStoredActualPlanTextAsync(
        NpgsqlConnection connection, int serverId, ActualPlanRequest request, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(ResolveActualPlanSql(request.Source), connection);
        command.CommandTimeout = ServiceCommandDeadlines.ActualPlanResolveSeconds;
        BindActualPlanResolveParameters(command, serverId, request);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        /* #2069: query_stats plans written since V54 ride as gzip bytes (column 3) with the text column NULL; the
           other two resolvers bind NULL::bytea there, so text-else-gz is the one rule for all three source kinds. */
        return new StoredActualPlanText(
            reader.IsDBNull(0) ? null : reader.GetString(0),
            PayloadDimensions.ResolveContent(
                reader.IsDBNull(1) ? null : reader.GetString(1),
                reader.IsDBNull(3) ? null : reader.GetFieldValue<byte[]>(3)),
            reader.IsDBNull(2) ? null : reader.GetString(2),
            request.Source == ActualPlanSource.QuerySnapshot && reader.GetBoolean(4)
                ? "This session ran more than one statement in that snapshot, and the request does not say which one you confirmed. "
                    + "Nothing was run. Update the viewer to the same version as the service and try again."
                : null);
    }

    /// <summary>Picks the store-resolution SQL for the actual-plan request's identifier kind.</summary>
    private static string ResolveActualPlanSql(ActualPlanSource source) => source switch
    {
        ActualPlanSource.QueryStats => ResolveStoredQueryForActualPlanSql,
        ActualPlanSource.QueryStore => ResolveStoredQueryStoreForActualPlanSql,
        ActualPlanSource.QuerySnapshot => ResolveStoredSnapshotForActualPlanSql,
        _ => throw new InvalidOperationException($"no store resolver for actual-plan source {source}"),
    };

    /// <summary>
    /// #5639: the checks a <c>query_stats</c> actual-plan request must pass before the store is read. Returns the refusal
    /// message, or null. The request needs the digest of the text the operator confirmed (older viewers without it are refused)
    /// and a hash naming one query (an empty or all-zero hash would let the lookup pick any statement). A Query Store request names one
    /// statement. A snapshot request is checked against the rows it matches (<see cref="ReadStoredActualPlanTextAsync"/>).
    /// </summary>
    internal static string? RefuseActualPlanRequest(ActualPlanRequest request)
    {
        if (request.Source != ActualPlanSource.QueryStats)
        {
            return null;
        }

        if (!QueryModificationDetector.IsUsableQueryHash(request.QueryHash))
        {
            return "This row has no usable query hash (it is empty or all zeros), so the stored text cannot be tied to "
                + "the statement you confirmed. Nothing was run.";
        }

        if (string.IsNullOrWhiteSpace(request.ConfirmedSha256))
        {
            return "This request did not include the digest of the query text you confirmed, so nothing was run. "
                + "Update the viewer to the same version as the service and try again.";
        }

        return null;
    }

    /// <summary>
    /// #5639: compares the confirmed text's digest with the digest of the resolved text. Returns the refusal on a mismatch, or
    /// null when they match. A Query Store request carries no digest and is not compared. A snapshot request without one comes from
    /// an older viewer, and the store read refuses it when it matches more than one statement (#13498).
    /// </summary>
    internal static string? RefuseChangedActualPlanText(ActualPlanRequest request, string resolvedQueryText)
    {
        if (request.Source == ActualPlanSource.QueryStore
            || (request.Source == ActualPlanSource.QuerySnapshot && request.ConfirmedSha256 is null))
        {
            return null;
        }

        return QueryTextDigest.Matches(request.ConfirmedSha256, resolvedQueryText)
            ? null
            : "The stored query text changed after you confirmed. Nothing was run. Reopen the plan and confirm again.";
    }

    /// <summary>Binds the store-resolution parameters ($1 server_id, then the identifier's $2/$3) for the request's
    /// identifier kind (a snapshot also binds $4, the database name, and $5, the request id). The snapshot's collection_time binds as a
    /// naive-UTC timestamp (Unspecified), matching how the collector stores it.</summary>
    internal static void BindActualPlanResolveParameters(NpgsqlCommand command, int serverId, ActualPlanRequest request)
    {
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        switch (request.Source)
        {
            case ActualPlanSource.QueryStats:
                command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = request.QueryHash! });
                command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = request.DatabaseName ?? "" });
                break;
            case ActualPlanSource.QueryStore:
                command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = request.DatabaseName ?? "" });
                command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = request.QueryId!.Value });
                break;
            case ActualPlanSource.QuerySnapshot:
                command.Parameters.Add(new NpgsqlParameter<DateTime>
                {
                    TypedValue = DateTime.SpecifyKind(request.SnapshotCollectionTime!.Value, DateTimeKind.Unspecified),
                });
                command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = request.SnapshotSessionId!.Value });
                // $4 is nullable text: a stored row with no database matches a request with none (IS NOT DISTINCT FROM).
                command.Parameters.Add(new NpgsqlParameter
                {
                    NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text,
                    Value = request.DatabaseName is null ? DBNull.Value : request.DatabaseName,
                });
                command.Parameters.Add(new NpgsqlParameter
                {
                    NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer,
                    Value = request.SnapshotRequestId is int requestId ? requestId : DBNull.Value,
                });
                break;
            default:
                throw new InvalidOperationException($"no store resolver for actual-plan source {request.Source}");
        }
    }

    /// <summary>A human description of the request's identifier for the "no stored query" message.</summary>
    private static string DescribeActualPlanIdentifier(ActualPlanRequest request) => request.Source switch
    {
        ActualPlanSource.QueryStats => $"query (query_hash {request.QueryHash})",
        ActualPlanSource.QueryStore => $"Query Store query (query_id {request.QueryId})",
        ActualPlanSource.QuerySnapshot => $"query snapshot (session {request.SnapshotSessionId})",
        _ => "row",
    };

    private delegate Task<CollectorRunResult> DispatchEntry(DarlingCollectorRunner runner, ServerRuntime server, CancellationToken cancellationToken);

    /// <summary>Test hook: the collector names the worker can dispatch (pinned against the catalog).</summary>
    internal static IReadOnlyCollection<string> DispatchedCollectorNames => s_dispatch.Keys.ToArray();

    /// <summary>One collector's dispatch entry, so a test can check which route a target takes.</summary>
    internal static Task<CollectorRunResult> DispatchForTests(string collectorName, DarlingCollectorRunner runner, ServerRuntime server, CancellationToken cancellationToken)
        => s_dispatch[collectorName](runner, server, cancellationToken);

    /// <summary>
    /// Collector-name dispatch, the Darling twin of Lite's RunCollectorAsync switch, with Lite's forwarder tolerances: the XE
    /// readers treat a missing session as zero rows. trace_flags has none (#5633): a failed DBCC TRACESTATUS is a PERMISSIONS or
    /// ERROR run, because a SUCCESS run with 0 rows reads as "no flag is enabled".
    /// </summary>
    private static readonly IReadOnlyDictionary<string, DispatchEntry> s_dispatch = new Dictionary<string, DispatchEntry>(StringComparer.OrdinalIgnoreCase)
    {
        ["wait_stats"] = (r, s, ct) => r.RunAsync(WaitStatsCollector.Instance, s, ct),
        ["latch_stats"] = (r, s, ct) => r.RunAsync(LatchStatsCollector.Instance, s, ct),
        ["spinlock_stats"] = (r, s, ct) => r.RunAsync(SpinlockStatsCollector.Instance, s, ct),
        ["cpu_scheduler_stats"] = (r, s, ct) => r.RunAsync(CpuSchedulerStatsCollector.Instance, s, ct),
        ["plan_cache_stats"] = (r, s, ct) => r.RunAsync(PlanCacheStatsCollector.Instance, s, ct),
        ["tempdb_stats"] = (r, s, ct) => r.RunAsync(TempDbStatsCollector.Instance, s, ct),
        ["memory_grant_stats"] = (r, s, ct) => r.RunAsync(MemoryGrantsCollector.Instance, s, ct),
        ["cpu_utilization"] = (r, s, ct) => r.RunAsync(CpuUtilizationCollector.Instance, s, ct),
        ["memory_stats"] = (r, s, ct) => r.RunAsync(MemoryStatsCollector.Instance, s, ct),
        ["memory_clerks"] = (r, s, ct) => r.RunAsync(MemoryClerksCollector.Instance, s, ct),
        ["memory_pressure_events"] = (r, s, ct) => r.RunAsync(MemoryPressureEventsCollector.Instance, s, ct),
        ["file_io_stats"] = (r, s, ct) => r.RunAsync(FileIoStatsCollector.Instance, s, ct),
        ["server_properties"] = (r, s, ct) => r.RunAsync(ServerPropertiesCollector.Instance, s, ct),
        ["server_config"] = (r, s, ct) => r.RunAsync(ServerConfigCollector.Instance, s, ct),
        ["database_config"] = (r, s, ct) => r.RunAsync(DatabaseConfigCollector.Instance, s, ct),
        ["database_states"] = (r, s, ct) => r.RunAsync(DatabaseStateCollector.Instance, s, ct),
        ["trace_flags"] = (r, s, ct) => r.RunAsync(TraceFlagsCollector.Instance, s, ct),
        ["database_scoped_config"] = (r, s, ct) => r.RunAsync(DatabaseScopedConfigCollector.Instance, s, ct),
        ["query_store_health"] = (r, s, ct) => r.RunAsync(QueryStoreHealthCollector.Instance, s, ct),
        ["session_stats"] = (r, s, ct) => r.RunAsync(SessionStatsCollector.Instance, s, ct),
        ["session_summary_stats"] = (r, s, ct) => r.RunAsync(SessionSummaryStatsCollector.Instance, s, ct),
        ["waiting_tasks"] = (r, s, ct) => r.RunAsync(WaitingTasksCollector.Instance, s, ct),
        ["procedure_stats"] = (r, s, ct) => r.RunAsync(ProcedureStatsCollector.Instance, s, ct),
        ["running_jobs"] = (r, s, ct) => r.RunAsync(RunningJobsCollector.Instance, s, ct),
        ["perfmon_stats"] = (r, s, ct) => r.RunAsync(PerfmonStatsCollector.Instance, s, ct),
        ["dmv_blocking_snapshot"] = (r, s, ct) => r.RunAsync(DmvBlockingSnapshotCollector.Instance, s, ct),
        ["database_size_stats"] = (r, s, ct) => r.RunAsync(DatabaseSizeStatsCollector.Instance, s, ct),
        ["fixed_drive_stats"] = (r, s, ct) => r.RunAsync(FixedDriveStatsCollector.Instance, s, ct),
        ["agent_permission_snapshots"] = (r, s, ct) => r.RunAsync(AgentPermissionSnapshotsCollector.Instance, s, ct),
        ["agent_activity"] = (r, s, ct) => r.RunAsync(AgentActivityCollector.Instance, s, ct),
        ["index_object_stats"] = (r, s, ct) => r.RunAsync(IndexObjectStatsCollector.Instance, s, ct),
        ["query_stats"] = (r, s, ct) => r.RunAsync(QueryStatsCollector.Instance, s, ct),
        ["query_snapshots"] = (r, s, ct) => r.RunAsync(QuerySnapshotsCollector.Instance, s, ct),
        ["query_store"] = (r, s, ct) => r.RunAsync(QueryStoreCollector.Instance, s, ct),
        ["deadlocks"] = (r, s, ct) => RunXeTolerantAsync(DeadlocksCollector.Instance, r, s, ct),
        ["blocked_process_report"] = (r, s, ct) => RunXeTolerantAsync(BlockedProcessReportCollector.Instance, r, s, ct),
        ["attention"] = (r, s, ct) => RunXeTolerantAsync(AttentionCollector.Instance, r, s, ct),
        ["long_query_completions"] = (r, s, ct) => RunXeTolerantAsync(LongQueryCompletionsCollector.Instance, r, s, ct),
        ["system_health_events"] = (r, s, ct) => r.RunAsync(SystemHealthEventsCollector.Instance, s, ct),
        ["default_trace_events"] = (r, s, ct) => r.RunAsync(DefaultTraceEventsCollector.Instance, s, ct),
        ["job_history"] = (r, s, ct) => r.RunAsync(JobHistoryCollector.Instance, s, ct),
        ["agent_status"] = (r, s, ct) => r.RunAsync(AgentStatusCollector.Instance, s, ct),
        ["ag_replica_states"] = (r, s, ct) => r.RunAsync(AgReplicaStatesCollector.Instance, s, ct),
        ["ag_database_replica_states"] = (r, s, ct) => r.RunAsync(AgDatabaseReplicaStatesCollector.Instance, s, ct),
        ["dag_link_states"] = (r, s, ct) => r.RunAsync(DagLinkStatesCollector.Instance, s, ct),
        ["dag_link_db_states"] = (r, s, ct) => r.RunAsync(DagLinkDatabaseStatesCollector.Instance, s, ct),
        ["plan_correction"] = (r, s, ct) => r.RunAsync(PlanCorrectionCollector.Instance, s, ct),
        ["query_store_forced_plans"] = (r, s, ct) => r.RunAsync(QueryStoreForcedPlansCollector.Instance, s, ct),
        ["query_store_hints"] = (r, s, ct) => r.RunAsync(QueryStoreHintsCollector.Instance, s, ct),
        ["identity_capacity"] = (r, s, ct) => r.RunAsync(IdentityCapacityCollector.Instance, s, ct),
        ["object_inventory"] = (r, s, ct) => r.RunAsync(ObjectInventoryCollector.Instance, s, ct),
        ["object_dependencies"] = (r, s, ct) => r.RunAsync(ObjectDependenciesCollector.Instance, s, ct),
        /* #7643: the schema pass has its own run (events, probe, per-database catalog reads, versioned store), not the one-query path. */
        ["schema_objects"] = (r, s, ct) => DarlingSchemaCapture.RunAsync(r, s, ct),
        ["pg_schema_changes"] = (r, s, ct) => DarlingPgSchemaCapture.RunAsync(r, s, ct),
        ["pg_security_checks"] = (r, s, ct) => r.RunAsync(PgSecurityChecksCollector.Instance, s, ct),
        /* #8798: the column selectivity run has its own body, not the one-query path. */
        ["column_stats"] = (r, s, ct) => DarlingColumnStatsCapture.RunAsync(r, s, ct),
        ["agent_alerts"] = (r, s, ct) => r.RunAsync(AgentAlertsCollector.Instance, s, ct),
        ["database_protection"] = (r, s, ct) => r.RunAsync(DatabaseProtectionCollector.Instance, s, ct),
        ["pvs_stats"] = (r, s, ct) => r.RunAsync(PvsStatsCollector.Instance, s, ct),
        ["resource_governor_stats"] = (r, s, ct) => r.RunAsync(ResourceGovernorStatsCollector.Instance, s, ct),
        ["ssrs_execution_log"] = (r, s, ct) => r.RunAsync(SsrsExecutionLogCollector.Instance, s, ct),
        /* PostgreSQL. Dispatch is by name and engine-agnostic; the engine gate upstream in
           RunDueCollectorsAsync means this lambda is only ever reached for a Postgres target. */
        ["pg_wait_stats"] = (r, s, ct) => r.RunAsync(PgWaitStatsCollector.Instance, s, ct),
        ["pg_statement_stats"] = (r, s, ct) => r.RunAsync(PgStatementStatsCollector.Instance, s, ct),
        ["pg_wraparound_stats"] = (r, s, ct) => r.RunAsync(PgWraparoundStatsCollector.Instance, s, ct),
        ["pg_server_config"] = (r, s, ct) => r.RunAsync(PgServerConfigCollector.Instance, s, ct),
        /* TWO TRANSPORTS, one table, same reason as pg_plan_capture below: self-hosted reads the server
           log with pg_read_file; Aurora and RDS have no filesystem and pg_read_server_files is not
           grantable, so those go through the AWS log API instead. This branch was the missing half — the
           collector's own AppliesTo returns true for every target on the assumption the route is "chosen
           at dispatch", but before this there was no dispatch branch, so every Aurora target fell through
           to the pg_read_file route and failed PERMISSIONS 100% of the time (no grant fixes a filesystem
           that is not there). */
        ["pg_deadlocks"] = (r, s, ct) =>
            s.Target.IsAurora || s.Target.IsAwsRds
                ? r.IngestRdsDeadlocksAsync(s, ct)
                : s.Target.IsGooglePostgres
                ? r.IngestGoogleDeadlocksAsync(s, ct)
                : s.Target.IsAzurePostgres
                ? r.IngestAzureDeadlocksAsync(s, ct)
                : r.RunAsync(PgDeadlocksCollector.Instance, s, ct),
        /* TWO TRANSPORTS, one table, the third time (#3601): the classified log-event pipeline reads the
           same server log by the same two roads as its two siblings above and below, and the classifier
           both roads feed is one instance, so the rows are the same whichever road the text took. */
        ["pg_log_events"] = (r, s, ct) =>
            s.Target.IsAurora || s.Target.IsAwsRds
                ? r.IngestRdsLogEventsAsync(s, ct)
                : s.Target.IsGooglePostgres
                ? r.IngestGoogleLogEventsAsync(s, ct)
                : s.Target.IsAzurePostgres
                ? r.IngestAzureLogEventsAsync(s, ct)
                : r.RunAsync(PgLogEventsCollector.Instance, s, ct),
        ["pg_xmin_horizon"] = (r, s, ct) => r.RunAsync(PgXminHorizonCollector.Instance, s, ct),
        ["pg_replication_slots"] = (r, s, ct) => r.RunAsync(PgReplicationSlotsCollector.Instance, s, ct),
        ["pg_autovacuum_stats"] = (r, s, ct) => r.RunAsync(PgAutovacuumStatsCollector.Instance, s, ct),
        ["pg_io_stats"] = (r, s, ct) => r.RunAsync(PgIoStatsCollector.Instance, s, ct),
        ["pg_blocking"] = (r, s, ct) => r.RunAsync(PgBlockingCollector.Instance, s, ct),
        ["pg_database_stats"] = (r, s, ct) => r.RunAsync(PgDatabaseStatsCollector.Instance, s, ct),
        ["pg_index_usage_stats"] = (r, s, ct) => r.RunAsync(PgIndexUsageStatsCollector.Instance, s, ct),
        ["pg_table_bloat_stats"] = (r, s, ct) => r.RunAsync(PgTableBloatStatsCollector.Instance, s, ct),
        ["pg_session_states"] = (r, s, ct) => r.RunAsync(PgSessionStatesCollector.Instance, s, ct),
        ["pg_plan_capture_readiness"] = (r, s, ct) => r.RunAsync(PgPlanCaptureReadinessCollector.Instance, s, ct),
        ["pg_write_stats"] = (r, s, ct) => r.RunAsync(PgWriteStatsCollector.Instance, s, ct),
        ["pg_extension_availability"] = (r, s, ct) => r.RunAsync(PgExtensionAvailabilityCollector.Instance, s, ct),
        ["pg_lock_stats"] = (r, s, ct) => r.RunAsync(PgLockStatsCollector.Instance, s, ct),
        ["pg_connection_stats"] = (r, s, ct) => r.RunAsync(PgConnectionStatsCollector.Instance, s, ct),
        ["pg_wait_sampling"] = (r, s, ct) => r.RunAsync(PgWaitSamplingCollector.Instance, s, ct),
        ["pg_kernel_stats"] = (r, s, ct) => r.RunAsync(PgKernelStatsCollector.Instance, s, ct),
        ["pg_predicate_stats"] = (r, s, ct) => r.RunAsync(PgPredicateStatsCollector.Instance, s, ct),
        /* TWO TRANSPORTS, one table. Self-hosted reads the server log with pg_read_file; Aurora and RDS
           have no filesystem and pg_read_server_files is not grantable, so those go through the AWS log
           API instead (#2538). The collector's own AppliesTo excludes managed targets, so without this
           branch they would simply never capture a plan - and would look like they had nothing to say
           rather than like they were on a different road. */
        ["pg_plan_capture"] = (r, s, ct) =>
            r.RunPlanCaptureWithEstimatedPlansAsync(
                s,
                () => s.Target.IsAurora || s.Target.IsAwsRds
                    ? r.IngestRdsPlansAsync(s, ct)
                    : s.Target.IsGooglePostgres
                    ? r.IngestGooglePlansAsync(s, ct)
                    : s.Target.IsAzurePostgres
                    ? r.IngestAzurePlansAsync(s, ct)
                    : r.RunAsync(PgPlanCaptureCollector.Instance, s, ct),
                ct),
        ["pg_column_stats"] = (r, s, ct) => r.RunAsync(PgColumnStatsCollector.Instance, s, ct),
        ["pg_replication_stats"] = (r, s, ct) => r.RunAsync(PgReplicationStatsCollector.Instance, s, ct),
        ["pg_standby_stats"] = (r, s, ct) => r.RunAsync(PgStandbyStatsCollector.Instance, s, ct),
        ["pg_slru_stats"] = (r, s, ct) => r.RunAsync(PgSlruStatsCollector.Instance, s, ct),
        ["pg_buffer_usage"] = (r, s, ct) => r.RunAsync(PgBufferUsageCollector.Instance, s, ct),
        ["pg_index_bloat"] = (r, s, ct) => r.RunAsync(PgIndexBloatCollector.Instance, s, ct),
        ["pg_sequence_capacity"] = (r, s, ct) => r.RunAsync(PgSequenceCapacityCollector.Instance, s, ct),
        ["pg_cron_job_runs"] = (r, s, ct) => r.RunAsync(PgCronJobRunsCollector.Instance, s, ct),
        ["pg_function_stats"] = (r, s, ct) => r.RunAsync(PgFunctionStatsCollector.Instance, s, ct),
        ["pg_index_gaps"] = (r, s, ct) => r.RunAsync(PgIndexGapsCollector.Instance, s, ct),
        ["pg_subscription_stats"] = (r, s, ct) => r.RunAsync(PgSubscriptionStatsCollector.Instance, s, ct),
        ["pg_disk_usage"] = (r, s, ct) => r.RunAsync(PgDiskUsageCollector.Instance, s, ct),
        ["pg_autovacuum_workers"] = (r, s, ct) => r.RunAsync(PgAutovacuumWorkersCollector.Instance, s, ct),
        ["pg_progress"] = (r, s, ct) => r.RunAsync(PgProgressCollector.Instance, s, ct),
        ["pg_wraparound_tables"] = (r, s, ct) => r.RunAsync(PgWraparoundTablesCollector.Instance, s, ct),
        ["pg_host_stats"] = (r, s, ct) => r.RunAsync(PgHostStatsCollector.Instance, s, ct),
        /* ONE TRANSPORT, unconditionally — unlike pg_deadlocks/pg_plan_capture above, there is no
           pg_read_file-shaped fallback for a self-hosted target, because PostgreSQL exposes no
           instance-level CPU signal at all (#2719, see PgCpuUtilizationCollector's doc comment). A
           self-hosted host resolves to nothing in IngestPgCpuAsync's RdsEndpoint.TryParse and the ingestor
           no-ops, the same "not this transport" answer RdsLogSource itself gives a non-RDS host. */
        ["pg_cpu_utilization"] = (r, s, ct) => r.IngestPgCpuAsync(s, ct),
        /* #12055 (step 2): Aurora waits by statement, Performance Insights DescribeDimensionKeys. ONE TRANSPORT like the CPU entry above. The collector's AppliesTo
           (Aurora) keeps every other target from reaching it. */
        ["pg_wait_insights"] = (r, s, ct) => r.IngestPgWaitInsightsAsync(s, ct),
        /* #3691 (V136): the per-database size series, an ordinary SQL collector over the shared catalog.
           (The rung's other series, host memory, has no entry here: it is six columns on the CPU row the
           pg_cpu_utilization entry above already writes from the same Performance Insights call.) */
        ["pg_database_size_stats"] = (r, s, ct) => r.RunAsync(PgDatabaseSizeStatsCollector.Instance, s, ct),
        /* #12056: ONE TRANSPORT, the RDS control plane (DescribeEvents). The collector's AppliesTo (Aurora or an RDS endpoint) keeps a stock
           PostgreSQL server from reaching this, and the worker skips it as not applicable before dispatch. */
        ["pg_instance_events"] = (r, s, ct) => r.IngestPgInstanceEventsAsync(s, ct),
        /* #12056: the CloudWatch signals of the same targets, a second transport on the same gate. A refusal of cloudwatch:GetMetricData is
           the same RdsControlPlaneUnavailableException arm as a refused DescribeEvents, stored under this collector's own name. */
        ["pg_instance_metrics"] = (r, s, ct) => r.IngestPgInstanceMetricsAsync(s, ct),
        ["pg_instance_cluster"] = (r, s, ct) => r.IngestPgInstanceClusterAsync(s, ct),
        /* #13241, #13242, #13243: a SQL Server on Google Cloud SQL, Amazon RDS or Azure SQL, through the same readers into its own tables. */
        ["instance_cloud_metrics"] = (r, s, ct) => r.IngestInstanceCloudMetricsAsync(s, ct),
        ["instance_cloud_events"] = (r, s, ct) => r.IngestInstanceCloudEventsAsync(s, ct),
        ["instance_cloud_state"] = (r, s, ct) => r.IngestInstanceCloudStateAsync(s, ct),
        ["pg_patroni_cluster"] = (r, s, ct) => r.IngestPgPatroniClusterAsync(s, ct),
        ["pg_patroni_history"] = (r, s, ct) => r.IngestPgPatroniHistoryAsync(s, ct),
        ["pg_pgbouncer_pools"] = (r, s, ct) => r.IngestPgPgBouncerPoolsAsync(s, ct),
        ["pg_pgbouncer_stats"] = (r, s, ct) => r.IngestPgPgBouncerStatsAsync(s, ct),
        ["pg_pgbouncer_clients"] = (r, s, ct) => r.IngestPgPgBouncerClientsAsync(s, ct),
    };

    private DispatchEntry CaptureReadThatStartsAStoppedSession(
        ServerLoopState server, string collectorName, bool ensuredBeforeRead, DispatchEntry read) =>
        async (runner, runtime, cancellationToken) =>
        {
            try
            {
                return await read(runner, runtime, cancellationToken);
            }
            catch (DarlingXeSessionMissingException)
            {
                var ensuredAtRead = !ensuredBeforeRead
                    && !server.CaptureEnsure.IsTransientFor(collectorName)
                    && server.CaptureSessionRestarts.TryBeginReadEnsure(collectorName, DateTime.UtcNow);
                if (!ensuredAtRead)
                {
                    NoteCaptureCheckedAfterMissingRead(server, collectorName, ensured: ensuredBeforeRead);
                    throw;
                }

                server.XeSessionsEnsuredAtUtc = null;
                await EnsureAlwaysOnXeSessionsAsync(
                    server, runner, DateTime.UtcNow, _logger, cancellationToken, attentionEnabled: AttentionCollectorEnabled(server));

                if (AttentionPermissionFaultFor(collectorName, server) is { } attentionFault)
                {
                    throw new DarlingXeSessionDeniedException(attentionFault);
                }

                if (CaptureEnsureFaultFor(collectorName, server) is { } captureFault)
                {
                    await RaiseCaptureEnsureFaultAsync(
                        collectorName, runtime.Target.IsAzureSqlDb, captureFault,
                        () => read(runner, runtime, cancellationToken), _logger, server.Config.DisplayName);
                }

                try
                {
                    var started = await read(runner, runtime, cancellationToken);

                    /* The session was stopped and this run started it. The start is counted, and the row carries a note, so its
                       SUCCESS does not read as a quiet server: nothing was captured between the stop and this start. */
                    server.CaptureSessionRestarts.NoteStartedAtRead(collectorName, DateTime.UtcNow);
                    return started with { HostNote = EnumeratedCollectorDriver.MergeNotes(started.HostNote, SessionStartedAtReadNote) };
                }
                catch (DarlingXeSessionMissingException)
                {
                    NoteCaptureCheckedAfterMissingRead(server, collectorName, ensured: true);
                    throw;
                }
            }
        };
}
