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
    /// Reconciles the opt-in long-query XE session (#1496) to its resolved flag (and <see cref="ServerLoopState.LongQueryTraceAppliedKey"/>
    /// on Azure SQL Database). While on, the create runs hourly so an externally dropped session comes back. A failure leaves
    /// <see cref="ServerLoopState.LongQueryTraceApplied"/> so the next sweep retries (Azure drop: <see cref="LongQueryTraceDatabases.DropAttemptCap"/> times).
    /// </summary>
    private async Task ReconcileLongQueryTraceAsync(ServerLoopState server, DarlingCollectorRunner runner, CancellationToken cancellationToken)
    {
        if (server.Runtime is null)
        {
            return;
        }

        /* XE is a SQL Server concept: there is nothing to create or drop on a PostgreSQL target, and the
           un-gated form was the round-2 live catch — ReconcileLongQueryCompletionsAsync builds a
           SqlConnection, the ctor throws "Keyword not supported: 'host'", the catch below skips the latch
           assignment, and because LongQueryTraceApplied resets to null on every connect the failure retried
           EVERY sweep forever (~1,440 warnings/day/server, the same order as the defect this PR fixed).
           Same gate as EnsureAllAsync and FetchFailedJobsAsync, the two doors this class already closed. */
        if (server.Runtime.Target.Engine != CollectorTargetEngine.SqlServer)
        {
            return;
        }

        var serverId = server.Config.ServerId;
        var enabled = StoreConfigProvider.ResolveSchedule("long_query_completions", serverId, _scheduleOverrides).Enabled;

        /* Azure SQL Database: the other registrations of this logical server, so a drop leaves a database where one
           of them keeps the session. Read from the same live registry the separately monitored list comes from. */
        IReadOnlyList<LongQueryTraceRegistration> registrations = Array.Empty<LongQueryTraceRegistration>();
        IReadOnlyList<string> serverSeparatelyMonitored = Array.Empty<string>();
        if (server.Runtime.Target.IsAzureSqlDb)
        {
            var live = _registryState.Read()?.Servers;
            registrations = LongQueryTraceRegistrations(
                server.Runtime.Config.Host,
                live,
                otherId => StoreConfigProvider.ResolveSchedule("long_query_completions", otherId, _scheduleOverrides).Enabled,
                otherId => runner.DatabaseScopeFor(LongQueryCompletionsCollector.Instance.Name, otherId));
            serverSeparatelyMonitored = LongQueryTraceServerSeparatelyMonitored(server.Runtime.Config.Host, live);
        }

        /* #4961: where the session is the server's own (every engine but Azure SQL Database), the drop while the trace is off
           would stop the trace another registration of this install keeps on the same instance. The guard that says so is a
           function, resolved only when a drop is about to run, so a server whose trace is on, or already reconciled off,
           reads no registry and no state. Each registration's setting is its own override, else the install's default. */
        Func<Task<LongQueryTraceInstanceGuard>>? instanceGuard = null;
        if (!server.Runtime.Target.IsAzureSqlDb)
        {
            instanceGuard = () => LongQueryTraceInstanceGuardFor(
                serverId,
                _registryState.Read()?.Servers,
                otherId => StoreConfigProvider.ResolveSchedule("long_query_completions", otherId, _scheduleOverrides).Enabled,
                (id, carrier) => runner.GetCollectorStateAsync(id, carrier, cancellationToken));
        }

        await ReconcileLongQueryTraceAsync(server, runner, enabled, registrations, serverSeparatelyMonitored, DateTime.UtcNow, _logger, cancellationToken, instanceGuard);
    }

    /// <summary>
    /// #7643: drops this install's schema-changes session on a server whose <c>schema_objects</c> collector is off but once ran.
    /// SQL Server only: XE is not a PostgreSQL concept.
    /// </summary>
    private async Task DropSchemaSessionWhenOffAsync(ServerLoopState server, DarlingCollectorRunner runner, CancellationToken cancellationToken)
    {
        if (server.Runtime is not { } runtime || server.Retired || runtime.Target.Engine != CollectorTargetEngine.SqlServer)
        {
            return;
        }

        var serverId = server.Config.ServerId;
        if (SchemaObjectsOn(serverId))
        {
            return;
        }

        var live = _registryState.Read()?.Servers;
        var others = (live ?? Array.Empty<MonitoredServer>()).Where(other => other.ServerId != serverId).ToList();
        await DarlingSchemaCapture.DropWhenDisabledAsync(
            runner,
            runtime,
            others,
            SchemaObjectsOn,
            token => LongQueryTraceInstanceGuardFor(serverId, live, SchemaObjectsOn, (otherId, carrier) => runner.GetCollectorStateAsync(otherId, carrier, token)),
            _logger,
            cancellationToken);
    }

    /// <summary>
    /// The registrations of one logical server for <see cref="LongQueryTraceDatabases.KeptElsewhere"/>: each live registration
    /// on <paramref name="host"/>, with its trace flag, exclusions and database scope (empty = every database).
    /// </summary>
    internal static IReadOnlyList<LongQueryTraceRegistration> LongQueryTraceRegistrations(
        string host,
        IReadOnlyList<MonitoredServer>? live,
        Func<int, bool> traceOn,
        Func<int, IReadOnlyList<string>> databaseScope)
    {
        if (live is null)
        {
            return Array.Empty<LongQueryTraceRegistration>();
        }

        var hostKey = host.Trim();
        return live
            .Where(other => string.Equals(other.Host.Trim(), hostKey, StringComparison.OrdinalIgnoreCase))
            .Select(other =>
            {
                var scope = databaseScope(other.ServerId);
                return new LongQueryTraceRegistration(
                    other.ServerId.ToString(CultureInfo.InvariantCulture),
                    other.Host,
                    other.Database,
                    Enabled: true,
                    TraceOn: traceOn(other.ServerId),
                    other.ExcludedDatabases.ToList(),
                    scope.Count == 0 ? null : scope);
            })
            .ToList();
    }

    /// <summary>
    /// The databases monitored as their own servers on <paramref name="host"/>'s logical server
    /// (<see cref="AzureMasterScope.SeparatelyMonitoredDatabases"/>), the same list for every registration of it.
    /// </summary>
    internal static IReadOnlyList<string> LongQueryTraceServerSeparatelyMonitored(string host, IReadOnlyList<MonitoredServer>? live) =>
        AzureMasterScope.SeparatelyMonitoredDatabases(
            isAzureSqlDb: true, selfId: string.Empty, host, database: null, LiveAlertTargets(live));

    /// <summary>
    /// #4961: this registration's last-known <c>@@SERVERNAME</c> beside other SQL Server registrations with the long-query trace
    /// on that could share its instance (<see cref="LongQueryTraceInstanceGuard"/>). Names are read only when one could.
    /// Lite's twin is <c>RemoteCollectorService.LongQueryTraceInstanceGuardFor</c>.
    /// </summary>
    /// <param name="serverId">This registration's store id.</param>
    /// <param name="live">The live registry, or null when none has been published yet.</param>
    /// <param name="traceOn">Whether a registration's long-query trace is on, by store id.</param>
    /// <param name="readCarrierState">Reads one carrier collector's persisted state for a registration, by store id.</param>
    internal static async Task<LongQueryTraceInstanceGuard> LongQueryTraceInstanceGuardFor(
        int serverId,
        IReadOnlyList<MonitoredServer>? live,
        Func<int, bool> traceOn,
        Func<int, string, Task<Dictionary<string, string>>> readCarrierState)
    {
        ArgumentNullException.ThrowIfNull(traceOn);
        ArgumentNullException.ThrowIfNull(readCarrierState);

        var candidates = (live ?? Array.Empty<MonitoredServer>())
            .Where(other => other.ServerId != serverId && !other.IsPostgres && traceOn(other.ServerId))
            .ToList();
        if (candidates.Count == 0)
        {
            return LongQueryTraceInstanceGuard.NoKeepers;
        }

        var ownName = await ServerEpoch.LastKnownNameAsync(carrier => readCarrierState(serverId, carrier));
        var keepers = new List<LongQueryTraceInstance>(candidates.Count);
        foreach (var other in candidates)
        {
            var otherId = other.ServerId;
            var name = ownName is null ? null : await ServerEpoch.LastKnownNameAsync(carrier => readCarrierState(otherId, carrier));
            keepers.Add(new LongQueryTraceInstance(Enabled: true, TraceOn: true, name));
        }

        return new LongQueryTraceInstanceGuard(ownName, keepers);
    }

    /// <summary>
    /// Whether the client-timeout (attention) collector is enabled for the server, the switch its always-on session follows
    /// (<see cref="EnsureAlwaysOnXeSessionsAsync"/>, #8528).
    /// </summary>
    private bool AttentionCollectorEnabled(ServerLoopState server) =>
        AttentionOn(server.Config.ServerId);

    private bool AttentionOn(int serverId) => StoreConfigProvider.ResolveSchedule("attention", serverId, _scheduleOverrides).Enabled;

    private DarlingXeSessions.AttentionKeepers AttentionKeepersFor(ServerLoopState server, DarlingCollectorRunner runner) =>
        AttentionKeepersFor(server.Config, _registryState.Read()?.Servers, AttentionOn,
            (id, carrier, token) => runner.GetCollectorStateAsync(id, carrier, token)); // a PostgreSQL server's sweep never asks for a keeper

    /// <summary>
    /// The other registrations with the client-timeout collector on that use this install's session where <paramref name="config"/>
    /// reaches (#14257). On Azure SQL Database: those <see cref="LongQueryTraceDatabases.KeptElsewhere"/> counts, with no database
    /// scope, because the always-on sessions have none, and with a database's own entry taking nothing from the server's entry.
    /// </summary>
    internal static DarlingXeSessions.AttentionKeepers AttentionKeepersFor(
        MonitoredServer config,
        IReadOnlyList<MonitoredServer>? live,
        Func<int, bool> attentionOn,
        Func<int, string, CancellationToken, Task<Dictionary<string, string>>> readCarrierState) =>
        new(
            token => LongQueryTraceInstanceGuardFor(config.ServerId, live, attentionOn, (id, carrier) => readCarrierState(id, carrier, token)),
            database => LongQueryTraceDatabases.KeptElsewhere(
                config.ServerId.ToString(CultureInfo.InvariantCulture),
                config.Host,
                new[] { database },
                LongQueryTraceRegistrations(config.Host, live, attentionOn, databaseScope: _ => Array.Empty<string>()),
                /* Unlike the long-query trace, a server entry's attention collector also reads databases that have their own entry. */
                separatelyMonitored: Array.Empty<string>()).Count > 0);

    /// <summary>
    /// #8528: the Capture Down self-alert's input: the loop state's report as of now, with each capture collector's effective
    /// schedule, so a disabled collector is neither held nor judged.
    /// </summary>
    internal CaptureSessionEnsureReport CaptureSessionReportFor(ServerLoopState server) =>
        server.CaptureSessionReportAt(
            DateTime.UtcNow,
            collectorName => StoreConfigProvider.ResolveSchedule(collectorName, server.Config.ServerId, _scheduleOverrides));

    /// <summary>
    /// #4961: a restart stops the long-query session (<c>STARTUP_STATE = OFF</c>) and a stopped session reads as quiet. When a run
    /// saw the identity move (<see cref="ServerEpoch.IdentityChangesMeasurement"/>), clears the latch and hourly create clock.
    /// </summary>
    internal static bool ForgetLongQueryTraceLatchOnRestart(ServerLoopState server, IReadOnlyList<CollectorMeasurement> measurements)
    {
        ArgumentNullException.ThrowIfNull(server);
        ArgumentNullException.ThrowIfNull(measurements);

        if (!measurements.Any(m => string.Equals(m.Label, ServerEpoch.IdentityChangesMeasurement, StringComparison.Ordinal) && m.Value > 0))
        {
            return false;
        }

        server.ForgetLongQueryTraceLatch();
        return true;
    }

    /// <summary>
    /// The half of <see cref="ReconcileLongQueryTraceAsync(ServerLoopState, DarlingCollectorRunner, CancellationToken)"/> after the
    /// engine gate and schedule. Static, with the enabled flag and time passed in, so a test can drive it.
    /// </summary>
    internal static async Task ReconcileLongQueryTraceAsync(
        ServerLoopState server,
        DarlingCollectorRunner runner,
        bool enabled,
        IReadOnlyList<LongQueryTraceRegistration> registrations,
        IReadOnlyList<string> serverSeparatelyMonitored,
        DateTime utcNow,
        ILogger logger,
        CancellationToken cancellationToken,
        Func<Task<LongQueryTraceInstanceGuard>>? instanceGuard = null)
    {
        /* #4961: a removed server's sweep that was already running reaches here after the removal retired the server and
           dropped its session, and a create now would outlive the server. */
        if (server.Runtime is null || server.Retired)
        {
            return;
        }

        /* #6893: Amazon RDS Web and Express refuse every session create, and write each refusal into the instance's own error log. The
           collector does not apply there, so neither the create nor the drop is sent, on any sweep. */
        if (!CollectorTargetInfo.XeSessionSupported(server.Runtime.Target))
        {
            server.LongQueryTraceFault = null;
            server.LongQueryTracePartialNote = null;
            return;
        }

        /* On Azure SQL Database the trace follows the monitored set, so the latch also holds what that set
           depended on: the scope the read loop resolves (the runner's own accessor, not a copy), the exclusions,
           and the databases monitored as their own servers. Any change re-runs the reconcile, which drops the
           session from a database newly left out. The co-owners are there too: a drop skipped because another
           registration kept the session runs once that one turns its trace off. */
        var stateKey = server.Runtime.Target.IsAzureSqlDb
            ? LongQueryTraceDatabases.StateKey(
                enabled,
                runner.DatabaseScopeFor(LongQueryCompletionsCollector.Instance.Name, server.Runtime.ServerId),
                server.Runtime.Config.ExcludedDatabases,
                runner.SeparatelyMonitoredDatabasesFor(server.Runtime),
                LongQueryTraceDatabases.CoOwners(
                    server.Runtime.ServerId.ToString(CultureInfo.InvariantCulture),
                    server.Runtime.Config.Host,
                    registrations,
                    serverSeparatelyMonitored),
                server.Runtime.Config.XeSessionDatabases)
            : null;

        /* Latched, the reconcile runs again only on the hour. The whole pass runs when the cleanup's attempt after the
           cap is due. Otherwise, while the trace is on, the create side runs alone, so a session dropped from outside
           comes back: the read returns no rows for an absent session, the same as for a quiet one. The drop side
           runs once per connect, per change of the state key, or per attempt after the cap. */
        /* #8146: a recreate in a collector run that left the session stopped or possibly missing asks for the create pass on this
           sweep. Taken here, whatever pass runs: the whole pass and the attempt after the cap run the create side too. */
        var createPassRequested = runner.TakeLongQueryCreatePassRequest(server.Runtime.ServerId);
        LongQueryTracePass pass;
        if (server.LongQueryTraceApplied != enabled
            || !string.Equals(server.LongQueryTraceAppliedKey, stateKey, StringComparison.Ordinal))
        {
            pass = LongQueryTracePass.Full;
        }
        else if (server.LongQueryTraceDropRetry.RetryDue(stateKey ?? string.Empty, utcNow))
        {
            pass = LongQueryTracePass.RetryAfterCap;
        }
        else if (enabled
                 && (createPassRequested
                     || (server.LongQueryTraceAppliedAtUtc is { } appliedAt && utcNow - appliedAt >= LongQueryTraceDatabases.RetryInterval)))
        {
            pass = LongQueryTracePass.CreateOnly;
        }
        else
        {
            return;
        }

        /* #4964: the pass decides its log level once, from what the passes before it did. A create that has already
           warned logs its failure again at Debug, in the reconcile's own lines and in the catch below. */
        var createFailureWarned = enabled && server.LongQueryTraceCreateWarned;

        try
        {
            var outcome = new LongQueryTraceReconcileOutcome();
            var partialNote = await DarlingXeSessions.ReconcileLongQueryCompletionsAsync(
                server.Runtime, runner, enabled, pass, registrations, serverSeparatelyMonitored, createFailureWarned, logger, cancellationToken, instanceGuard, outcome);

            /* #4961, #8146: a start the replica refused because it does not show the primary's definition yet (this reconcile's
               or one already there), within an hour of the first such refusal, is not applied: the latch stays where it was, so
               the next sweep tries again and starts the session, instead of the retry waiting for the hourly create pass. Past
               the hour the refusal reaches the catch below as a failure. */
            if (!outcome.StartPending)
            {
                server.LongQueryTraceApplied = enabled;
                server.LongQueryTraceAppliedKey = stateKey;
                server.LongQueryTraceAppliedAtUtc = utcNow;
            }
            else if (pass == LongQueryTracePass.CreateOnly)
            {
                /* #8146: a create pass a recreate asked for leaves the hourly clock where it was, so the unchanged latch alone would
                   wait out the hour: ask again, and the next sweep tries the start once more. */
                runner.RequestLongQueryCreatePass(server.Runtime.ServerId);
            }

            /* Only a pass that ran the cleanup ends its retries: the create side alone leaves the hourly attempt. */
            if (pass != LongQueryTracePass.CreateOnly)
            {
                server.LongQueryTraceDropRetry.Reset();
            }

            /* #3754: a reconcile that returned is one the session exists after - everywhere, or (Azure)
               everywhere it could. Clear the fault, and carry the partial note if there was one. Nulled
               rather than left alone on the DISABLED arm: the collector is not dispatched while disabled,
               so a stale note from an earlier enabled reconcile must not be waiting when it is re-enabled
               and the next reconcile (which runs first, in this same sweep) has already replaced it. */
            server.LongQueryTraceFault = null;
            server.LongQueryTracePartialNote = enabled ? partialNote : null;

            /* #4964: a create that succeeded ends the run of failures, so the next one warns again. */
            server.LongQueryTraceCreateWarned = false;
        }
        catch (LongQueryTraceDropException ex)
        {
            /* #4964: only the drop failed, so the create side finished: its run of failures is over. */
            server.LongQueryTraceCreateWarned = false;

            /* A drop failed: on Azure SQL Database, in some databases or in listing them, and on every other engine, the
               server's own (#4964). While enabling, the
               create side had finished, so the fault clears and its partial note stands. The latch stays unset so
               the next sweep tries again, until the cap: then the reconcile counts as applied, and one warning
               names the databases where the session may remain. After that, one attempt an hour, logged at Debug,
               so the warning is not repeated. */
            if (enabled)
            {
                server.LongQueryTraceFault = null;
                server.LongQueryTracePartialNote = ex.CreateNote;
                server.LongQueryTraceAppliedAtUtc = utcNow;
            }

            switch (server.LongQueryTraceDropRetry.RecordFailure(stateKey ?? string.Empty, utcNow))
            {
                case LongQueryTraceDropOutcome.GaveUp:
                    server.LongQueryTraceApplied = enabled;
                    server.LongQueryTraceAppliedKey = stateKey;
                    logger.LogWarning("[{Server}] {Message}", server.Config.DisplayName,
                        LongQueryTraceDatabases.GiveUpWarning(ex, " It also tries again after it reconnects."));
                    break;
                case LongQueryTraceDropOutcome.TryAgainInAnHour:
                    logger.LogDebug("[{Server}] {Message} The next attempt is in an hour.", server.Config.DisplayName, ex.Message);
                    break;
                default:
                    logger.LogWarning("[{Server}] {Message} The next sweep tries again.", server.Config.DisplayName, ex.Message);
                    break;
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* #4964: the first failure of a create that cannot succeed logs at Warning. The sweeps after it retry the
               create just the same, and record the fault just the same below, but log at Debug until a create succeeds
               or the server reconnects. */
            /* #4961: a read-only database's refusal was already logged where it happened, with why and what to change. */
            var readOnlyRefusal = enabled && DarlingXeSessions.IsReadOnlyDatabaseRefusal(ex);
            /* #5378: a login that was told no (error 15247, the other denial numbers) stays told no until it is granted
               something, so the create is not re-run on every sweep: it backs off exactly like the read-only refusal above,
               to the hourly create pass, and a reconnect or a change of the state key tries again at once. */
            var permissionDenied = enabled && DarlingXeSessions.ErrorNumbersOf(ex).Any(SqlServerPermissionErrors.IsPermissionDenied);
            logger.Log(createFailureWarned || readOnlyRefusal ? LogLevel.Debug : LogLevel.Warning,
                "[{Server}] Failed to reconcile the long-query completion XE session: {Message}",
                server.Config.DisplayName, AlwaysOnXeSessions.DescribeFailure(ex));
            server.LongQueryTraceCreateWarned = enabled;

            /* #4961: a read-only database stays read-only until the registration or the database changes, so a create it
               refused is not tried again on every sweep. The latch counts the reconcile as applied for this state: the next
               attempt is the hourly create pass, logged at Debug, and a reconnect or a change of the state key runs the
               whole reconcile again. The fault below stays set, so every run still records it. */
            if (readOnlyRefusal || permissionDenied)
            {
                server.LongQueryTraceApplied = enabled;
                server.LongQueryTraceAppliedKey = stateKey;
                server.LongQueryTraceAppliedAtUtc = utcNow;
            }

            /* A pass that ran and threw must move its hourly clock, or every later sweep is another pass and another
               warning, with no cap. The full pass keeps its retry on each sweep: the latch is still unset. The hourly
               create pass waits an hour. The attempt after the cap waits an hour too, and the create side it ran
               counts as the hourly create pass, as in the drop-failure arm above. The fault below stays set until a
               pass succeeds. */
            if (pass == LongQueryTracePass.CreateOnly)
            {
                server.LongQueryTraceAppliedAtUtc = utcNow;
            }
            else if (pass == LongQueryTracePass.RetryAfterCap)
            {
                server.LongQueryTraceDropRetry.RecordFailure(stateKey ?? string.Empty, utcNow);
                if (enabled)
                {
                    server.LongQueryTraceAppliedAtUtc = utcNow;
                }
            }

            /* #3754: while ENABLING, a throw means the session could not be created where the collector
               will read - the one CREATE on-prem, or every database on Azure SQL DB (the Azure arm throws
               only for all-refused). Record it so this sweep's run of the collector is classified
               SESSION_MISSING rather than dispatched to read an absent session as zero rows. The database
               name rides on the exception where the Azure arm stamped one (#2997); on-prem there is no
               database to name. A DISABLING failure records nothing here: the collector is not dispatched
               while disabled, so there is no run to be honest on, and the retry the unchanged latch already
               buys is the whole of the remedy. */
            if (enabled)
            {
                var refusedIn = CollectorFaultDatabase.For(ex, fallback: null);
                /* #4961: this install's own session, named from its id. With no id there is no name to give. */
                var sessionLabel = runner.LongQuerySessionName() ?? "(unnamed: this install has no id)";

                /* #4961: the sentence about Azure SQL Database's caps rides on a failed create or start there, and on nothing else. */
                var refusal = AlwaysOnXeSessions.DescribeFailure(ex);
                var where = refusedIn is null ? string.Empty : $" in any monitored database (first refusal in [{refusedIn}])";
                server.LongQueryTraceFault = permissionDenied
                    ? $"XE session {sessionLabel} could not be created{where} because the monitoring login lacks the permission to create Extended Events sessions (ALTER ANY EVENT SESSION on-premises, CREATE ANY DATABASE EVENT SESSION on Azure SQL Database), so no completions can be captured until it is granted: {refusal}"
                    : $"XE session {sessionLabel} could not be created{where}, so no completions can be captured until it is: {refusal}";
                server.LongQueryTraceFaultIsPermission = permissionDenied;
                server.LongQueryTracePartialNote = null;
            }
        }
    }
}
