/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// A removed server as it stood before the registry forgot it (#4961): its definition, its runtime, what its last
/// long-query reconcile left (<see cref="DarlingWorker.ServerLoopState.LongQueryTraceApplied"/>: null not yet reconciled,
/// true on, false confirmed dropped), and whether the store records a schema-changes session the <c>schema_objects</c>
/// collector made there (#7643). <paramref name="EditedTo"/> is the entry's new definition when it was edited, null when it is gone.
/// </summary>
internal sealed record RemovedLongQueryServer(
    MonitoredServer Config, ServerRuntime Runtime, bool? LongQueryTraceApplied, bool SchemaSessionRecorded = false, MonitoredServer? EditedTo = null);

/// <summary>
/// The sessions of an edited entry that its new definition goes on using, so the drop leaves them (#14257). The default keeps none.
/// <paramref name="Fallbacks"/> are this install's own sessions in the databases of an Azure SQL Database server.
/// </summary>
internal readonly record struct SessionsKeptByEdit(bool LongQuery, bool Fallbacks, bool Attention, bool AgentActivity, bool Schema);

/// <summary>
/// Removing a server drops this install's Extended Events sessions on it, and nothing else (#4961): the long-query trace's
/// session, the deadlock and blocked-process sessions this install chose in the server's databases, and its own
/// client-timeout session on a server-scoped server (#9895). Same rule as Lite's removal. Every failure, the timeout
/// included, is logged and returned: a leftover session never stops the removal.
/// </summary>
internal static class DarlingRemovedServerSessions
{
    /// <summary>How long a server's removal waits for its sessions to drop, for the whole step.</summary>
    internal static readonly TimeSpan Timeout = TimeSpan.FromSeconds(15);

    /// <summary>How long the new address of an edited entry has to name its instance. It is outside <see cref="Timeout"/>, so a wrong address leaves the drops their time.</summary>
    private static readonly TimeSpan s_instanceNameTimeout = TimeSpan.FromSeconds(5);

    private static readonly AlwaysOnXeSessionKind[] FallbackKinds = { AlwaysOnXeSessionKind.Deadlock, AlwaysOnXeSessionKind.BlockedProcess, AlwaysOnXeSessionKind.Attention };

    /// <summary>
    /// What removal needs from each server the reconcile is about to forget, or to reach at another place
    /// (<see cref="Leaves"/>). Taken first, inside the servers' lock, because the reconcile clears the runtime and replaces the
    /// definition in one step. A server that stays, has no runtime or is not SQL Server is not taken. One whose trace was confirmed dropped is taken only when a database reads this install's own deadlock or
    /// blocked-process session, or <paramref name="schemaSessionRecorded"/> (by store id, from
    /// <see cref="RecordedSchemaSessionsAsync"/>, null is none) finds a schema-changes session, since neither depends on the
    /// trace (#7643).
    /// </summary>
    internal static List<RemovedLongQueryServer> Capture(
        IReadOnlyList<DarlingWorker.ServerLoopState> servers,
        IReadOnlyList<MonitoredServer> desired,
        DarlingCollectorRunner runner,
        Func<int, bool>? schemaSessionRecorded = null)
    {
        var removed = new List<RemovedLongQueryServer>();
        foreach (var state in servers)
        {
            if (!Leaves(state.Config, desired, out var editedTo))
            {
                continue;
            }

            var runtime = state.Runtime;
            if (runtime is null || runtime.Target.Engine != CollectorTargetEngine.SqlServer)
            {
                continue;
            }

            /* The read-only intent reaches a replica of the same Azure SQL Database, whose sessions are the database's own (#14257). */
            if (runtime.Target.IsAzureSqlDb && editedTo is not null && state.LongQueryTraceApplied is null && SameAddress(state.Config, editedTo))
            {
                continue;
            }

            var applied = state.LongQueryTraceApplied;
            var schemaSession = schemaSessionRecorded?.Invoke(runtime.ServerId) == true;
            /* #9895: a server-scoped server may hold this install's client-timeout session, which no latch or record shows, so only
               an Azure SQL Database server with nothing else to drop is skipped. */
            if (applied == false && runtime.Target.IsAzureSqlDb && !HoldsOwnFallback(runner, runtime) && !schemaSession)
            {
                continue;
            }

            removed.Add(new RemovedLongQueryServer(state.Config, runtime, applied, schemaSession, null));
        }

        return removed;
    }

    /// <summary>
    /// Whether the reload leaves the server that <paramref name="held"/> reaches: its entry is gone, or keeps its id with another
    /// host, port or read-only intent (#14257). Any other edit reaches the same server.
    /// </summary>
    private static bool Leaves(MonitoredServer held, IReadOnlyList<MonitoredServer> desired, out MonitoredServer? editedTo)
    {
        editedTo = desired.LastOrDefault(server => server.ServerId == held.ServerId);
        return editedTo is null || !SameAddress(held, editedTo) || held.ReadOnlyIntent != editedTo.ReadOnlyIntent;
    }

    private static bool SameAddress(MonitoredServer held, MonitoredServer edited) =>
        string.Equals(held.Host.Trim(), edited.Host.Trim(), StringComparison.OrdinalIgnoreCase) && held.Port == edited.Port;

    /// <summary>
    /// Which sessions the new definition of an edited entry goes on using (#14257): those whose collector is on for it, when it reaches
    /// the instance the old one was last known on. An instance name that is not known keeps nothing. The schema-changes session is made
    /// without the read-only intent, so an edit of the intent alone never leaves it.
    /// </summary>
    /// <param name="collectorOn">Whether a collector, by name, is on for the new definition.</param>
    /// <param name="readCarrierState">Reads one carrier collector's persisted state for this entry.</param>
    internal static async Task<SessionsKeptByEdit> KeptByEditAsync(
        RemovedLongQueryServer removed,
        DarlingCollectorRunner runner,
        Func<string, bool> collectorOn,
        Func<string, Task<Dictionary<string, string>>> readCarrierState,
        ILogger logger,
        CancellationToken cancellationToken)
    {
        if (removed.EditedTo is not { IsPostgres: false } edited)
        {
            return default;
        }

        var sameInstance = await ServerEpoch.LastKnownNameAsync(readCarrierState) is { } lastKnown
            && string.Equals(lastKnown, await InstanceNameAtAsync(edited, runner, logger, cancellationToken), StringComparison.OrdinalIgnoreCase);
        /* With the intent on either side, the names above can be those of a replica that does not hold the schema-changes session. */
        var sameSchemaInstance = SameAddress(removed.Config, edited)
            || (sameInstance && !removed.Config.ReadOnlyIntent && !edited.ReadOnlyIntent);
        return new SessionsKeptByEdit(
            LongQuery: sameInstance && collectorOn(LongQueryCompletionsCollector.Instance.Name),
            Fallbacks: sameInstance,
            Attention: sameInstance && collectorOn(AttentionCollector.Instance.Name),
            AgentActivity: sameInstance && collectorOn(AgentActivityCollector.Instance.Name),
            Schema: sameSchemaInstance && collectorOn(SchemaObjectsCollector.Instance.Name));
    }

    /// <summary>The <c>@@SERVERNAME</c> that <paramref name="server"/> reaches, the name the carrier collectors store. Null when it does not answer in time.</summary>
    private static async Task<string?> InstanceNameAtAsync(
        MonitoredServer server, DarlingCollectorRunner runner, ILogger logger, CancellationToken cancellationToken)
    {
        using var budget = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        budget.CancelAfter(s_instanceNameTimeout);
        try
        {
            var connectionString = DarlingServerConnector.ResolveConnectionString(server);
            if (runner.InstanceNameForTests is { } read)
            {
                return await read(connectionString, budget.Token);
            }

            using var connection = new SqlConnection(connectionString);
            await connection.OpenAsync(budget.Token);
            using var command = new SqlCommand("SELECT server_name = @@SERVERNAME;", connection);
            command.CommandTimeout = (int)s_instanceNameTimeout.TotalSeconds;
            return await command.ExecuteScalarAsync(budget.Token) as string;
        }
        catch (Exception ex)
        {
            logger.LogInformation(
                "[{Server}] The edited entry did not name the instance it reaches, so this install's sessions on the old one are dropped: {Message}",
                server.DisplayName, ex.Message);
            return null;
        }
    }

    /// <summary>
    /// Which servers the reload is about to leave that the store shows holding a schema-changes session (#7643). Asked before
    /// the reload takes the servers' lock, because <see cref="Capture"/> runs under it and opens nothing. Uses the recorded fact,
    /// not the collector's schedule, since the removal transaction has already deleted the server's schedule overrides. A store
    /// that cannot answer leaves every SQL Server to the drop, which finds nothing where no session is. Throws only on cancellation.
    /// </summary>
    internal static async Task<Func<int, bool>> RecordedSchemaSessionsAsync(
        DarlingCollectorRunner runner,
        IReadOnlyList<DarlingWorker.ServerLoopState> servers,
        IReadOnlyList<MonitoredServer> desired,
        ILogger logger,
        CancellationToken cancellationToken)
    {
        var leaving = servers
            .Where(state => Leaves(state.Config, desired, out _) && state.Runtime?.Target.Engine == CollectorTargetEngine.SqlServer)
            .Select(state => state.Config.ServerId)
            .ToList();
        if (leaving.Count == 0 || SchemaChangesXeSession.TryNameFor(runner.InstallId) is null)
        {
            return _ => false;
        }

        try
        {
            await using var store = await runner.Store.OpenConnectionAsync(StoreSessionNames.RemovedServer, cancellationToken);
            var recorded = await SchemaCaptureStateStore.WithSessionAsync(store, leaving, cancellationToken);
            return recorded.Contains;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger.LogWarning(
                "Could not read which removed servers hold a schema-changes XE session; the removal tries to drop it on each: {Message}", ex.Message);
            var all = new HashSet<int>(leaving);
            return all.Contains;
        }
    }

    private static bool HoldsOwnFallback(DarlingCollectorRunner runner, ServerRuntime server)
    {
        var key = DarlingAlwaysOnXeSessions.ServerKey(server);
        return FallbackKinds.Any(kind => runner.AlwaysOnChoices.OwnDatabases(key, kind).Count > 0);
    }

    /// <summary>
    /// Drops this install's sessions on one removed server, in order: long-query, fallbacks, schema-changes (#7643).
    /// <paramref name="remaining"/> is the reloaded registry without it, <paramref name="traceOn"/> says whether another
    /// registration's long-query trace is on, and <paramref name="instanceGuard"/> is asked for an on-premises server only.
    /// One attempt, and the caller's token is the timeout. <paramref name="schemaOn"/> and
    /// <paramref name="schemaInstanceGuard"/> are the same for <c>schema_objects</c>. Unset, its session is not touched.
    /// The sessions in <paramref name="kept"/> stay.
    /// </summary>
    internal static async Task DropAsync(
        RemovedLongQueryServer removed,
        DarlingCollectorRunner runner,
        IReadOnlyList<MonitoredServer>? remaining,
        Func<int, bool> traceOn,
        Func<CancellationToken, Task<LongQueryTraceInstanceGuard>> instanceGuard,
        ILogger logger,
        CancellationToken cancellationToken,
        Func<int, bool>? schemaOn = null,
        Func<CancellationToken, Task<LongQueryTraceInstanceGuard>>? schemaInstanceGuard = null,
        Func<CancellationToken, Task<LongQueryTraceInstanceGuard>>? attentionInstanceGuard = null,
        Func<string?, CancellationToken, Task<LongQueryTraceInstanceGuard>>? agentActivityInstanceGuard = null,
        SessionsKeptByEdit kept = default)
    {
        var others = (remaining ?? Array.Empty<MonitoredServer>()).Where(other => other.ServerId != removed.Runtime.ServerId).ToList();
        if (!kept.LongQuery)
        {
            await DropLongQuerySessionAsync(removed, runner, others, traceOn, instanceGuard, logger, cancellationToken);
        }

        if (!kept.Fallbacks)
        {
            await DropOwnFallbacksAsync(removed, runner, others, logger, cancellationToken);
        }

        if (!kept.Attention)
        {
            await DropAttentionSessionAsync(
                removed.Runtime, runner, attentionInstanceGuard ?? (_ => Task.FromResult(LongQueryTraceInstanceGuard.NoKeepers)), "removed server", logger, cancellationToken);
        }

        if (!kept.AgentActivity)
        {
            await DropAgentActivitySessionAsync(
                removed.Runtime, runner, agentActivityInstanceGuard ?? ((_, _) => Task.FromResult(LongQueryTraceInstanceGuard.NoKeepers)), "removed server", logger, cancellationToken);
        }

        if (!kept.Schema)
        {
            await DropSchemaSessionAsync(
                removed, runner, others, schemaOn ?? (_ => false), schemaInstanceGuard ?? (_ => Task.FromResult(LongQueryTraceInstanceGuard.NoKeepers)), logger, cancellationToken);
        }
    }

    /// <summary>
    /// The long-query trace's session. On Azure SQL Database: each listed database but master, except one another registration
    /// of the logical server keeps. Elsewhere: the server's session, unless the instance guard says another registration of this
    /// install could keep it (a removed server cannot be checked later). Nothing is opened for a server whose last reconcile
    /// dropped the session, or an install with no id. The one-time legacy drop is not the removal's.
    /// </summary>
    private static async Task DropLongQuerySessionAsync(
        RemovedLongQueryServer removed,
        DarlingCollectorRunner runner,
        IReadOnlyList<MonitoredServer> others,
        Func<int, bool> traceOn,
        Func<CancellationToken, Task<LongQueryTraceInstanceGuard>> instanceGuard,
        ILogger logger,
        CancellationToken cancellationToken)
    {
        var server = removed.Runtime;
        var name = server.Config.DisplayName;
        try
        {
            /* A token that has run out ends the step before it opens anything. */
            cancellationToken.ThrowIfCancellationRequested();

            if (runner.LongQuerySessionName() is null || removed.LongQueryTraceApplied == false)
            {
                return;
            }

            var azureSqlDatabase = server.Target.IsAzureSqlDb;
            if (!azureSqlDatabase)
            {
                var skipReason = (await instanceGuard(cancellationToken)).RemovalSkipReason();
                if (skipReason is not null)
                {
                    logger.LogInformation("[{Server}] The long-query trace session was left in place on removal: {Reason}.", name, skipReason);
                    return;
                }
            }

            var registrations = azureSqlDatabase
                ? DarlingWorker.LongQueryTraceRegistrations(
                    server.Config.Host,
                    others,
                    traceOn,
                    otherId => runner.DatabaseScopeFor(LongQueryCompletionsCollector.Instance.Name, otherId))
                : Array.Empty<LongQueryTraceRegistration>();
            var separatelyMonitored = azureSqlDatabase
                ? DarlingWorker.LongQueryTraceServerSeparatelyMonitored(server.Config.Host, others)
                : Array.Empty<string>();

            await DarlingXeSessions.ReconcileLongQueryCompletionsAsync(
                server, runner, enabled: false, LongQueryTracePass.Removal, registrations, separatelyMonitored, createFailureWarned: false, logger, cancellationToken);

            logger.LogInformation("[{Server}] Dropped the long-query trace session of the removed server", name);
        }
        catch (OperationCanceledException)
        {
            logger.LogWarning(
                "[{Server}] The long-query trace session of the removed server was not dropped within {Seconds} seconds; it may remain on the server",
                name, Timeout.TotalSeconds.ToString("0", CultureInfo.InvariantCulture));
        }
        catch (Exception ex)
        {
            logger.LogWarning(
                "[{Server}] Could not drop the long-query trace session of the removed server; it may remain on the server: {Message}", name, ex.Message);
        }
    }

    /// <summary>
    /// This install's agent activity session (#14086). Kept where another registration with a marked login may use it on the same instance
    /// (<paramref name="instanceGuard"/>, given the name of the instance the drop's connection reached, #14115). Drops nothing on an instance
    /// other than the one the last run left it on.
    /// Never throws: a failure is logged, with <paramref name="owner"/> as what the session belonged to.
    /// </summary>
    /// <param name="logOtherInstance">Asked before another instance is logged. Unset, it is.</param>
    /// <returns>False when the session may still be there with no other registration known to keep it, so a later try can drop it.</returns>
    internal static async Task<bool> DropAgentActivitySessionAsync(
        ServerRuntime server,
        DarlingCollectorRunner runner,
        Func<string?, CancellationToken, Task<LongQueryTraceInstanceGuard>> instanceGuard,
        string owner,
        ILogger logger,
        CancellationToken cancellationToken,
        Func<bool>? logOtherInstance = null)
    {
        if (runner.AlwaysOnOwnSessionName(AlwaysOnXeSessionKind.AgentActivity) is not { } sessionName
            || !AgentActivityCollector.Instance.AppliesTo(server.Target))
        {
            return true;
        }

        try
        {
            /* A read that fails is no sign that the session is here, so it throws (#14134). */
            var state = await runner.ReadCollectorStateAsync(server.ServerId, AgentActivityCollector.Instance.Name, cancellationToken);

            /* The registration's own intent, as the create has it: through a listener, another intent reaches another replica (#14086). */
            await using var connection = await (runner.AgentActivityDropConnectionForTests ?? DarlingAgentActivitySession.OpenForDropAsync)(
                server.ConnectionString, cancellationToken);
            var reached = await connection.InstanceNameAsync(cancellationToken);
            if (state.GetValueOrDefault(AgentActivityCollector.InstanceStateKey) is { Length: > 0 } created
                && !string.Equals(created, reached, StringComparison.OrdinalIgnoreCase))
            {
                if (logOtherInstance?.Invoke() != false)
                {
                    logger.LogWarning(
                        "[{Server}] The agent activity XE session of the {Owner} was not dropped: it is on {Created}, and the connection reached {Reached}.",
                        server.Config.DisplayName, owner, created, reached);
                }

                return false;
            }

            var guard = await instanceGuard(reached, cancellationToken);
            if (guard.RemovalSkipReason() is { } skipReason)
            {
                logger.LogInformation("[{Server}] The agent activity XE session of the {Owner} was left in place: {Reason}.", server.Config.DisplayName, owner, skipReason);
                return guard.Kept;
            }

            await connection.ExecuteAsync(AgentActivityXeSession.BuildDropIfExistsSql(sessionName), cancellationToken);
            return true;
        }
        catch (Exception ex)
        {
            logger.LogWarning(
                "[{Server}] Could not drop the agent activity XE session of the {Owner}; it may remain on the server: {Message}", server.Config.DisplayName, owner, ex.Message);
            return false;
        }
    }

    /// <summary>
    /// This install's client-timeout session (#9895) on a server-scoped server. Dropped by its per-install name only, never the
    /// shared <c>PerformanceMonitor_Attention</c> an older install may read. Kept where another registration of this install
    /// with the collector on may use it on the same instance (<paramref name="instanceGuard"/>). Azure SQL Database sessions
    /// drop with the fallbacks. Nothing is opened with no install id. Never throws: a failure is logged, with
    /// <paramref name="owner"/> as what the session belonged to. A session that was not there is not logged, and one that is kept
    /// is logged at <paramref name="keptLevel"/>.
    /// </summary>
    internal static async Task DropAttentionSessionAsync(
        ServerRuntime server,
        DarlingCollectorRunner runner,
        Func<CancellationToken, Task<LongQueryTraceInstanceGuard>> instanceGuard,
        string owner,
        ILogger? logger,
        CancellationToken cancellationToken,
        LogLevel keptLevel = LogLevel.Information)
    {
        var name = server.Config.DisplayName;
        var sessionName = runner.AlwaysOnOwnSessionName(AlwaysOnXeSessionKind.Attention);
        if (sessionName is null || server.Target.IsAzureSqlDb)
        {
            return;
        }

        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            var skipReason = (await instanceGuard(cancellationToken)).RemovalSkipReason();
            if (skipReason is not null)
            {
                logger?.Log(keptLevel, "[{Server}] The client timeout XE session of the {Owner} was left in place: {Reason}.", name, owner, skipReason);
                return;
            }

            /* The registration's own intent, as the create has it: through a listener, another intent reaches another replica (#14086). */
            var connectionString = server.ConnectionString;
            bool dropped;
            if (runner.AttentionSessionDropForTests is { } drop)
            {
                dropped = await drop(connectionString, sessionName, cancellationToken);
            }
            else
            {
                using var connection = new SqlConnection(connectionString);
                await connection.OpenAsync(cancellationToken);
                using var command = new SqlCommand(AlwaysOnXeSessions.BuildAttentionServerDropIfExistsSql(sessionName), connection);
                command.CommandTimeout = 60;
                dropped = await command.ExecuteScalarAsync(cancellationToken) is not null;
            }

            if (dropped || name.Length > 0)
            {
                logger?.LogInformation("[{Server}] This install's client timeout XE session of the {Owner} is dropped", name, owner);
            }
        }
        catch (OperationCanceledException)
        {
            logger?.LogWarning(
                "[{Server}] The client timeout XE session of the {Owner} was not dropped within {Seconds} seconds; it may remain on the server",
                name, owner, Timeout.TotalSeconds.ToString("0", CultureInfo.InvariantCulture));
        }
        catch (Exception ex)
        {
            logger?.LogWarning(
                "[{Server}] Could not drop this install's client timeout XE session of the {Owner}; it may remain on the server: {Message}", name, owner, ex.Message);
        }
    }

    /// <summary>
    /// This install's schema-changes session (#7643), dropped with the server when the store records one there
    /// (<see cref="RemovedLongQueryServer.SchemaSessionRecorded"/>, cleared by the disable path). The session is per install, so
    /// it stays where another registration keeps it with that collector on, by the long-query drop's rules
    /// (<paramref name="instanceGuard"/> built on <paramref name="schemaOn"/> on premises, the kept databases on Azure SQL
    /// Database). Else dropped from the server or each listed database but master. Nothing is opened with no install id.
    /// Never throws: a failure is logged.
    /// </summary>
    internal static async Task<bool> DropSchemaSessionAsync(
        RemovedLongQueryServer removed,
        DarlingCollectorRunner runner,
        IReadOnlyList<MonitoredServer> others,
        Func<int, bool> schemaOn,
        Func<CancellationToken, Task<LongQueryTraceInstanceGuard>> instanceGuard,
        ILogger logger,
        CancellationToken cancellationToken)
    {
        var server = removed.Runtime;
        var name = server.Config.DisplayName;
        var sessionName = SchemaChangesXeSession.TryNameFor(runner.InstallId);
        if (sessionName is null || !removed.SchemaSessionRecorded)
        {
            return true;
        }

        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!server.Target.IsAzureSqlDb)
            {
                var skipReason = (await instanceGuard(cancellationToken)).RemovalSkipReason();
                if (skipReason is not null)
                {
                    logger.LogInformation("[{Server}] The schema-changes XE session was left in place on removal: {Reason}.", name, skipReason);
                    return true;
                }

                await DropSchemaSessionInAsync(server, runner, string.Empty, sessionName, cancellationToken);
                logger.LogInformation("[{Server}] Dropped the schema-changes XE session of the removed server", name);
                return true;
            }

            var registrations = DarlingWorker.LongQueryTraceRegistrations(
                server.Config.Host, others, schemaOn, otherId => runner.DatabaseScopeFor(SchemaObjectsCollector.Instance.Name, otherId));
            var separatelyMonitored = DarlingWorker.LongQueryTraceServerSeparatelyMonitored(server.Config.Host, others);
            var listed = await runner.ListLongQueryTraceDatabasesAsync(server, allDatabases: true, databaseScope: null, cancellationToken);
            var keptElsewhere = LongQueryTraceDatabases.KeptElsewhere(
                server.ServerId.ToString(CultureInfo.InvariantCulture), server.Config.Host, listed, registrations, separatelyMonitored);
            var drop = LongQueryTraceDatabases.Plan(enabled: false, listed, Array.Empty<string>(), separatelyMonitored, keptElsewhere).Drop;
            var allDropped = true;
            foreach (var database in drop)
            {
                cancellationToken.ThrowIfCancellationRequested();
                try
                {
                    await DropSchemaSessionInAsync(server, runner, database, sessionName, cancellationToken);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    allDropped = false;
                    logger.LogWarning(
                        "[{Server}] [{Database}] Could not drop the schema-changes XE session of the removed server; it may remain in the database: {Message}",
                        name, database, ex.Message);
                }
            }

            return allDropped;
        }
        catch (OperationCanceledException)
        {
            logger.LogWarning(
                "[{Server}] The schema-changes XE session of the removed server was not dropped within {Seconds} seconds; it may remain on the server",
                name, Timeout.TotalSeconds.ToString("0", CultureInfo.InvariantCulture));
            return false;
        }
        catch (Exception ex)
        {
            logger.LogWarning(
                "[{Server}] Could not drop the schema-changes XE session of the removed server; it may remain on the server: {Message}", name, ex.Message);
            return false;
        }
    }

    /// <summary>One drop: in <paramref name="database"/> on Azure SQL Database, or the server's own scope for the empty name.</summary>
    private static async Task DropSchemaSessionInAsync(
        ServerRuntime server, DarlingCollectorRunner runner, string database, string sessionName, CancellationToken cancellationToken)
    {
        if (runner.SchemaSessionDropForTests is { } drop)
        {
            await drop(server, database, sessionName, cancellationToken);
            return;
        }

        if (database.Length == 0)
        {
            using var connection = new SqlConnection(DarlingXeSessions.WithoutReadOnlyIntent(server.ConnectionString));
            await connection.OpenAsync(cancellationToken);
            await DarlingSchemaXeSession.DropAsync(connection, sessionName, databaseScoped: false, cancellationToken);
            return;
        }

        using var azure = await runner.OpenAzureDatabaseConnectionAsync(server, database, cancellationToken);
        await DarlingSchemaXeSession.DropAsync(azure, sessionName, databaseScoped: true, cancellationToken);
    }

    /// <summary>
    /// The deadlock and blocked-process sessions this install chose for itself in the removed server's Azure SQL Database
    /// databases (<see cref="AlwaysOnXeChoices.OwnDatabases"/>), dropped by this install's own name unless another registration
    /// of the same logical server reads its own session there. Registrations compare by host, ignoring case and padding, since a
    /// same-named database on another logical server is another database. The shared session is never dropped.
    /// </summary>
    private static async Task DropOwnFallbacksAsync(
        RemovedLongQueryServer removed,
        DarlingCollectorRunner runner,
        IReadOnlyList<MonitoredServer> others,
        ILogger logger,
        CancellationToken cancellationToken)
    {
        var server = removed.Runtime;
        var name = server.Config.DisplayName;
        var ownKey = DarlingAlwaysOnXeSessions.ServerKey(server);
        try
        {
            var hostKey = server.Config.Host.Trim();
            var sameServerKeys = others
                .Where(other => string.Equals(other.Host.Trim(), hostKey, StringComparison.OrdinalIgnoreCase))
                .Select(other => other.ServerId.ToString(CultureInfo.InvariantCulture))
                .ToList();

            foreach (var kind in FallbackKinds)
            {
                var ownName = runner.AlwaysOnOwnSessionName(kind);
                if (ownName is null)
                {
                    continue;
                }

                var keptByOthers = new HashSet<string>(
                    sameServerKeys.SelectMany(key => runner.AlwaysOnChoices.OwnDatabases(key, kind)), StringComparer.OrdinalIgnoreCase);
                foreach (var databaseName in runner.AlwaysOnChoices.OwnDatabases(ownKey, kind).Where(database => !keptByOthers.Contains(database)))
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    try
                    {
                        SqlConnection? connection = null;
                        IAlwaysOnXeDatabase? database = null;
                        try
                        {
                            if (runner.AlwaysOnXeDatabaseForTests is { } open)
                            {
                                database = await open(server, databaseName, cancellationToken);
                            }
                            else if (runner.AlwaysOnXeConnectionForTests is { } openConnection)
                            {
                                database = DarlingAlwaysOnXeSessions.WithReadOnlyIntent(
                                    runner, server, databaseName,
                                    await openConnection(server, databaseName, DarlingXeSessions.LongQueryTraceConnectionString(server, databaseName), cancellationToken));
                            }
                            else
                            {
                                connection = await runner.OpenAzureDatabaseConnectionAsync(server, databaseName, cancellationToken);
                                database = DarlingAlwaysOnXeSessions.WithReadOnlyIntent(
                                    runner, server, databaseName, new DarlingAlwaysOnXeSessions.Database(connection));
                            }

                            /* #4961: for a registration with read-only intent, stopped over its own connection when it runs
                               there, then dropped over a connection without the intent. */
                            await AlwaysOnXeAzureEnsure.DropOwnSessionAsync(database, kind, ownName, cancellationToken);
                        }
                        finally
                        {
                            (database as IDisposable)?.Dispose();
                            connection?.Dispose();
                        }

                        logger.LogInformation("[{Server}] [{Database}] Dropped this install's {Kind} XE session of the removed server", name, databaseName, kind);
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException)
                    {
                        logger.LogWarning(
                            "[{Server}] [{Database}] Could not drop this install's {Kind} XE session of the removed server; it may remain in the database: {Message}",
                            name, databaseName, kind, ex.Message);
                    }
                }
            }
        }
        catch (OperationCanceledException)
        {
            logger.LogWarning(
                "[{Server}] The deadlock and blocked-process XE sessions of the removed server were not all dropped within {Seconds} seconds; some may remain on the server",
                name, Timeout.TotalSeconds.ToString("0", CultureInfo.InvariantCulture));
        }
        finally
        {
            runner.AlwaysOnChoices.Forget(ownKey);
        }
    }
}
