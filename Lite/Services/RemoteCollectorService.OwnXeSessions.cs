/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Models;

namespace PerformanceMonitorLite.Services;

public partial class RemoteCollectorService
{
    /* A copy of the definition each server's last pass worked with, by connection id, and whether that server takes Extended
       Events sessions at all. An edit keeps the id and changes the listed object in place. In memory. */
    private readonly ConcurrentDictionary<string, (ServerConnection Definition, bool TakesXeSessions)> _lastPassDefinitions = new();

    /* The servers whose client-timeout session is known to be gone while its collector is off. */
    private readonly ConcurrentDictionary<string, bool> _attentionDroppedWhileOff = new();

    /* The failed drops of that session: every pass up to the cap, then hourly. The first failure of a run is a warning. */
    private readonly ConcurrentDictionary<string, LongQueryTraceDropRetry> _attentionDropRetry = new();
    private readonly ConcurrentDictionary<string, bool> _attentionDropWarned = new();

    /// <summary>
    /// The part of a pass over one server that runs whether or not any collector is due: this install's own Extended Events
    /// sessions follow the server's definition and its collectors' settings.
    /// </summary>
    internal async Task ReconcileOwnXeSessionsAsync(ServerConnection server, CancellationToken cancellationToken = default)
    {
        await DropOwnXeSessionsOfMovedServerAsync(server, cancellationToken);
        await ReconcileLongQueryCompletionsXeSessionAsync(server, cancellationToken);
        await DropAttentionSessionWhileOffAsync(server, cancellationToken);
    }

    /// <summary>Whether two definitions of one server connect to different places: another server name or read-only intent.</summary>
    private static bool IsMoved(ServerConnection before, ServerConnection after) =>
        before.ReadOnlyIntent != after.ReadOnlyIntent
        || !IsSameHost(before, after);

    private static bool IsSameHost(ServerConnection before, ServerConnection after) =>
        LeftHostConnections.IsSameHost(before.ServerName, after.ServerName);

    /// <summary>The registered definition of this server when it has moved away from the given one, otherwise null.</summary>
    private ServerConnection? MovedDefinitionOf(ServerConnection server) =>
        _serverManager.GetServerById(server.Id) is { } current && IsMoved(server, current) ? current : null;

    /// <summary>
    /// The live engine edition for this definition. The connection status is kept by id, so after a move to another host it
    /// describes the new one: the old definition gets 0, and is judged by the edition remembered under its own name.
    /// </summary>
    private int LiveEngineEditionFor(ServerConnection server) =>
        _serverManager.GetServerById(server.Id) is { } current && !IsSameHost(server, current)
            ? 0
            : _serverManager.GetConnectionStatus(server.Id).SqlEngineEdition;

    /// <summary>
    /// Drops this install's own sessions on the host a server was edited away from (#14258), with the removal's drops, guards and
    /// time limit. One attempt, failures logged by the drops. The new host then starts with no state from the old one.
    /// </summary>
    private async Task DropOwnXeSessionsOfMovedServerAsync(ServerConnection server, CancellationToken cancellationToken)
    {
        if (IsRemovalBegun(server))
        {
            return;
        }

        var known = _lastPassDefinitions.TryGetValue(server.Id, out var last);
        var current = server.CopyForEdit();
        _lastPassDefinitions[server.Id] = (current, !_serverManager.GetConnectionStatus(server.Id).IsAwsRdsWebOrExpress);

        /* Taken on every pass, so none outlives the pass it was kept for. */
        var leftHost = _serverManager.TakeLeftHostDefinition(server.Id, known ? last.Definition.ServerName : null, current.ServerName);
        if (!known || !IsMoved(last.Definition, current))
        {
            return;
        }

        /* With only the read-only intent changed, Azure SQL Database has the same databases, and their sessions stay in use. */
        var sameDatabases = IsSameHost(last.Definition, current)
            && _engineEditions.IsAzureSqlDatabase(last.Definition, LiveEngineEditionFor(last.Definition));
        if (last.TakesXeSessions && !sameDatabases)
        {
            AppLogger.Info("XeSession", $"[{server.DisplayName}] The server now points at {server.ServerNameDisplay}: dropping this install's XE sessions on {last.Definition.ServerNameDisplay}");
            using var limit = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            limit.CancelAfter(LongQueryTraceRemovalTimeout);

            /* Without a kept definition the drops resolve the last one through the confirmed-host check, which refuses a left host. */
            await DropOwnXeSessionsOfLeftServerAsync(leftHost ?? last.Definition, limit.Token);
        }

        _longQueryTraceApplied.TryRemove(server.Id, out _);
        _longQueryTraceDropRetry.TryRemove(server.Id, out _);
        _longQueryTraceReadOnlyRefused.TryRemove(server.Id, out _);
        _longQueryTraceFault.TryRemove(server.Id, out _);
        _longQueryTraceFaultLogged.TryRemove(server.Id, out _);
        _longQueryTraceCreateWarned.TryRemove(server.Id, out _);
        _attentionDefinitionReplaced.TryRemove(server.Id, out _);
        _attentionDroppedWhileOff.TryRemove(server.Id, out _);
        _attentionDropRetry.TryRemove(server.Id, out _);
        _attentionDropWarned.TryRemove(server.Id, out _);

        /* The drops log a cancellation and return, so a pass that is being stopped ends here. */
        cancellationToken.ThrowIfCancellationRequested();
    }

    /// <summary>
    /// Drops this install's own client-timeout session while its collector is off (#14258), once per server and run of the app,
    /// and again after the collector was on. Never the shared session. Kept where another registration of this install uses it.
    /// A failure never fails the pass.
    /// </summary>
    private async Task DropAttentionSessionWhileOffAsync(ServerConnection server, CancellationToken cancellationToken)
    {
        if (IsRemovalBegun(server)
            || _attentionDroppedWhileOff.ContainsKey(server.Id)
            || _serverManager.GetConnectionStatus(server.Id).IsAwsRdsWebOrExpress
            || (_scheduleManager.GetScheduleForServer(server.Id, "attention")?.Enabled ?? false)
            || AlwaysOnOwnSessionName(AlwaysOnXeSessionKind.Attention) is not { } sessionName)
        {
            return;
        }

        var utcNow = LongQueryTraceUtcNowForTests?.Invoke() ?? DateTime.UtcNow;
        var retry = _attentionDropRetry.GetOrAdd(server.Id, _ => new LongQueryTraceDropRetry());
        if (retry.NextAttemptUtc is { } next && utcNow < next)
        {
            return;
        }

        try
        {
            if (_engineEditions.IsAzureSqlDatabase(server, LiveEngineEditionFor(server)))
            {
                var listed = await ListEveryLongQueryTraceDatabaseAsync(server, cancellationToken);

                /* Unlike the long-query trace, a server entry's attention collector also reads databases that have their own entry. */
                var kept = LongQueryTraceDatabases.KeptElsewhere(
                    server.Id,
                    server.ServerName,
                    listed,
                    LongQueryTraceRegistrationsFor(server, "attention"),
                    separatelyMonitored: Array.Empty<string>());
                var plan = LongQueryTraceDatabases.Plan(enabled: false, listed, Array.Empty<string>(), SeparatelyMonitoredDatabasesFor(server), kept);
                await LongQueryTraceDatabases.DropEachAsync(
                    plan.Drop,
                    (databaseName, token) => DropAttentionSessionInDatabaseAsync(server, databaseName, sessionName, token),
                    (databaseName, ex) => LogAttentionDropFailure(server, $"[{server.DisplayName}] [{databaseName}] Could not drop this install's client timeout XE session: {ex.Message}"),
                    createNote: null,
                    cancellationToken);
            }
            else if ((await LongQueryTraceInstanceGuardFor(server, cancellationToken, "attention")).Kept)
            {
                AppLogger.Info("XeSession", $"[{server.DisplayName}] Client timeout XE session left in place: another registration of this install keeps it on the same instance");
            }
            else
            {
                await DropAttentionSessionOnServerAsync(server, sessionName, cancellationToken);
                AppLogger.Info("XeSession", $"[{server.DisplayName}] Client timeout XE session reconciled OFF (collector disabled)");
            }

            _attentionDroppedWhileOff[server.Id] = true;
            retry.Reset();
            _attentionDropWarned.TryRemove(server.Id, out _);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            retry.RecordFailure(string.Empty, utcNow);
            var line = $"[{server.DisplayName}] Could not drop this install's client timeout XE session after its collector was turned off. A later pass tries again: {(ex as LongQueryTraceDropException)?.InnerException?.Message ?? ex.Message}";
            LogAttentionDropFailure(server, line);
            _attentionDropWarned[server.Id] = true;
        }
    }

    /// <summary>The first failed attempt of a run is a warning, the repeats are Debug.</summary>
    private void LogAttentionDropFailure(ServerConnection server, string line)
    {
        if (_attentionDropWarned.ContainsKey(server.Id))
        {
            AppLogger.Debug("XeSession", line);
        }
        else
        {
            AppLogger.Warn("XeSession", line);
        }
    }

    /// <summary>
    /// Drops this install's own client-timeout session in one Azure SQL Database database, where it exists. The database then
    /// reads the shared session, until an ensure chooses again.
    /// </summary>
    private async Task DropAttentionSessionInDatabaseAsync(ServerConnection server, string databaseName, string sessionName, CancellationToken cancellationToken)
    {
        SqlConnection? connection = null;
        IAlwaysOnXeDatabase? database = null;
        try
        {
            database = await OpenAlwaysOnXeDatabaseAsync(server, databaseName, c => connection = c, cancellationToken);
            if (await database.ReadCatalogAsync(AlwaysOnXeSessionKind.Attention, sessionName, cancellationToken) != AlwaysOnXeCatalog.Missing)
            {
                await AlwaysOnXeAzureEnsure.DropOwnSessionAsync(database, AlwaysOnXeSessionKind.Attention, sessionName, cancellationToken);
                AppLogger.Info("XeSession", $"[{server.DisplayName}] [{databaseName}] Dropped this install's client timeout XE session: its collector is off");
            }

            _alwaysOnChoices.Set(server.Id, databaseName, AlwaysOnXeSessionKind.Attention, AlwaysOnXeChoice.Shared);
        }
        finally
        {
            (database as IDisposable)?.Dispose();
            connection?.Dispose();
        }
    }

    /// <summary>Drops this install's own client-timeout session on a server-scoped engine, if it exists.</summary>
    private async Task DropAttentionSessionOnServerAsync(ServerConnection server, string sessionName, CancellationToken cancellationToken)
    {
        if (AttentionSessionDropOverrideForTests is { } drop)
        {
            await drop(server, sessionName, cancellationToken);
            return;
        }

        using var connection = await CreateConnectionAsync(server, cancellationToken);
        using var command = new SqlCommand(AlwaysOnXeSessions.BuildAttentionServerDropIfExistsSql(sessionName), connection);
        command.CommandTimeout = CommandTimeoutSeconds;
        await command.ExecuteNonQueryAsync(cancellationToken);
    }
}
