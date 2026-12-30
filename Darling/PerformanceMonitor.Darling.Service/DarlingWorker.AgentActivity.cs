/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

public sealed partial class DarlingWorker
{
    /// <summary>How long a drop that is not settled waits for its next try: it failed, reached another instance, or an instance name is not known.</summary>
    private static readonly TimeSpan s_agentActivityDropRetry = TimeSpan.FromMinutes(5);

    /// <summary>The removed servers whose session is still on another instance. Only the sweep loop, which also runs the reload, uses it.</summary>
    private readonly Dictionary<int, (ServerRuntime Runtime, DateTime DueUtc)> _removedAgentActivityDrops = new();

    private bool AgentActivityOn(int serverId) =>
        StoreConfigProvider.ResolveSchedule(AgentActivityCollector.Instance.Name, serverId, _scheduleOverrides).Enabled;

    /// <summary>
    /// Drops the agent activity session of a server whose collector is off (#14086), because a collector that is off has no run to do it.
    /// It stays where another enabled registration of the instance has a marked login. Never throws, except on cancellation.
    /// </summary>
    internal async Task DropAgentActivitySessionWhenOffAsync(
        ServerLoopState server, DarlingCollectorRunner runner, DateTime utcNow, CancellationToken cancellationToken)
    {
        if (server.Runtime is not { } runtime || server.Retired || runtime.Target.Engine != CollectorTargetEngine.SqlServer)
        {
            return;
        }

        var serverId = server.Config.ServerId;
        if (AgentActivityOn(serverId))
        {
            server.AgentActivityDropDueUtc = DateTime.MinValue;
            return;
        }

        if (utcNow < server.AgentActivityDropDueUtc)
        {
            return;
        }

        server.AgentActivityDropDueUtc = utcNow + s_agentActivityDropRetry;
        using var budget = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        budget.CancelAfter(DarlingRemovedServerSessions.Timeout);
        var outcome = await DarlingRemovedServerSessions.DropAgentActivitySessionAsync(
            runtime, runner, token => AgentActivityInstanceGuardFor(serverId, _registryState.Read()?.Servers, runner, token), "disabled collector",
            logOtherInstance: !server.AgentActivityOtherInstanceLogged, _logger, budget.Token);
        cancellationToken.ThrowIfCancellationRequested();
        server.AgentActivityOtherInstanceLogged |= outcome == AgentActivityDrop.OtherInstance;
        if (outcome == AgentActivityDrop.Settled)
        {
            server.AgentActivityDropDueUtc = DateTime.MaxValue;
        }
    }

    /// <summary>
    /// Tries again to drop the agent activity sessions of removed servers whose drop reached another instance (#14086). The registration and
    /// its password are gone from the store, so the list ends with the service.
    /// </summary>
    internal async Task RetryRemovedAgentActivityDropsAsync(DarlingCollectorRunner runner, DateTime utcNow, CancellationToken cancellationToken)
    {
        foreach (var (serverId, pending) in _removedAgentActivityDrops.ToList())
        {
            var remaining = _registryState.Read()?.Servers;
            if (remaining?.Any(server => server.ServerId == serverId) == true)
            {
                /* Added again: the session belongs to that registration's runs. */
                _removedAgentActivityDrops.Remove(serverId);
                continue;
            }

            if (utcNow < pending.DueUtc)
            {
                continue;
            }

            _removedAgentActivityDrops[serverId] = pending with { DueUtc = utcNow + s_agentActivityDropRetry };
            using var budget = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            budget.CancelAfter(DarlingRemovedServerSessions.Timeout);
            var outcome = await DarlingRemovedServerSessions.DropAgentActivitySessionAsync(
                pending.Runtime, runner, token => AgentActivityInstanceGuardFor(serverId, remaining, runner, token), "removed server",
                logOtherInstance: false, _logger, budget.Token);
            if (outcome == AgentActivityDrop.Settled)
            {
                _removedAgentActivityDrops.Remove(serverId);
            }
        }
    }

    /// <summary>The instance guard of the agent activity session (#14086): a registration keeps it with the collector on and a marked login.</summary>
    private async Task<LongQueryTraceInstanceGuard> AgentActivityInstanceGuardFor(
        int serverId, IReadOnlyList<MonitoredServer>? live, DarlingCollectorRunner runner, CancellationToken cancellationToken)
    {
        var marks = (await AgentIdentityStore.ListAsync(runner.Store, ServiceCommandDeadlines.CollectionSweepSeconds, cancellationToken))
            .Where(static m => m.Identity.Kind == AgentIdentity.Login).ToList();
        return await LongQueryTraceInstanceGuardFor(
            serverId, live,
            otherId => marks.Any(m => m.ServerId is null || m.ServerId == otherId) && AgentActivityOn(otherId),
            (otherId, carrier) => runner.GetCollectorStateAsync(otherId, carrier, cancellationToken));
    }
}
