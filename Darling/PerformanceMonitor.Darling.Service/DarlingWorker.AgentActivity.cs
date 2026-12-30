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
    /// <summary>How long a drop that is not settled waits for its next try: a failed one, one that reached another instance, or one with an instance name not known.</summary>
    private static readonly TimeSpan s_agentActivityDropRetry = TimeSpan.FromMinutes(5);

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
            server.AgentActivityOtherInstanceLogged = false;
            return;
        }

        if (utcNow < server.AgentActivityDropDueUtc)
        {
            return;
        }

        server.AgentActivityDropDueUtc = utcNow + s_agentActivityDropRetry;
        using var budget = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        budget.CancelAfter(DarlingRemovedServerSessions.Timeout);
        if (!await DarlingRemovedServerSessions.DropAgentActivitySessionAsync(
            runtime, runner, (reached, token) => AgentActivityInstanceGuardFor(serverId, reached, _registryState.Read()?.Servers, runner, token), "disabled collector", _logger, budget.Token,
            logOtherInstance: () =>
            {
                var isFirst = !server.AgentActivityOtherInstanceLogged;
                server.AgentActivityOtherInstanceLogged = true;
                return isFirst;
            }))
        {
            return;
        }

        try
        {
            /* A run after the collector is on again must not find the dropped session missing, nor raise an old finding. */
            await runner.SaveCollectorStateAsync(
                serverId, AgentActivityCollector.Instance.Name,
                new Dictionary<string, string>
                {
                    [AgentActivityCollector.FilterStateKey] = string.Empty,
                    [AgentActivityCollector.FindingStateKey] = string.Empty,
                    [AgentActivityCollector.InstanceStateKey] = string.Empty,
                },
                cancellationToken);
            server.AgentActivityDropDueUtc = DateTime.MaxValue;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning("[{Server}] Could not clear the state of the disabled agent activity collector: {Message}", server.Config.DisplayName, ex.Message);
        }
    }

    /// <summary>
    /// The guard of the agent activity session on the instance a drop reached (#14086, #14115): a registration keeps it with the collector on
    /// and a marked login. Every instance stamp of a registration counts, as in a run.
    /// </summary>
    private async Task<LongQueryTraceInstanceGuard> AgentActivityInstanceGuardFor(
        int serverId, string? reached, IReadOnlyList<MonitoredServer>? live, DarlingCollectorRunner runner, CancellationToken cancellationToken)
    {
        var marks = (await AgentIdentityStore.ListAsync(runner.Store, ServiceCommandDeadlines.CollectionSweepSeconds, cancellationToken))
            .Where(static m => m.Identity.Kind == AgentIdentity.Login).ToList();
        var keepers = new List<LongQueryTraceInstance>();
        foreach (var other in (live ?? []).Where(o =>
            o.ServerId != serverId && !o.IsPostgres && AgentActivityOn(o.ServerId) && marks.Any(m => m.ServerId is null || m.ServerId == o.ServerId)))
        {
            var names = new List<string?>();
            foreach (var carrier in ServerEpoch.IdentityCarrierCollectors)
            {
                names.Add(ServerEpoch.LastKnownName(await runner.GetCollectorStateAsync(other.ServerId, carrier, cancellationToken)));
            }

            var own = await runner.GetCollectorStateAsync(other.ServerId, AgentActivityCollector.Instance.Name, cancellationToken);
            names.Add(ServerEpoch.TryParse(own.GetValueOrDefault(AgentActivityCollector.StampStateKey), out var stamp) ? stamp.Name : null);
            var known = names.Where(static n => !string.IsNullOrWhiteSpace(n)).ToList();
            keepers.AddRange((known.Count > 0 ? known : [null]).Select(static n => new LongQueryTraceInstance(Enabled: true, TraceOn: true, n)));
        }

        return new LongQueryTraceInstanceGuard(reached, keepers);
    }
}
