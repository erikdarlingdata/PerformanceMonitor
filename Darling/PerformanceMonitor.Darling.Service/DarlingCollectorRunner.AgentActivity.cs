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
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Service;

public sealed partial class DarlingCollectorRunner
{
    /// <summary>
    /// Brings the agent activity session in line before the read and returns the run's note (#14086). What it found is stored at once, so the
    /// self-alert sees it when this run fails.
    /// </summary>
    private async Task<string?> EnsureAgentActivityAsync(ServerRuntime server, CollectorContext context, CancellationToken cancellationToken)
    {
        if (context.AgentLogins.Count == 0)
        {
            /* The read drops the session, so a later mark must not find it missing. */
            await SaveAgentActivityStateAsync(server.ServerId, context, new() { [AgentActivityCollector.FilterStateKey] = string.Empty }, cancellationToken);
            return null;
        }

        var ensure = await DarlingAgentActivitySession.EnsureAsync(
            server.ConnectionString, server.Config.DisplayName, context.AlwaysOnSessionName, context.AgentLogins,
            context.State.GetValueOrDefault(AgentActivityCollector.FilterStateKey), server.Target.IsAwsRds, _logger, cancellationToken);
        await SaveAgentActivityStateAsync(server.ServerId, context, StateAfter(ensure, context, DateTime.UtcNow), cancellationToken);
        if (ensure.Fault is { } fault)
        {
            ExceptionDispatchInfo.Throw(fault);
        }

        if (ensure.DroppedEvents is { } dropped)
        {
            context.Measure(AgentActivityCollector.DroppedEventsMeasurement, dropped);
        }

        return ensure.Note;
    }

    /// <summary>The filter an ensure left the session with, and the finding when it has news.</summary>
    internal static Dictionary<string, string> StateAfter(AgentActivityEnsure ensure, CollectorContext context, DateTime nowUtc)
    {
        var state = new Dictionary<string, string>(StringComparer.Ordinal);
        if (ensure.Fault is null)
        {
            state[AgentActivityCollector.FilterStateKey] = AgentActivityXeSession.BuildPredicate(context.AgentLogins.Select(static l => l.LoginName));
        }

        var stored = AgentActivityFinding.Parse(context.State.GetValueOrDefault(AgentActivityCollector.FindingStateKey));
        if (AgentActivityFinding.After(stored, ensure.Finding, ensure.Fault is not null, nowUtc) is { } finding)
        {
            state[AgentActivityCollector.FindingStateKey] = finding.ToString();
        }

        return state;
    }

    private Task SaveAgentActivityStateAsync(int serverId, CollectorContext context, Dictionary<string, string> state, CancellationToken cancellationToken)
    {
        /* Nearly every run leaves the state as it is, and then writes none. */
        foreach (var (key, value) in state)
        {
            if ((context.State.GetValueOrDefault(key) ?? string.Empty) == value)
            {
                state.Remove(key);
            }
        }

        return SaveCollectorStateAsync(serverId, AgentActivityCollector.Instance.Name, state, cancellationToken);
    }
}
