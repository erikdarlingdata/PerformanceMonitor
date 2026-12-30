/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Service;

/// <summary>Brings this install's agent activity session (#14086) in line with the logins marked on one server.</summary>
internal static class DarlingAgentActivitySession
{
    /// <summary>
    /// Creates, starts or replaces the session. A failure goes to the caller, so the run records it. A changed set of logins replaces
    /// the session, because a predicate cannot change in place. The files stay, and the read goes on from its bookmark.
    /// </summary>
    internal static async Task<AgentActivitySessionStep> EnsureAsync(
        string connectionString, string displayName, string? sessionName, IReadOnlyList<AgentLogin> logins, bool isAwsRds, ILogger? logger, CancellationToken cancellationToken)
    {
        var name = sessionName ?? throw new InvalidOperationException(AgentActivityXeSession.NoSessionNameMessage);
        var loginNames = logins.Select(static l => l.LoginName).ToList();
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken);

        var (predicates, isRunning) = await ProbeAsync(connection, name, cancellationToken);
        var step = AgentActivityXeSession.StepFor(predicates, isRunning, loginNames);

        /* Built before the drop: a set of logins that is too long throws, and the session that exists keeps running. */
        var create = AgentActivityXeSession.BuildCreateSql(name, loginNames, isAwsRds);
        switch (step)
        {
            case AgentActivitySessionStep.None:
                return step;
            case AgentActivitySessionStep.Start:
                await ExecuteAsync(connection, AgentActivityXeSession.BuildStartSql(name), cancellationToken);
                logger?.LogInformation("[{Server}] The agent activity XE session was stopped and has been started", displayName);
                return step;
            case AgentActivitySessionStep.Recreate:
                await ExecuteAsync(connection, AgentActivityXeSession.BuildDropIfExistsSql(name), cancellationToken);
                break;
            default:
                break;
        }

        await ExecuteAsync(connection, create, cancellationToken);
        await ExecuteAsync(connection, AgentActivityXeSession.BuildStartSql(name), cancellationToken);
        if (step == AgentActivitySessionStep.Recreate)
        {
            logger?.LogWarning("[{Server}] Replaced the agent activity XE session because the marked logins changed. Statements that ran while it was replaced are not recorded", displayName);
        }
        else
        {
            logger?.LogInformation("[{Server}] Created and started the agent activity XE session", displayName);
        }

        return step;
    }

    private static async Task<(Dictionary<string, string?>? Predicates, bool IsRunning)> ProbeAsync(SqlConnection connection, string name, CancellationToken cancellationToken)
    {
        await using var command = new SqlCommand(AgentActivityXeSession.ProbeSql, connection) { CommandTimeout = 60 };
        command.Parameters.Add(new SqlParameter("@session_name", SqlDbType.NVarChar, 128) { Value = name });
        Dictionary<string, string?>? predicates = null;
        var isRunning = false;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            predicates ??= new Dictionary<string, string?>(StringComparer.Ordinal);
            isRunning = reader.GetBoolean(0);
            if (!reader.IsDBNull(1))
            {
                predicates[reader.GetString(1)] = reader.IsDBNull(2) ? null : reader.GetString(2);
            }
        }

        return (predicates, isRunning);
    }

    private static async Task ExecuteAsync(SqlConnection connection, string statement, CancellationToken cancellationToken)
    {
        await using var command = new SqlCommand(statement, connection) { CommandTimeout = 60 };
        await command.ExecuteNonQueryAsync(cancellationToken);
    }
}
