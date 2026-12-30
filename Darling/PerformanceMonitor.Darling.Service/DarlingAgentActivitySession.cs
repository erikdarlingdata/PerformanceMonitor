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

/// <summary>
/// What one ensure found and did (#14086). <paramref name="DroppedEvents"/> is the count of the session that ran before it, and null when
/// none ran. <paramref name="Fault"/> is what kept it from bringing the session in line.
/// </summary>
internal sealed record AgentActivityEnsure(AgentActivitySessionStep Step, long? DroppedEvents, string? Finding, string? Note, Exception? Fault);

/// <summary>Brings this install's agent activity session (#14086) in line with the logins marked on one server.</summary>
internal static class DarlingAgentActivitySession
{
    /// <summary>
    /// Creates, starts or replaces the session. A changed set of logins replaces it, because SQL Server takes no DROP EVENT and ADD EVENT in
    /// one statement or transaction, so an ALTER leaves a gap too. The files stay, and the read goes on from its bookmark.
    /// </summary>
    internal static async Task<AgentActivityEnsure> EnsureAsync(
        string connectionString, string displayName, string? sessionName, IReadOnlyList<AgentLogin> logins, string? lastFilter, bool isAwsRds, ILogger? logger,
        CancellationToken cancellationToken)
    {
        var name = sessionName ?? throw new InvalidOperationException(AgentActivityXeSession.NoSessionNameMessage);
        var loginNames = logins.Select(static l => l.LoginName).ToList();
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken);

        var (predicates, isRunning, dropped) = await ProbeAsync(connection, name, cancellationToken);
        var step = AgentActivityXeSession.StepFor(predicates, isRunning, loginNames);
        var finding = AgentActivityXeSession.FindingFor(predicates, isRunning, AgentActivityXeSession.LoginNamesIn(lastFilter));
        try
        {
            await RunStepAsync(connection, step, name, loginNames, isAwsRds, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            var text = $"The agent activity session does not capture the marked logins, and Darling could not repair it: {ex.Message}";
            return new AgentActivityEnsure(step, dropped, finding is null ? text : finding + " " + text, null, ex);
        }

        var note = step switch
        {
            AgentActivitySessionStep.None => null,
            _ when finding is not null => finding + " Darling repaired it at this run. Statements that ran in between are not recorded.",
            AgentActivitySessionStep.Recreate =>
                "The agent activity capture restarted because the marked logins changed. Statements that ran while the session was replaced are not recorded.",
            AgentActivitySessionStep.Start => "The agent activity session was stopped and has been started. Statements that ran in between are not recorded.",
            _ => null,
        };
        if (note is not null)
        {
            logger?.LogWarning("[{Server}] {Note}", displayName, note);
        }
        else if (step == AgentActivitySessionStep.Create)
        {
            logger?.LogInformation("[{Server}] Created and started the agent activity XE session", displayName);
        }

        return new AgentActivityEnsure(step, dropped, finding, note, null);
    }

    private static async Task RunStepAsync(
        SqlConnection connection, AgentActivitySessionStep step, string name, List<string> loginNames, bool isAwsRds, CancellationToken cancellationToken)
    {
        if (step is AgentActivitySessionStep.Create or AgentActivitySessionStep.Recreate)
        {
            /* Built before the drop: a set of logins that is too long throws, and the session that exists keeps running. */
            var create = AgentActivityXeSession.BuildCreateSql(name, loginNames, isAwsRds);
            if (step == AgentActivitySessionStep.Recreate)
            {
                await ExecuteAsync(connection, AgentActivityXeSession.BuildDropIfExistsSql(name), cancellationToken);
            }

            await ExecuteAsync(connection, create, cancellationToken);
        }

        if (step != AgentActivitySessionStep.None)
        {
            await ExecuteAsync(connection, AgentActivityXeSession.BuildStartSql(name), cancellationToken);
        }
    }

    private static async Task<(Dictionary<string, string?>? Predicates, bool IsRunning, long? DroppedEvents)> ProbeAsync(
        SqlConnection connection, string name, CancellationToken cancellationToken)
    {
        await using var command = new SqlCommand(AgentActivityXeSession.ProbeSql, connection) { CommandTimeout = 60 };
        command.Parameters.Add(new SqlParameter("@session_name", SqlDbType.NVarChar, 128) { Value = name });
        Dictionary<string, string?>? predicates = null;
        var isRunning = false;
        long? dropped = null;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            predicates ??= new Dictionary<string, string?>(StringComparer.Ordinal);
            isRunning = reader.GetBoolean(0);
            dropped = reader.IsDBNull(3) ? null : reader.GetInt64(3);
            if (!reader.IsDBNull(1))
            {
                predicates[reader.GetString(1)] = reader.IsDBNull(2) ? null : reader.GetString(2);
            }
        }

        return (predicates, isRunning, dropped);
    }

    private static async Task ExecuteAsync(SqlConnection connection, string statement, CancellationToken cancellationToken)
    {
        await using var command = new SqlCommand(statement, connection) { CommandTimeout = 60 };
        await command.ExecuteNonQueryAsync(cancellationToken);
    }
}
