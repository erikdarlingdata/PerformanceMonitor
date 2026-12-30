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
/// none ran. <paramref name="Fault"/> is what kept it from bringing the session in line. <paramref name="Instance"/> is the instance it ran on.
/// </summary>
internal sealed record AgentActivityEnsure(
    AgentActivitySessionStep Step, long? DroppedEvents, string? Finding, string? Note, Exception? Fault, string? Instance = null);

/// <summary>The open connection a drop of the agent activity session runs over (#14086).</summary>
internal interface IAgentActivityDropConnection : IAsyncDisposable
{
    Task<string?> InstanceNameAsync(CancellationToken cancellationToken);

    Task ExecuteAsync(string statement, CancellationToken cancellationToken);
}

/// <summary>Brings this install's agent activity session (#14086) in line with the logins marked on one server.</summary>
internal static class DarlingAgentActivitySession
{
    /// <summary>
    /// Creates, starts or replaces the session. A changed set of logins replaces it, because SQL Server takes no DROP EVENT and ADD EVENT in
    /// one statement or transaction, so an ALTER leaves a gap too. The files stay, and the read goes on from its bookmark.
    /// <paramref name="lastFilters"/> is the filter this registration's last run left, then those of the instance's other registrations.
    /// </summary>
    internal static async Task<AgentActivityEnsure> EnsureAsync(
        SqlConnection connection, string? instance, string displayName, string? sessionName, IReadOnlyList<AgentLogin> logins, IReadOnlyList<string?> lastFilters,
        bool isAwsRds, ILogger? logger, CancellationToken cancellationToken)
    {
        var name = sessionName ?? throw new InvalidOperationException(AgentActivityXeSession.NoSessionNameMessage);
        var loginNames = logins.Select(static l => l.LoginName).ToList();
        var (session, dropped) = await ProbeAsync(connection, name, cancellationToken);
        var file = AgentActivityXeSession.TargetFile(name, isAwsRds);
        var step = AgentActivityXeSession.StepFor(session, file, loginNames);
        var finding = FindingFor(session, file, lastFilters);
        try
        {
            await RunStepAsync(connection, step, name, loginNames, isAwsRds, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            var text = $"The agent activity session does not capture the marked logins, and Darling could not repair it: {ex.Message}";
            return new AgentActivityEnsure(step, dropped, finding is null ? text : finding + " " + text, null, ex, instance);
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

        return new AgentActivityEnsure(step, dropped, finding, note, null, instance);
    }

    /// <summary>Opens the connection of a drop.</summary>
    internal static async Task<IAgentActivityDropConnection> OpenForDropAsync(string connectionString, CancellationToken cancellationToken)
    {
        var connection = new SqlConnection(connectionString);
        try
        {
            await connection.OpenAsync(cancellationToken);
            return new DropConnection(connection);
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }

    private sealed class DropConnection(SqlConnection connection) : IAgentActivityDropConnection
    {
        public Task<string?> InstanceNameAsync(CancellationToken cancellationToken) =>
            DarlingAgentActivitySession.InstanceNameAsync(connection, cancellationToken);

        public Task ExecuteAsync(string statement, CancellationToken cancellationToken) =>
            DarlingAgentActivitySession.ExecuteAsync(connection, statement, cancellationToken);

        public ValueTask DisposeAsync() => connection.DisposeAsync();
    }

    /// <summary>The name and start time of the instance a connection reached (#14115).</summary>
    internal static async Task<ServerEpoch.Stamp> InstanceStampAsync(SqlConnection connection, CancellationToken cancellationToken)
    {
        await using var command = new SqlCommand(AgentActivityXeSession.InstanceStampSql, connection) { CommandTimeout = 60 };
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken) && !reader.IsDBNull(0)
            ? new ServerEpoch.Stamp(reader.IsDBNull(1) ? null : reader.GetDateTime(1), reader.GetString(0))
            : default;
    }

    internal static Task DropAsync(SqlConnection connection, string sessionName, CancellationToken cancellationToken) =>
        ExecuteAsync(connection, AgentActivityXeSession.BuildDropIfExistsSql(sessionName), cancellationToken);

    private static async Task<string?> InstanceNameAsync(SqlConnection connection, CancellationToken cancellationToken)
    {
        await using var command = new SqlCommand(AgentActivityXeSession.InstanceNameSql, connection) { CommandTimeout = 60 };
        return await command.ExecuteScalarAsync(cancellationToken) as string;
    }

    /// <summary>What this registration's last run did not leave. A session as another registration left it is no finding.</summary>
    internal static string? FindingFor(AgentActivitySessionState? session, string targetFile, IReadOnlyList<string?> lastFilters)
    {
        string? Against(string? filter) => AgentActivityXeSession.FindingFor(session, targetFile, AgentActivityXeSession.LoginNamesIn(filter));
        return lastFilters.Skip(1).Any(f => !string.IsNullOrEmpty(f) && Against(f) is null) ? null : Against(lastFilters.Count > 0 ? lastFilters[0] : null);
    }

    /// <summary>The name of the login that has a sid, or null when the instance has none.</summary>
    internal static async Task<string?> LoginNameAsync(string connectionString, byte[] sid, CancellationToken cancellationToken)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken);
        await using var command = new SqlCommand(AgentActivityXeSession.LoginNameSql, connection) { CommandTimeout = 60 };
        command.Parameters.Add(new SqlParameter("@sid", SqlDbType.VarBinary, 85) { Value = sid });
        return await command.ExecuteScalarAsync(cancellationToken) as string;
    }

    /// <summary>The file the running session writes to and the server's time, or null when it does not run.</summary>
    internal static async Task<AgentSessionPosition?> CurrentPositionAsync(string connectionString, string sessionName, CancellationToken cancellationToken)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken);
        await using var command = CatalogCommand(connection, AgentActivityXeSession.CurrentPositionSql, sessionName);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken) && !reader.IsDBNull(0) && AgentLoginPeriod.FileNumber(reader.GetString(0)) is { } file
            ? new AgentSessionPosition(file, reader.GetDateTime(1))
            : null;
    }

    private static SqlCommand CatalogCommand(SqlConnection connection, string sql, string sessionName)
    {
        var command = new SqlCommand(sql, connection) { CommandTimeout = 60 };
        command.Parameters.Add(new SqlParameter("@session_name", SqlDbType.NVarChar, 128) { Value = sessionName });
        return command;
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

    private static async Task<(AgentActivitySessionState? Session, long? DroppedEvents)> ProbeAsync(
        SqlConnection connection, string name, CancellationToken cancellationToken)
    {
        Dictionary<string, string?>? predicates = null;
        var isRunning = false;
        long? dropped = null;
        await using (var command = CatalogCommand(connection, AgentActivityXeSession.ProbeSql, name))
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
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

        if (predicates is null)
        {
            return (null, dropped);
        }

        var targets = new List<string?>();
        await using var targetCommand = CatalogCommand(connection, AgentActivityXeSession.TargetsSql, name);
        await using var targetReader = await targetCommand.ExecuteReaderAsync(cancellationToken);
        while (await targetReader.ReadAsync(cancellationToken))
        {
            targets.Add(targetReader.IsDBNull(0) ? null : targetReader.GetString(0));
        }

        return (new AgentActivitySessionState(predicates, targets, isRunning), dropped);
    }

    private static async Task ExecuteAsync(SqlConnection connection, string statement, CancellationToken cancellationToken)
    {
        await using var command = new SqlCommand(statement, connection) { CommandTimeout = 60 };
        await command.ExecuteNonQueryAsync(cancellationToken);
    }
}
