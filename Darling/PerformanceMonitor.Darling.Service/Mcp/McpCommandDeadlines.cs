/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Explicit command deadlines for the MCP and web reads (#2874). Npgsql's 30 s default surfaces as
/// <c>Exception while reading from stream</c>, which reads as a network fault (#2810).
/// <para>The role <c>statement_timeout</c> is not enough: a bring-your-own store or owner login may have none (#3914),
/// an operator can raise it for every <c>mcp</c> statement, and a role <c>SET</c> only reaches new sessions. MCP calls
/// carry no <c>CancellationToken</c>, so there the deadline is the only bound.</para>
/// <para>Shipped reads take a constant. The composed-query runner follows the operator's setting.</para>
/// </summary>
internal static class McpCommandDeadlines
{
    /// <summary>
    /// The deadline for the shipped-shape commands under <c>Mcp/</c> and <see cref="CustomViewStore"/>, including its
    /// single-row config writes.
    /// <para>Above the managed role's ceiling on purpose (#4442): the server's <c>57014</c> names the cause, while
    /// Npgsql's own deadline reads as a network fault (#2826). <c>McpReadCommandTimeoutTests</c> pins this.</para>
    /// </summary>
    internal const int ReadSeconds = StorageCommandDeadlines.ComposedReadSeconds;

    /// <summary>The longest a text match of <c>find_queries_by_text</c> runs on after the call that started it has answered
    /// (#14120, <see cref="QueryTextMatchReads"/>). No caller waits for it that long.</summary>
    internal const int TextMatchSeconds = 120;

    /// <summary>
    /// The composed-query deadline when the configured value cannot be read (#4442). Any lookup failure lands on this
    /// smaller value, never a larger one. Cancellation is re-thrown.
    /// </summary>
    internal const int ComposedQueryFallbackSeconds = 60;

    /// <summary>
    /// The composed-query deadline, from <c>compose_statement_timeout_seconds</c>: it runs operator SQL, so the operator's
    /// bound applies. Read from the store per run, not cached or plumbed from the host, because it is hot-swappable
    /// (#2918). Clamped so a hand-edited row cannot exceed the role setting.
    /// </summary>
    internal static async Task<int> ResolveComposedQuerySecondsAsync(
        NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        try
        {
            await using var command = postgres.CreateCommand(ComposeDeadlineSql);
            command.CommandTimeout = ReadSeconds;
            var value = await command.ExecuteScalarAsync(cancellationToken);

            return StoreConfigProvider.ClampComposeStatementTimeoutSeconds(value is int seconds ? seconds : 0);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return ComposedQueryFallbackSeconds;
        }
    }

    /// <summary>
    /// Schema-qualified, like <c>DarlingManagedRoles</c>' read of the same column: the least-privilege pools carry a
    /// <c>collect,config</c> search path, but this read also runs on paths where that cannot be assumed.
    /// </summary>
    private const string ComposeDeadlineSql =
        "SELECT compose_statement_timeout_seconds FROM config.config_service WHERE id = 1";
}
