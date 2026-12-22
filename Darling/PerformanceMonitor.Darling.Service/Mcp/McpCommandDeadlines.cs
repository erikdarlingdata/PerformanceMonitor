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
/// Explicit command deadlines for the MCP and web read surface (#2874). Npgsql's default surfaces as
/// <c>Exception while reading from stream</c>, which reads as a network fault (#2810, #2871, #2796).
///
/// <para>The role-level <c>statement_timeout</c> set from <c>compose_statement_timeout_seconds</c> is not enough: a
/// bring-your-own PostgreSQL may have none (and as owner none applies, #3914), an operator can raise it to 600 s for one
/// view, and a role <c>SET</c> only takes effect on new sessions, so pooled connections keep the old ceiling.</para>
///
/// <para>MCP tools take no <c>CancellationToken</c>, so there the deadline is the only bound. A held pooled connection is a
/// <c>postgres.exe</c> process, so longer holds mean more spawns (#2901).</para>
///
/// <para>Shipped reads take a fixed constant. The composed-query runner takes the operator's configured value.</para>
/// </summary>
internal static class McpCommandDeadlines
{
    /// <summary>
    /// Deadline for the shipped-shape commands under <c>Mcp/</c> and <see cref="CustomViewStore"/>, including their single-row
    /// config writes. See <see cref="StorageCommandDeadlines.McpReadSeconds"/>.
    ///
    /// <para>Deliberately above the role's server-side ceiling (#4442), so the server timeout fires first: <c>57014</c> names
    /// the cause, while Npgsql's own deadline looks like a network fault (#2826). <c>McpReadCommandTimeoutTests</c> pins the
    /// direction.</para>
    /// </summary>
    internal const int ReadSeconds = StorageCommandDeadlines.ComposedReadSeconds;

    /// <summary>
    /// The composed-query deadline when the configured value cannot be read: the shipped default (#4442). Any lookup failure
    /// (row not seeded, pre-V78 store, missing grant) falls to this smaller value, never a larger one. Cancellation is
    /// re-thrown.
    /// </summary>
    internal const int ComposedQueryFallbackSeconds = 60;

    /// <summary>
    /// Deadline for the composed-query runner, which runs operator-authored SQL, so the operator's
    /// <c>compose_statement_timeout_seconds</c> bounds it rather than <see cref="ReadSeconds"/>.
    ///
    /// <para>Read from the store on each run, not cached or plumbed from the host, because the knob is hot-swappable (#2918)
    /// and the MCP tool has only the data source.</para>
    ///
    /// <para>Clamped by <see cref="StoreConfigProvider.ClampComposeStatementTimeoutSeconds"/> so a hand-edited row cannot widen
    /// it. Null or non-positive maps to <see cref="ComposedQueryFallbackSeconds"/>.</para>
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
