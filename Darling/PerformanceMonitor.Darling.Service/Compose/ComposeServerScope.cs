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
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Service.Mcp;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// #5525: finds the scoped names with no registry row, so the compiler can still match them on the row's stored <c>server_name</c>.
/// See <see cref="ComposeCompiler.ServerScope"/> and <see cref="ComposeRunContext.UnregisteredServers"/>.
/// </summary>
internal static class ComposeServerScope
{
    /// <summary>
    /// #5633 item 17: maps each scoped name to the registry's stored <c>server_name</c> by exact match (stored, then display name).
    /// No partial tier: "SQL01" would become "SQL01-DR" and show another server's rows. A name with no exact match stays as
    /// written (#5525, or the unknown-server answer), one matching several servers is refused, and a registry fault leaves the scope alone.
    /// </summary>
    public static async Task<(List<string>? Scope, string? Refusal)> ResolveNamesAsync(
        NpgsqlDataSource postgres, List<string>? scope, CancellationToken cancellationToken, ILogger? logger = null)
    {
        if (scope is not { Count: > 0 })
        {
            return (scope, null);
        }

        var (servers, fault) = await LoadAllOrFaultAsync(postgres, cancellationToken);
        if (fault is not null)
        {
            logger?.LogWarning("Compose server-scope resolution skipped: {Fault}", fault);
            return (scope, null);
        }

        return ResolveNames(scope, servers);
    }

    /// <summary>#5633 review L1: every registered server, enabled or not. The exact-name test must see a disabled registration whose
    /// history is still stored, or an enabled server's display name could take its name. Parameter-free, like
    /// <see cref="DarlingServerResolver.LoadEnabledServersSql"/>.</summary>
    internal const string LoadAllServersSql = @"
SELECT server_id, server_name, display_name
FROM servers
ORDER BY server_name";

    private static async Task<(List<RegisteredServer> Servers, string? Fault)> LoadAllOrFaultAsync(
        NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        try
        {
            var servers = new List<RegisteredServer>();
            await using var command = postgres.CreateCommand(LoadAllServersSql);
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                servers.Add(new RegisteredServer(
                    reader.GetInt32(0), reader.GetString(1), reader.IsDBNull(2) ? null : reader.GetString(2)));
            }

            return (servers, null);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* The same fault sentence and the same cancellation rule as the enabled-only read (#4203, #5678). */
            return DarlingServerResolver.FaultOrCancel(ex, cancellationToken);
        }
    }

    /// <summary>The pure half of <see cref="ResolveNamesAsync"/>: the scope with each name placed in <paramref name="servers"/>, or the
    /// resolver's refusal for a name that is ambiguous.</summary>
    internal static (List<string> Scope, string? Refusal) ResolveNames(
        IReadOnlyList<string> scope, IReadOnlyList<RegisteredServer> servers)
    {
        var resolvedNames = new List<string>(scope.Count);
        foreach (var rawName in scope)
        {
            /* Review L1: trimmed, as the resolver trims (ResolveForRemoval), so " SQL01" resolves as "SQL01" does. A name that
               matches nothing stays as it was written. */
            var name = rawName.Trim();
            if (servers.Any(s => string.Equals(s.ServerName, rawName, StringComparison.Ordinal)))
            {
                resolvedNames.Add(rawName);
                continue;
            }

            /* Review L1: an exact stored server_name of ANY registration (enabled or not) is kept before display names are tried, so a
               disabled "SQL01" with stored history is not taken by an enabled server whose display name is "SQL01". */
            if (name.Length > 0 && servers.Any(s => string.Equals(s.ServerName, name, StringComparison.Ordinal)))
            {
                resolvedNames.Add(name);
                continue;
            }

            /* #5633 review M1: EXACT matches only (stored name, then display name, either ignoring case). The resolver's partial tier
               is not used: "SQL01" is a removed or disabled server whose history is still stored (#5525), and "SQL01-DR" is a
               different server that merely contains it. A name with no exact match stays as written. */
            var hasExact = servers.Any(s => string.Equals(s.ServerName, name, StringComparison.OrdinalIgnoreCase)
                || string.Equals(s.DisplayName, name, StringComparison.OrdinalIgnoreCase));
            if (!hasExact)
            {
                resolvedNames.Add(rawName);
                continue;
            }

            /* An exact tier always answers (one server, or several that share the name, which the resolver refuses). */
            var (resolved, error) = DarlingServerResolver.ResolveOrError(servers, name, NameClash.StoredNameWins);
            if (error is null)
            {
                resolvedNames.Add(resolved.ServerName);
            }
            else
            {
                return (resolvedNames, error);
            }
        }

        return (resolvedNames.Distinct(StringComparer.Ordinal).ToList(), null);
    }

    /// <summary>The scoped names that no <c>collect.servers</c> row carries (exact, case-sensitive: the match the SQL scope uses).
    /// $1 is the distinct scoped names.</summary>
    internal const string FindUnregisteredSql =
        "SELECT n FROM unnest($1::text[]) AS n WHERE NOT EXISTS (SELECT 1 FROM collect.servers AS s WHERE s.server_name = n)";

    /// <summary>
    /// The unregistered subset of <paramref name="servers"/>, or null when the scope is the whole fleet or all are registered.
    /// A fault returns all the names (never a missing server) and logs a warning. Cancellation propagates.
    /// <para><paramref name="onLookupFailed"/> is called on a fault, to tell it apart from "every name is unregistered".</para>
    /// <para>Runs outside the read's transaction, so a rename in between can make that one run miss rows under the old name.</para>
    /// </summary>
    public static async Task<IReadOnlyList<string>?> FindUnregisteredAsync(
        NpgsqlDataSource postgres, IReadOnlyList<string>? servers, CancellationToken cancellationToken, ILogger? logger = null,
        Action? onLookupFailed = null)
    {
        if (servers is not { Count: > 0 })
        {
            return null;
        }

        var names = servers.Distinct(StringComparer.Ordinal).ToArray();
        try
        {
            await using var command = postgres.CreateCommand(FindUnregisteredSql);
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            command.Parameters.Add(new NpgsqlParameter
            {
                NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text,
                Value = names,
            });
            var missing = new List<string>();
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                missing.Add(reader.GetString(0));
            }

            return missing.Count == 0 ? null : missing;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(
                "Compose server-scope lookup failed ({Message}); the read matches the scoped names on the stored server name as well as by id",
                ex.Message);
            onLookupFailed?.Invoke();
            return names;
        }
    }

    /// <summary>
    /// #10279: the registry ids of <paramref name="servers"/>, read once in a read only transaction on its own connection,
    /// for statements sharing a scope (<see cref="ComposePanelRunner.BindServerIds"/>). Null on a fault, and each statement
    /// then resolves its own. Cancellation propagates. It has the same registry-change gap as <see cref="FindUnregisteredAsync"/>.
    /// </summary>
    public static async Task<IReadOnlyList<int>?> ResolveServerIdsAsync(
        NpgsqlDataSource postgres, IReadOnlyList<string> servers, CancellationToken cancellationToken, ILogger? logger = null)
    {
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
            await using var transaction = await ComposePanelRunner.BeginComposeReadOnlyTransactionAsync(connection, cancellationToken);
            return await ComposePanelRunner.ResolveServerIdsAsync(connection, servers, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(
                "Compose server-id lookup failed ({Message}); each read resolves its own server ids", ex.Message);
            return null;
        }
    }
}
