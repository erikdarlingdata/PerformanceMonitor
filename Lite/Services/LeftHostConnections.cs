/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.CompilerServices;
using PerformanceMonitorLite.Models;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// #14258: the connections to the hosts that servers were edited away from, for the one pass that drops this install's sessions there.
/// Each is resolved through the confirmed-host check before the save, so it holds the login confirmed for that host and never the
/// new one. In memory only.
/// </summary>
internal sealed class LeftHostConnections
{
    private readonly object _lock = new();
    private readonly List<(ServerConnection Definition, string ConnectionString)> _kept = [];

    /* By object, not by id: a copy of a taken definition, or the live entry, still goes through the check. */
    private readonly ConditionalWeakTable<ServerConnection, string> _taken = new();

    internal static bool IsSameHost(string left, string right) =>
        string.Equals(left.Trim(), right.Trim(), StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// Keeps the connection of <paramref name="listed"/>, a server about to be saved with another host. Throws what the resolver
    /// throws, and keeps nothing then. The answer is the kept definition, for <see cref="Discard"/>.
    /// </summary>
    internal ServerConnection Keep(ServerConnection listed, CredentialResolver resolver)
    {
        var definition = listed.CopyForEdit();
        var connectionString = resolver.GetConnectionString(definition);
        lock (_lock)
        {
            _kept.RemoveAll(kept => kept.Definition.Id == definition.Id && IsSameHost(kept.Definition.ServerName, definition.ServerName));
            _kept.Add((definition, connectionString));
        }

        return definition;
    }

    /// <summary>Drops a kept connection whose save failed.</summary>
    internal void Discard(ServerConnection definition)
    {
        lock (_lock)
        {
            _kept.RemoveAll(kept => ReferenceEquals(kept.Definition, definition));
        }
    }

    /// <summary>Drops every kept connection of a removed server.</summary>
    internal void Forget(string serverId)
    {
        lock (_lock)
        {
            _kept.RemoveAll(kept => kept.Definition.Id == serverId);
        }
    }

    /// <summary>
    /// Takes out the kept definition of the host the last pass saw, or null. The server's others go too, except one of the host it
    /// has now: a save that is about to move it again may have just kept that one.
    /// </summary>
    internal ServerConnection? Take(string serverId, string? leftHost, string currentHost)
    {
        lock (_lock)
        {
            var kept = _kept
                .Where(entry => entry.Definition.Id == serverId && !IsSameHost(entry.Definition.ServerName, currentHost))
                .ToList();
            _kept.RemoveAll(kept.Contains);
            var (definition, connectionString) = kept.FirstOrDefault(entry => leftHost is not null && IsSameHost(entry.Definition.ServerName, leftHost));
            if (definition is not null)
            {
                _taken.Add(definition, connectionString);
            }

            return definition;
        }
    }

    /// <summary>The connection string of a definition <see cref="Take"/> handed out, or null for every other one.</summary>
    internal string? ConnectionStringOf(ServerConnection server) =>
        _taken.TryGetValue(server, out var connectionString) ? connectionString : null;
}
