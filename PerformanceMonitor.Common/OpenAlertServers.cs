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

namespace PerformanceMonitor.Common;

/// <summary>
/// The servers each open availability group alert was sent under (#14114). The state of such an alert belongs to the group or link, and
/// the server that judges it can change while the alert is open. A recovery closes an alert by its server, so it goes to each of these.
/// </summary>
public sealed class OpenAlertServers
{
    private readonly Dictionary<(string Metric, string Key), Dictionary<int, string>> _servers = [];

    /// <summary>Notes that the alert went out under this server.</summary>
    public void Fired(string metric, string key, int serverId, string serverName)
    {
        lock (_servers)
        {
            if (!_servers.TryGetValue((metric, key), out var servers))
            {
                _servers[(metric, key)] = servers = [];
            }

            servers[serverId] = serverName;
        }
    }

    /// <summary>True when this process knows of an open alert under this server.</summary>
    public bool IsOpen(string metric, string key, int serverId)
    {
        lock (_servers)
        {
            return _servers.TryGetValue((metric, key), out var servers) && servers.ContainsKey(serverId);
        }
    }

    /// <summary>The servers the recovery goes to, and forgets them. With none noted, as for an alert sent before this process started,
    /// it is the server that saw the recovery.</summary>
    public IReadOnlyList<(int ServerId, string ServerName)> Take(string metric, string key, int serverId, string serverName)
    {
        lock (_servers)
        {
            return _servers.Remove((metric, key), out var servers)
                ? servers.Select(s => (s.Key, s.Value)).ToList()
                : [(serverId, serverName)];
        }
    }

    /// <summary>Gives the servers of an alert to the key its group or link has now.</summary>
    public void Move(string metric, string from, string to)
    {
        lock (_servers)
        {
            if (!_servers.Remove((metric, from), out var moved))
            {
                return;
            }

            if (_servers.TryGetValue((metric, to), out var servers))
            {
                foreach (var (serverId, serverName) in moved)
                {
                    servers.TryAdd(serverId, serverName);
                }
            }
            else
            {
                _servers[(metric, to)] = moved;
            }
        }
    }
}
