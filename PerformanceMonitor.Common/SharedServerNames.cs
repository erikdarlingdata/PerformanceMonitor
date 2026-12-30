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

/// <summary>The labels of the servers whose name another server of the list has too, for lists that name a server per row (#14157).
/// The web pages' twin is <c>sharedNames</c> in <c>server-order.js</c>.</summary>
public sealed class SharedServerNames
{
    private readonly Dictionary<int, (string Name, string Label)> _shared = new();

    private SharedServerNames()
    {
    }

    /// <summary>No server list: every row keeps its name.</summary>
    public static SharedServerNames None { get; } = new();

    /// <summary>Takes every server of the list, never a filtered part. <c>Name</c> is built the way the rows' names are.</summary>
    public static SharedServerNames Of(IEnumerable<(int ServerId, string Name, string Address)> servers)
    {
        ArgumentNullException.ThrowIfNull(servers);

        var all = servers.ToList();
        var labels = ServerPickerLabels.Of(all.Select(s => (s.Name, s.Address)).ToList());
        var names = new SharedServerNames();
        for (var i = 0; i < all.Count; i++)
        {
            if (labels[i] != all[i].Name)
            {
                names._shared.TryAdd(all[i].ServerId, (all[i].Name, labels[i]));
            }
        }

        return names;
    }

    /// <summary>What a row shows: its name, with the server's address when another server has that name. A row whose server is not in the
    /// list, or that carries another name than the list does, keeps its name.</summary>
    public string LabelOf(int? serverId, string name) =>
        serverId is int id && _shared.TryGetValue(id, out var server) && string.Equals(server.Name, name, StringComparison.OrdinalIgnoreCase)
            ? server.Label
            : name;
}
