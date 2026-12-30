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

/// <summary>What a server picker shows for each server, so that two servers with one display name can be told apart (#14110).
/// The web pages' twin is <c>distinctLabels</c> in <c>server-order.js</c>.</summary>
public static class ServerPickerLabels
{
    /// <summary>One label per server, in the order given: its name, and its address after a name that another server has too. A server
    /// without an address keeps its name.</summary>
    public static IReadOnlyList<string> Of(IReadOnlyList<(string Name, string Address)> servers)
    {
        ArgumentNullException.ThrowIfNull(servers);

        /* Twice: a label with its address can be the name that somebody gave another server. */
        return WithAddresses(WithAddresses(servers)).Select(s => s.Name).ToList();
    }

    private static List<(string Name, string Address)> WithAddresses(IReadOnlyList<(string Name, string Address)> servers)
    {
        var shared = servers.GroupBy(s => s.Name, StringComparer.OrdinalIgnoreCase).Where(g => g.Count() > 1).Select(g => g.Key)
            .ToHashSet(StringComparer.OrdinalIgnoreCase);
        return servers.Select(s =>
            string.IsNullOrEmpty(s.Address) || !shared.Contains(s.Name) ? s
            : (s.Address.StartsWith(s.Name, StringComparison.OrdinalIgnoreCase) ? s.Address : $"{s.Name} ({s.Address})", s.Address)).ToList();
    }
}
