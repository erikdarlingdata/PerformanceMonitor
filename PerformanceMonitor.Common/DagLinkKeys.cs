/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;

namespace PerformanceMonitor.Common;

/// <summary>The alert state key of each distributed availability group link, for Darling and Lite (#13882). Two unrelated groups can share
/// all their names, so the member's endpoint URL is part of what identifies a link: the global primary and the forwarder report the same
/// one. No server is in the key, so authority can move between the reporting servers without re-baselining.</summary>
public sealed class DagLinkKeys
{
    private readonly ConcurrentDictionary<string, string> _keyOfLinkId = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<(int ServerId, string NameKey), string> _lastKey = new();

    /// <summary>The key of a link row. A group name is unique on one server, so when a server reports its link with a URL not seen before,
    /// the URL was changed: the link keeps its key, and an alert that is open for it still ends.</summary>
    public string For(int serverId, string dagName, string memberAgName, string? endpointUrl) =>
        For(serverId, dagName, memberAgName, endpointUrl, out _);

    /// <summary>The same, with the key this server used until now when its new URL is one that another server already reports: an alert that
    /// is open under <paramref name="replacedKey"/> belongs to the returned key from here on. So it is with the names alone, once the server
    /// reports a URL. Null when the key did not change.</summary>
    public string For(int serverId, string dagName, string memberAgName, string? endpointUrl, out string? replacedKey)
    {
        replacedKey = null;
        if (string.IsNullOrEmpty(endpointUrl))
        {
            return Last(serverId, dagName, memberAgName);
        }

        var nameKey = DagAlertPolicy.LinkKey(dagName, memberAgName);
        var linkId = nameKey + DagAlertPolicy.KeySeparator + endpointUrl.ToLowerInvariant();
        var last = _lastKey.GetValueOrDefault((serverId, nameKey));
        var key = _keyOfLinkId.GetOrAdd(linkId, id => last is null || last == nameKey ? id : last);
        if (last is not null && last != key)
        {
            replacedKey = last;
        }

        _lastKey[(serverId, nameKey)] = key;
        return key;
    }

    /// <summary>The key of a row with no endpoint, such as a database row: the one this server last used for these names, or the names
    /// alone.</summary>
    public string Last(int serverId, string dagName, string memberAgName)
    {
        var nameKey = DagAlertPolicy.LinkKey(dagName, memberAgName);
        return _lastKey.GetOrAdd((serverId, nameKey), nameKey);
    }
}
