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
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>One stored tag override: the table row's id, its tag, the wire key and the value.</summary>
public sealed record TagOverrideCandidate(long RowId, int TagId, string Key, double Value);

/// <summary>The tag override that applies to a server for one key: the tag it comes from and its value.</summary>
public sealed record TagOverrideWinner(int TagId, double Value);

/// <summary>
/// Which tag override applies to a server (#6926), by the notification routes' rule through <see cref="NotificationRouteScopeExpander"/>: a
/// tag covers the servers mapped to it or any tag below it, a deleted tag is orphaned and covers nothing, and tag tables that could not be read
/// cover nothing and are not called orphaned. When several tags hold the same key the deepest wins (<see cref="NotificationRoute.ScopeTagDepth"/>)
/// and a tie goes to the lowest row id, as the router's ordering does. Pure, shared by the service, the MCP view and the tests.
/// </summary>
public static class TagThresholdResolver
{
    /// <summary>The registry's server ids: every server a tag can cover (#5750). Schema-qualified, so the service, the Viewer and the tools read it the same way.</summary>
    public const string ServersSql = "SELECT server_id FROM config.config_monitored_servers";

    /// <summary>The tag tree (#5750): every tag and its parent (NULL for a root).</summary>
    public const string TagsSql = "SELECT id, parent_id FROM config.server_tags";

    /// <summary>The server-to-tag assignments (#5750).</summary>
    public const string TagMapSql = "SELECT server_id, tag_id FROM config.server_tag_map";

    /// <summary>The winning tag override per (server, key) for every server some tag covers.</summary>
    public static IReadOnlyDictionary<(int ServerId, string Key), TagOverrideWinner> Resolve(
        IReadOnlyCollection<TagOverrideCandidate> rows,
        IReadOnlyCollection<int> knownServerIds,
        IReadOnlyDictionary<int, int?> tagParents,
        IReadOnlyDictionary<int, IReadOnlyCollection<int>> serverTags,
        bool tagsReadable = true)
    {
        ArgumentNullException.ThrowIfNull(rows);
        if (rows.Count == 0)
            return new Dictionary<(int ServerId, string Key), TagOverrideWinner>();

        var tagIds = rows.Select(r => r.TagId).Distinct().ToList();
        var routes = tagIds
            .Select(t => new NotificationRoute(t, NotificationRoute.WildcardMatch, "", "", "", "", "", true) { ScopeTagId = t })
            .ToList();
        var expanded = NotificationRouteScopeExpander.Expand(routes, knownServerIds, tagParents, serverTags, tagsReadable);
        var byTag = new Dictionary<int, NotificationRoute>();
        for (var i = 0; i < tagIds.Count; i++)
            byTag[tagIds[i]] = expanded[i];

        var winners = new Dictionary<(int ServerId, string Key), (int Depth, long RowId, TagOverrideWinner Winner)>();
        foreach (var row in rows)
        {
            var route = byTag[row.TagId];
            if (route.Orphaned || route.ExpandedServerIds is null)
                continue;
            foreach (var serverId in route.ExpandedServerIds)
            {
                var slot = (serverId, row.Key);
                if (winners.TryGetValue(slot, out var current)
                    && (current.Depth > route.ScopeTagDepth || (current.Depth == route.ScopeTagDepth && current.RowId <= row.RowId)))
                    continue;
                winners[slot] = (route.ScopeTagDepth, row.RowId, new TagOverrideWinner(row.TagId, row.Value));
            }
        }

        return winners.ToDictionary(p => p.Key, p => p.Value.Winner);
    }
}
