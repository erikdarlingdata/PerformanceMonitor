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

namespace PerformanceMonitor.Notifications;

/// <summary>
/// Turns each route's stored scope into what the router reads (#5750): expanded server ids, scope tag depth and orphan flag. Pure:
/// both products' loaders call it, so Lite and Darling get the same sets (a parity test pins that).
/// <para>A fleet-wide route is untouched. An unknown server id, a tag not in the parent map, or both scopes set orphans the route
/// with an empty set. A tag scope covers every known server on that tag or a descendant. The parent map can hold a cycle, so every
/// walk stops on the first revisit.</para>
/// </summary>
public static class NotificationRouteScopeExpander
{
    /// <summary>
    /// Expands every route's scope.
    /// </summary>
    /// <param name="routes">The routes as stored (scope columns only).</param>
    /// <param name="knownServerIds">Every server id in the product's registry.</param>
    /// <param name="tagParents">Tag id to parent tag id (null for a root). A tag absent from the keys does not exist.</param>
    /// <param name="serverTags">Server id to its tag ids. Unknown servers and tags are ignored.</param>
    /// <param name="tagsReadable">False when the tag tables could not be read (empty maps passed): tag-scoped routes come back
    /// unexpanded, match nothing and are not orphaned. Kept here so the two products cannot drift.</param>
    /// <returns>One route per input route, in input order (callers index by position).</returns>
    /// <exception cref="ArgumentException">An element of <paramref name="routes"/> is null (a caller bug), named by index.</exception>
    public static IReadOnlyList<NotificationRoute> Expand(
        IReadOnlyList<NotificationRoute> routes,
        IReadOnlyCollection<int> knownServerIds,
        IReadOnlyDictionary<int, int?> tagParents,
        IReadOnlyDictionary<int, IReadOnlyCollection<int>> serverTags,
        bool tagsReadable = true)
    {
        ArgumentNullException.ThrowIfNull(routes);
        ArgumentNullException.ThrowIfNull(knownServerIds);
        ArgumentNullException.ThrowIfNull(tagParents);
        ArgumentNullException.ThrowIfNull(serverTags);

        var known = knownServerIds as ISet<int> ?? new HashSet<int>(knownServerIds);
        var coverCache = new Dictionary<int, HashSet<int>>();
        var result = new List<NotificationRoute>(routes.Count);

        for (var i = 0; i < routes.Count; i++)
        {
            var route = routes[i];
            if (route is null)
            {
                throw new ArgumentException($"Route at index {i} is null.", nameof(routes));
            }

            if (!route.IsScoped || (!tagsReadable && route.ScopeTagId.HasValue))
            {
                result.Add(route);
                continue;
            }

            if (route.ScopeServerId.HasValue && route.ScopeTagId.HasValue)
            {
                result.Add(route with { ExpandedServerIds = EmptySet, ScopeTagDepth = 0, Orphaned = true });
                continue;
            }

            if (route.ScopeServerId is { } serverId)
            {
                result.Add(known.Contains(serverId)
                    ? route with { ExpandedServerIds = new HashSet<int> { serverId }, ScopeTagDepth = 0, Orphaned = false }
                    : route with { ExpandedServerIds = EmptySet, ScopeTagDepth = 0, Orphaned = true });
                continue;
            }

            var tagId = route.ScopeTagId!.Value;
            if (!tagParents.ContainsKey(tagId))
            {
                result.Add(route with { ExpandedServerIds = EmptySet, ScopeTagDepth = 0, Orphaned = true });
                continue;
            }

            if (!coverCache.TryGetValue(tagId, out var covered))
            {
                covered = ServersUnder(tagId, known, tagParents, serverTags);
                coverCache[tagId] = covered;
            }

            result.Add(route with { ExpandedServerIds = covered, ScopeTagDepth = AncestorCount(tagId, tagParents), Orphaned = false });
        }

        return result;
    }

    /// <summary>How many ancestors <paramref name="tagId"/> has: its chain of parents that exist. Stops on a
    /// revisit (a cycle) and on a parent that is not in the map, so it always terminates.</summary>
    public static int AncestorCount(int tagId, IReadOnlyDictionary<int, int?> tagParents)
    {
        var seen = new HashSet<int> { tagId };
        var count = 0;
        var current = tagId;
        while (tagParents.TryGetValue(current, out var parent) && parent is { } parentId
               && tagParents.ContainsKey(parentId) && seen.Add(parentId))
        {
            count++;
            current = parentId;
        }

        return count;
    }

    /// <summary>The known servers mapped to <paramref name="rootTag"/> or any tag below it.</summary>
    private static HashSet<int> ServersUnder(
        int rootTag,
        ISet<int> known,
        IReadOnlyDictionary<int, int?> tagParents,
        IReadOnlyDictionary<int, IReadOnlyCollection<int>> serverTags)
    {
        /* A tag is in the subtree when walking UP from it reaches the root. Each walk is bounded by a visited
           set, so a cycle in the parent map ends the walk instead of looping. */
        var subtree = new HashSet<int>();
        foreach (var tag in tagParents.Keys)
        {
            var seen = new HashSet<int>();
            var current = tag;
            while (seen.Add(current))
            {
                if (current == rootTag)
                {
                    subtree.Add(tag);
                    break;
                }

                if (!tagParents.TryGetValue(current, out var parent) || parent is not { } up)
                {
                    break;
                }

                current = up;
            }
        }

        var servers = new HashSet<int>();
        foreach (var (serverId, tags) in serverTags)
        {
            if (known.Contains(serverId) && tags is not null && tags.Any(subtree.Contains))
            {
                servers.Add(serverId);
            }
        }

        return servers;
    }

    private static readonly IReadOnlySet<int> EmptySet = new HashSet<int>();
}
