/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite;

/// <summary>
/// A server as the fleet projection sees it: the deterministic storage id the tag map is keyed on (NOT the local <see cref="ServerConnection.Id"/> GUID),
/// the display fields the grouping sorts by, and the backing <see cref="ServerConnection"/> reached through <see cref="Connection"/>.
/// This adapter keeps <see cref="FleetView"/> WPF-free and unit-testable: tests pass a null <see cref="Connection"/>, and only the window dereferences it.
/// </summary>
internal sealed record FleetServer(int ServerId, string DisplayName, bool IsFavorite, ServerConnection? Connection);

/// <summary>
/// One rendered row in the fleet sidebar: a group header (<see cref="FleetHeaderRow"/>) or a server (<see cref="FleetServerRow"/>).
/// A plain POCO with no WPF dependency, so <see cref="FleetView"/>'s projection can be tested without a window.
/// Rows are immutable snapshots: expanding a header, assigning a tag or pinning a favourite re-runs <see cref="FleetView.Rebuild"/> and reassigns a fresh list.
/// </summary>
internal abstract class FleetRow
{
    /// <summary>
    /// Indent level for rendering: 0 = a root group header, a server one level deeper than its header, a nested tag one deeper than its parent.
    /// </summary>
    public int Depth { get; protected init; }

    /// <summary>
    /// What a screen reader announces for this row (<c>AutomationProperties.Name</c> on the sidebar's list item):
    /// the server's display name or the group's title, instead of the row class's type name.
    /// </summary>
    public virtual string AutomationName => string.Empty;
}

/// <summary>
/// What a <see cref="FleetHeaderRow"/> stands for. A real user <see cref="FleetHeaderRow.Tag"/> carries a
/// <see cref="ServerTag"/>; the two synthetic groups the projection always frames the fleet with do not.
/// </summary>
internal enum FleetGroupKind
{
    /// <summary>A user-authored tag (possibly nested). <see cref="FleetHeaderRow.Tag"/> is non-null.</summary>
    Tag,

    /// <summary>The pinned-favourites group, floated to the top so a collapsed tag can never hide a
    /// starred server. A favourite ALSO appears under each of its tags — the same duplication as any
    /// multi-tagged server.</summary>
    Favorites,

    /// <summary>The catch-all for servers carrying no tag, shown at the bottom so the tree always accounts
    /// for the whole fleet.</summary>
    Untagged
}

/// <summary>
/// Stable identity for a group across rebuilds, so expand/collapse state survives reprojection. A real tag keys on its id,
/// the two pseudo-groups on their <see cref="FleetGroupKind"/> alone (<see cref="TagId"/> is zero). A value type so it works as a dictionary or set key.
/// </summary>
internal readonly record struct FleetGroupKey(FleetGroupKind Kind, int TagId)
{
    public static FleetGroupKey ForTag(int tagId) => new(FleetGroupKind.Tag, tagId);
    public static readonly FleetGroupKey Favorites = new(FleetGroupKind.Favorites, 0);
    public static readonly FleetGroupKey Untagged = new(FleetGroupKind.Untagged, 0);

    /// <summary>A stable, human-readable string for persisting this key in the Lite settings.</summary>
    public string ToStorageString() => Kind switch
    {
        FleetGroupKind.Favorites => "Favorites",
        FleetGroupKind.Untagged => "Untagged",
        _ => $"Tag:{TagId}"
    };

    /// <summary>Parses a <see cref="ToStorageString"/> value; false (and <paramref name="key"/> = default)
    /// for null, empty, or an unrecognized/forward-version form.</summary>
    public static bool TryParse(string? value, out FleetGroupKey key)
    {
        key = default;
        if (string.IsNullOrWhiteSpace(value))
        {
            return false;
        }

        switch (value)
        {
            case "Favorites":
                key = Favorites;
                return true;
            case "Untagged":
                key = Untagged;
                return true;
            default:
                if (value.StartsWith("Tag:", StringComparison.Ordinal)
                    && int.TryParse(value.AsSpan(4), out var id))
                {
                    key = ForTag(id);
                    return true;
                }

                return false;
        }
    }
}

/// <summary>
/// A group header row: a real tag, or the Favorites / Untagged pseudo-group. Clicking it expands or collapses it,
/// and <see cref="FleetView.ResolveSelection"/> never returns a header.
/// </summary>
internal sealed class FleetHeaderRow : FleetRow
{
    public FleetHeaderRow(
        FleetGroupKind kind,
        string title,
        int depth,
        int serverCount,
        bool hasChildren,
        bool isExpanded,
        ServerTag? tag = null)
    {
        Kind = kind;
        Title = title;
        Depth = depth;
        ServerCount = serverCount;
        HasChildren = hasChildren;
        IsExpanded = isExpanded;
        Tag = tag;
    }

    /// <summary>Which kind of group this header stands for.</summary>
    public FleetGroupKind Kind { get; }

    /// <summary>The backing tag when <see cref="Kind"/> is <see cref="FleetGroupKind.Tag"/>; null for the
    /// Favorites and Untagged pseudo-groups.</summary>
    public ServerTag? Tag { get; }

    /// <summary>Display label: the tag name, or "Favorites" / "Untagged".</summary>
    public string Title { get; }

    public override string AutomationName => Title;

    /// <summary>Servers shown directly under this header (its own directly-assigned servers; for the
    /// pseudo-groups, the favourites or untagged count). Rendered as a "(n)" badge.</summary>
    public int ServerCount { get; }

    /// <summary>True when the header has anything beneath it — child tags OR servers — so a disclosure
    /// chevron is drawn and the row is expandable. A childless tag shows no chevron.</summary>
    public bool HasChildren { get; }

    /// <summary>Whether the group is currently expanded. A collapsed header renders alone; its descendants
    /// are omitted from the projection entirely.</summary>
    public bool IsExpanded { get; }

    /// <summary>The stable key used to track this group's expand/collapse state across rebuilds.</summary>
    public FleetGroupKey Key => Kind == FleetGroupKind.Tag
        ? FleetGroupKey.ForTag(Tag?.Id ?? throw new InvalidOperationException("A Tag header must carry a tag."))
        : Kind == FleetGroupKind.Favorites
            ? FleetGroupKey.Favorites
            : FleetGroupKey.Untagged;
}

/// <summary>A server row: one monitored server, indented under whichever group header precedes it. The
/// same server can appear in more than one <see cref="FleetServerRow"/> when it carries multiple tags (or
/// is a favourite), which is the intended label-style model, not a bug.</summary>
internal sealed class FleetServerRow : FleetRow
{
    public FleetServerRow(FleetServer server, int depth)
    {
        Server = server;
        Depth = depth;
    }

    /// <summary>The monitored server this row renders.</summary>
    public FleetServer Server { get; }

    public override string AutomationName => Server.DisplayName;
}
