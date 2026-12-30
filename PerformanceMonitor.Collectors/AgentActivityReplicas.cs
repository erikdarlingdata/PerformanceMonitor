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
using System.Text.Json;

namespace PerformanceMonitor.Collectors;

/// <summary>What a registration knows about the session files of one instance (#14144).</summary>
/// <param name="Instance">The instance's name, empty when it reports none.</param>
/// <param name="Bookmark">The read's position, as <see cref="AgentActivityCollector.Bookmark"/> writes it.</param>
/// <param name="Periods">Which marked logins were in force in which of its files, oldest first.</param>
/// <param name="Left">The events that the reads passed and left to other registrations, null for none (#14164).</param>
/// <param name="RereadTo">The position a second read, or one that could not resume, has to pass. Null when none is under way. Events before it can be stored already.</param>
/// <param name="HasMore">The last read stopped at its cap, so the files hold events that no read has reached (#14164).</param>
/// <param name="IsFirstRead">No read has reached the end of the files yet. The registration can have stored their events before it had this entry (#14169).</param>
public sealed record AgentActivityReplica(
    string Instance, string? Bookmark, IReadOnlyList<AgentLoginPeriod> Periods,
    AgentActivityLeft? Left = null, string? RereadTo = null, bool HasMore = false, bool IsFirstRead = false)
{
    /// <summary>
    /// This entry as the next read starts from it (#14164). When a registration stopped reading the instance before it passed the events left
    /// to it, the read starts again where the first of them is.
    /// </summary>
    /// <param name="bookmarkOf">The position a registration last read this instance to.</param>
    /// <param name="readers">The other registrations that still read this instance.</param>
    public AgentActivityReplica Resume(Func<int, string?> bookmarkOf, IReadOnlyCollection<int> readers)
    {
        ArgumentNullException.ThrowIfNull(bookmarkOf);
        ArgumentNullException.ThrowIfNull(readers);
        var rereadTo = HasPassed(Bookmark, RereadTo) ? null : RereadTo;
        var next = this with { RereadTo = rereadTo, IsFirstRead = IsFirstRead && (Bookmark is null || HasMore) };
        if (Left is not { } left)
        {
            return next;
        }

        var behind = left.ServerIds.Where(id => !HasPassed(bookmarkOf(id), left.To)).ToList();
        return behind.Count == 0 ? next with { Left = null }
            : behind.All(readers.Contains) ? next
            : next with { Bookmark = left.From, Left = null, RereadTo = rereadTo ?? Bookmark };
    }

    private static bool HasPassed(string? bookmark, string? position) =>
        AgentActivityCollector.Bookmark.Parse(position) is not { } to
        || (AgentActivityCollector.Bookmark.Parse(bookmark) is { } at
            && (AgentLoginPeriod.FileNumber(at.File) ?? 0, at.Offset).CompareTo((AgentLoginPeriod.FileNumber(to.File) ?? 0, to.Offset)) >= 0);
}

/// <summary>Events of logins that other registrations of the instance store (#14164).</summary>
/// <param name="From">The position before the first of them, null for the start of the files.</param>
/// <param name="To">The position after the last of them.</param>
/// <param name="ServerIds">The registrations that read the instance when the events were left.</param>
public sealed record AgentActivityLeft(string? From, string To, IReadOnlyList<int> ServerIds);

/// <summary>
/// The instances that a registration's runs reached, the last one first (#14144). Read-only routing can send each connection of a listener to
/// another replica, whose files, positions and event times say nothing about the others.
/// </summary>
public sealed class AgentActivityReplicas
{
    /// <summary>The most instances one registration keeps. The one whose last run is the oldest goes first.</summary>
    public const int MaxKept = 8;

    public static AgentActivityReplicas None { get; } = new([]);

    private readonly IReadOnlyList<AgentActivityReplica> _entries;

    private AgentActivityReplicas(IReadOnlyList<AgentActivityReplica> entries) => _entries = entries;

    /// <summary>The instance this run reached.</summary>
    public AgentActivityReplica Current => _entries.Count > 0 ? _entries[0] : Empty(string.Empty);

    /// <summary>The entries with the one of <paramref name="instance"/> first. An instance with no entry gets an empty one.</summary>
    public AgentActivityReplicas Reach(string? instance)
    {
        var reached = Find(instance);
        return new([reached ?? Empty(instance ?? string.Empty), .. _entries.Where(e => e != reached).Take(MaxKept - 1)]);
    }

    /// <summary>The entry of <paramref name="instance"/>, or null when no run reached it.</summary>
    public AgentActivityReplica? Find(string? instance) =>
        _entries.FirstOrDefault(e => string.Equals(e.Instance, instance ?? string.Empty, StringComparison.OrdinalIgnoreCase));

    /// <summary>True when the files of any kept instance hold events that no read has reached (#14164).</summary>
    public bool HasMore => _entries.Any(static e => e.HasMore);

    public AgentActivityReplicas WithCurrent(AgentActivityReplica current) => new([current, .. _entries.Skip(1)]);

    public string Serialize() => JsonSerializer.Serialize(_entries);

    /// <summary>The stored entries. None for a missing or unreadable value.</summary>
    public static AgentActivityReplicas Parse(string? value)
    {
        try
        {
            return string.IsNullOrEmpty(value) ? None : new(JsonSerializer.Deserialize<List<AgentActivityReplica>>(value) ?? []);
        }
        catch (JsonException)
        {
            return None;
        }
    }

    private static AgentActivityReplica Empty(string instance) => new(instance, null, [], IsFirstRead: true);
}
