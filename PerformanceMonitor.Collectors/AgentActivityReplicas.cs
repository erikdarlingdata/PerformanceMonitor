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
/// <param name="NewestEvent">The UTC time of the newest event of this instance that the registration stored.</param>
/// <param name="Periods">Which marked logins were in force in which of its files, oldest first.</param>
public sealed record AgentActivityReplica(string Instance, string? Bookmark, DateTime? NewestEvent, IReadOnlyList<AgentLoginPeriod> Periods);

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

    private static AgentActivityReplica Empty(string instance) => new(instance, null, null, []);
}
