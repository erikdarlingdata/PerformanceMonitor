/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// #13771: each server's last pass that read its present state and found nothing. Such a pass stores no finding, so the findings up to its time no
/// longer describe the server. Held in memory, one instance per <see cref="DuckDbInitializer"/>: after a restart the stored batch shows until the next pass.
/// </summary>
public sealed class QuietPasses
{
    /// <summary>The hours the background pass and the Recommendations tab look back. A pass over a shorter window says nothing about the rest of them.</summary>
    internal const int WindowHours = 4;

    private static readonly ConditionalWeakTable<DuckDbInitializer, QuietPasses> s_byStore = new();

    private readonly ConcurrentDictionary<int, QuietPassEntry> _byServer = new();

    /// <summary>The store's instance, the same for every pass and reader over <paramref name="duckDb"/>.</summary>
    public static QuietPasses For(DuckDbInitializer duckDb) => s_byStore.GetValue(duckDb, _ => new QuietPasses());

    internal void Record(int serverId, DateTime timeUtc, string? note) => _byServer[serverId] = new QuietPassEntry(timeUtc, note);

    /// <summary>#13879: a pass that could not read most fact families ends no finding: the last quiet pass keeps its time, and
    /// without one the time is before every finding. Its note stands above the stored findings, or says why an empty list is not an all-clear.</summary>
    internal void RecordUnread(int serverId, string? note) =>
        _byServer.AddOrUpdate(serverId, _ => new QuietPassEntry(DateTime.MinValue, null, note), (_, last) => last with { UnreadNote = note });

    /// <summary>A pass read the server's present state again and stored its findings: the note of an unread pass no longer holds.</summary>
    internal void ReadAgain(int serverId)
    {
        while (_byServer.TryGetValue(serverId, out var last) && last.UnreadNote is not null
            && !_byServer.TryUpdate(serverId, last with { UnreadNote = null }, last))
        {
        }
    }

    /// <summary>The server's last quiet pass since the app started, or null.</summary>
    public QuietPassEntry? Last(int serverId) => _byServer.TryGetValue(serverId, out var pass) ? pass : null;
}

/// <summary>A pass that found nothing: its window's end (<see cref="DateTime.MinValue"/> when it ends no finding), and why that is not an all-clear, or null when it is.
/// <c>UnreadNote</c> is the note of a later pass that could not read most fact families, or null.</summary>
public sealed record QuietPassEntry(DateTime TimeUtc, string? Note, string? UnreadNote = null);
