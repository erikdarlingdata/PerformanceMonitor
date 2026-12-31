/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The databases whose last open failed, per monitored server. SqlClient waits 10 seconds and tries a failed open again by
/// itself, so a database the login may not open is opened without that retry until an open succeeds (#13722).
/// </summary>
public sealed class FailedDatabaseOpens
{
    public static FailedDatabaseOpens Shared { get; } = new();

    private readonly ConcurrentDictionary<(string Server, string Database), bool> _failed = new();

    /// <summary>Whether the next open of <paramref name="database"/> skips the retry. Never for the database the server was added with.</summary>
    public bool SkipsRetry(string server, string database, Func<string?> registeredDatabase)
    {
        ArgumentNullException.ThrowIfNull(registeredDatabase);
        return _failed.ContainsKey(Key(server, database))
            && !string.Equals(registeredDatabase(), database, StringComparison.OrdinalIgnoreCase);
    }

    public void NoteFailed(string server, string database) => _failed[Key(server, database)] = true;

    public void NoteOpened(string server, string database) => _failed.TryRemove(Key(server, database), out _);

    private static (string Server, string Database) Key(string server, string database)
    {
        ArgumentNullException.ThrowIfNull(server);
        ArgumentNullException.ThrowIfNull(database);
        return (server, database.ToUpperInvariant());
    }
}
