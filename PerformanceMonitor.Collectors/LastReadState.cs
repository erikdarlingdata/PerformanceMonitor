/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The last successful read's collection time, kept in collector state per server or (Azure SQL DB) per database, for the
/// event collectors (#12635). With no stored event the cutoff starts <see cref="CollectorContext.EventFallbackWindow"/>
/// behind it, so a run that comes later than the first-run window loses nothing, and events that aged out of the store are
/// not stored again. A first read that stopped at its cap counts too, because its cutoff is what the next run must keep (#14261).
/// </summary>
public static class LastReadState
{
    /// <summary>The key, under the collector's own name. <c>deadlocks</c> passes its own.</summary>
    public const string StateKey = "last_read";

    /// <summary>The key of <paramref name="databaseName"/>'s last read.</summary>
    public static string KeyFor(string? databaseName, string stateKey = StateKey) =>
        databaseName is null ? stateKey : stateKey + ":" + databaseName;

    /// <summary>The cutoff with no stored event: the last read less the window, or on a first run the collection time less it.</summary>
    public static DateTime CutoffWithNoStoredEvent(CollectorContext context, string stateKey = StateKey)
    {
        var lastRead = ReadAt(context, stateKey) ?? context.CollectionTime;
        return lastRead - CollectorContext.EventFallbackWindow;
    }

    /// <summary>The last successful read's collection time, or null with none stored.</summary>
    public static DateTime? ReadAt(CollectorContext context, string stateKey = StateKey) =>
        context.State.TryGetValue(KeyFor(context.CurrentDatabaseName, stateKey), out var raw)
        && DateTime.TryParse(raw, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var parsed)
            ? parsed
            : null;

    /// <summary>Staged, so a failed write leaves the earlier time in place.</summary>
    public static void Stage(CollectorContext context, DateTime readAt, string stateKey = StateKey) =>
        context.StagedItemState[KeyFor(context.CurrentDatabaseName, stateKey)] =
            readAt.ToString("o", CultureInfo.InvariantCulture);
}
