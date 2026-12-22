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

namespace PerformanceMonitor.Collectors;

/// <summary>
/// #8146: a request to recreate this install's own long-query session so it takes the configured <c>max_events_limit</c>.
/// <see cref="DatabaseName"/> is the database of a database-scoped session (Azure SQL Database), null for the server's.
/// <see cref="CurrentLimit"/> is the limit the read found on the live session.
/// </summary>
public sealed record LongQuerySessionRecreateRequest(string? DatabaseName, long CurrentLimit);

/// <summary>
/// #8146: a session keeps the <c>max_events_limit</c> it was created with, so a raised setting never reaches a running
/// long-query session. The read knows the live limit and asks the host to recreate the session when it is below the
/// setting. Only this install's own long-query session is recreated: the deadlock and blocked-process sessions are shared
/// by name with other installs.
/// </summary>
public static class LongQuerySessionRecreate
{
    /// <summary>
    /// Stages a recreate request (<see cref="CollectorContext.StagedItemSessionRecreate"/>) when the session runs with a limit
    /// above 0 and below the setting. Staged so the host drops the session only after this pass's events are stored.
    /// <para>A missing session reads as limit 1000 (<see cref="RingBufferXml"/>), so only
    /// <see cref="RingBufferObservation.Created"/> tells a real limit from that default. A limit of 0 means no count limit.</para>
    /// </summary>
    public static void StageWhenBelowSetting(CollectorContext context, RingBufferObservation observation)
    {
        if (observation.Created is not null
            && observation.Limit is { } limit
            && limit > 0
            && limit < context.RingBufferMaxEvents)
        {
            context.StagedItemSessionRecreate = new LongQuerySessionRecreateRequest(context.CurrentDatabaseName, limit);
        }
    }

    /// <summary>
    /// Whether the host may recreate the session a request names: always for the server's session, and on Azure SQL Database
    /// only in a database the create list keeps after <see cref="XeSessionDatabaseList.Apply"/>. The read list is not narrowed
    /// by that list, so a database left off it can still hold an older own session, which is left alone.
    /// </summary>
    public static bool IsOnCreateList(LongQuerySessionRecreateRequest request, IEnumerable<string>? xeSessionDatabases) =>
        request.DatabaseName is not { } database || XeSessionDatabaseList.Apply(new[] { database }, xeSessionDatabases).Count > 0;
}

/// <summary>
/// #8146: when a recreate of the own long-query session may run, held in memory per server, database and target limit.
/// <para>A completed attempt is final for the process: an engine that refuses or ignores the option stays below the setting,
/// and recreating again would only lose events. A failed attempt may retry after <see cref="Interval"/>. A changed target
/// limit starts a new key.</para>
/// </summary>
public sealed class LongQuerySessionRecreateThrottle
{
    private readonly ConcurrentDictionary<string, DateTime> _lastAttemptUtc = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>The same hour as the long-query trace's own create pass (<see cref="LongQueryTraceDatabases.RetryInterval"/>).</summary>
    public static TimeSpan Interval => LongQueryTraceDatabases.RetryInterval;

    private static string KeyFor(string serverKey, string? databaseName, long targetLimit) =>
        serverKey + "\n" + (databaseName ?? string.Empty) + "\n" + targetLimit.ToString(System.Globalization.CultureInfo.InvariantCulture);

    /// <summary>
    /// True, and the attempt recorded, when this key has no completed attempt and no failed one that started within
    /// <see cref="Interval"/> of <paramref name="utcNow"/>.
    /// </summary>
    public bool TryBegin(string serverKey, string? databaseName, long targetLimit, DateTime utcNow)
    {
        var key = KeyFor(serverKey, databaseName, targetLimit);
        while (true)
        {
            if (_lastAttemptUtc.TryGetValue(key, out var last))
            {
                if (last == DateTime.MaxValue || utcNow - last < Interval)
                {
                    return false;
                }

                if (_lastAttemptUtc.TryUpdate(key, utcNow, last))
                {
                    return true;
                }
            }
            else if (_lastAttemptUtc.TryAdd(key, utcNow))
            {
                return true;
            }
        }
    }

    /// <summary>Records that the attempt <see cref="TryBegin"/> allowed completed, so this key is never tried again in this process.</summary>
    public void Completed(string serverKey, string? databaseName, long targetLimit) =>
        _lastAttemptUtc[KeyFor(serverKey, databaseName, targetLimit)] = DateTime.MaxValue;
}
