/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Whether the monitoring login can execute <c>pg_control_checkpoint()</c> (#12106), cached per target for an hour, the
/// same shape and lifetime as <see cref="PgCurrentLogFileCapability"/>.
///
/// <para><b>Why a probe and not a guard in the write-stats statement.</b> <c>pg_control_checkpoint()</c> is the only
/// source of the timeline id a promotion changes, and <c>pg_monitor</c> holds no EXECUTE on it. PUBLIC can execute it
/// by default (its <c>proacl</c> is NULL), and the probe guards the logins where an administrator revoked it. PostgreSQL checks a
/// function's EXECUTE when the statement starts, so a <c>CASE</c> or a <c>has_function_privilege</c> inside the
/// statement still fails the whole checkpoint and WAL read with 42501. The check is therefore its own statement, made
/// first, and <see cref="PgWriteStatsCollector"/> sends the column as a typed NULL when the answer is no. A login
/// without the grant keeps collecting every other column and stores a NULL timeline.</para>
/// </summary>
public static class PgControlCheckpointCapability
{
    /// <summary>
    /// The privilege check. <c>to_regprocedure</c> answers NULL for a server that has no such function, which makes the
    /// whole answer NULL and so not granted, instead of raising 42883 the way a function name would.
    /// </summary>
    public const string ProbeSql =
        "SELECT pg_catalog.has_function_privilege(current_user, pg_catalog.to_regprocedure('pg_catalog.pg_control_checkpoint()'), 'EXECUTE')";

    /// <summary>Cache TTL: a target's verdict is re-checked after this interval, since a GRANT takes effect with no reconnect.</summary>
    public static TimeSpan CacheTtl { get; set; } = TimeSpan.FromHours(1);

    private sealed record CacheEntry(bool Granted, DateTime CheckedAtUtc);

    private static readonly ConcurrentDictionary<string, CacheEntry> s_cache = new(StringComparer.Ordinal);

    /// <summary>
    /// Whether <paramref name="targetKey"/>'s login can execute <c>pg_control_checkpoint()</c>, from cache when the last
    /// check is under <see cref="CacheTtl"/> old, otherwise re-probed on <paramref name="connection"/> (already open).
    /// </summary>
    public static async ValueTask<bool> IsGrantedAsync(DbConnection connection, string targetKey, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(targetKey);

        if (s_cache.TryGetValue(targetKey, out var cached) && DateTime.UtcNow - cached.CheckedAtUtc < CacheTtl)
        {
            return cached.Granted;
        }

        using var command = connection.CreateCommand();
        command.CommandText = PgOwnStatement.Mark(ProbeSql);
        var result = await command.ExecuteScalarAsync(cancellationToken);

        var granted = result is bool b && b;
        s_cache[targetKey] = new CacheEntry(granted, DateTime.UtcNow);
        return granted;
    }

    /// <summary>Drops every cached verdict. Tests only.</summary>
    public static void Reset() => s_cache.Clear();

    /// <summary>
    /// Drops <paramref name="targetKey"/>'s verdict when it says granted, for a caller that has just seen a 42501: the grant
    /// was revoked, or the login changed, since the check. A verdict of not granted is left alone, so a target that never
    /// granted it is not re-probed every cycle.
    /// </summary>
    public static void InvalidateIfGranted(string targetKey)
    {
        ArgumentNullException.ThrowIfNull(targetKey);

        if (s_cache.TryGetValue(targetKey, out var cached) && cached.Granted)
        {
            s_cache.TryRemove(targetKey, out _);
        }
    }
}
