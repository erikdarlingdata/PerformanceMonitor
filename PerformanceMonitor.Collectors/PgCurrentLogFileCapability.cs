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
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Whether the monitoring login can execute <c>pg_current_logfile(text)</c> (#12102), cached per target for an
/// hour, the same shape and lifetime as <see cref="PgReadBinaryFileCapability"/>.
///
/// <para><b>Why a probe and not a guard in the tail.</b> The log tail names the file the server is writing through
/// <c>pg_current_logfile</c>, and <c>pg_monitor</c> holds EXECUTE on it. A login that was granted <c>pg_ls_logdir()</c>
/// and <c>pg_read_file</c> one by one has no such right, and PostgreSQL checks a function's EXECUTE when the statement
/// starts, so a <c>CASE</c> or a <c>has_function_privilege</c> inside the tail text still fails the whole statement
/// with 42501. The check is therefore its own statement, made first, and
/// <see cref="PgServerLogTail.WithResume"/> sends the tail without the call (<see cref="WithoutCurrentFile"/>) when the
/// answer is no. That text is the listing-only pick the tail used before #12102, so a login without the grant keeps
/// reading the log exactly as it did.</para>
/// </summary>
public static class PgCurrentLogFileCapability
{
    /// <summary>The privilege check against the exact argument type the tail calls the function with.</summary>
    public const string ProbeSql =
        "SELECT pg_catalog.has_function_privilege(current_user, 'pg_catalog.pg_current_logfile(text)', 'EXECUTE')";

    /// <summary>Cache TTL: a target's verdict is re-checked after this interval, since a GRANT takes effect with no reconnect.</summary>
    public static TimeSpan CacheTtl { get; set; } = TimeSpan.FromHours(1);

    private sealed record CacheEntry(bool Granted, DateTime CheckedAtUtc);

    private static readonly ConcurrentDictionary<string, CacheEntry> s_cache = new(StringComparer.Ordinal);

    private static readonly Regex s_call = new(
        @"pg_catalog\.pg_current_logfile\('(?:stderr|csvlog|jsonlog)'\)",
        RegexOptions.CultureInvariant | RegexOptions.Compiled, TimeSpan.FromSeconds(1));

    /// <summary>
    /// <paramref name="text"/> with every <c>pg_current_logfile(...)</c> call replaced by a NULL text, so the tail never
    /// references the function. NULL is what the call answers when the server names no file, so <c>newest</c> then falls
    /// back to <c>modification DESC, name DESC</c> exactly as before #12102.
    /// </summary>
    public static string WithoutCurrentFile(string text)
    {
        ArgumentNullException.ThrowIfNull(text);
        return s_call.Replace(text, "CAST(NULL AS text)");
    }

    /// <summary>
    /// Whether <paramref name="targetKey"/>'s login can execute <c>pg_current_logfile(text)</c>, from cache when the last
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
