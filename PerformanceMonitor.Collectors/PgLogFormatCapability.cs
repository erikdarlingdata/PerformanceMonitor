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
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Whether a target's <c>log_destination</c> includes <c>csvlog</c> (#4053), cached per target like
/// <see cref="PgReadBinaryFileCapability"/>, so <c>pg_log_events</c> asks at most once an hour.
///
/// <para>The cache exists because <c>BuildQuery</c> is synchronous with no connection of its own: the format decision is made
/// on the runner's connection before <c>BuildQuery</c> runs, as <see cref="CollectorContext.PgReadBinaryFileGranted"/> does.</para>
///
/// <para>An hour, not connect time: <c>log_destination</c> is a <c>SIGHUP</c> setting, so <c>ALTER SYSTEM</c> plus a reload
/// takes effect with no reconnect, and connect-time facts on <see cref="CollectorTargetInfo"/> could miss a csvlog switch for
/// as long as the connection lives. The two caches answer unrelated questions and invalidate independently.</para>
///
/// <para>jsonlog wins over csvlog, which wins over stderr (#4053). <c>BuildQuery</c> checks
/// <see cref="CollectorContext.PgLogUsesJsonlog"/> first: a jsonlog field is JSON-string-escaped, so a planted raw newline
/// cannot forge a record boundary (see <see cref="PgServerLogJsonParser"/>). Both flags can be true when an operator lists
/// both destinations.</para>
///
/// <para>The same entry also holds <c>log_error_verbosity</c> (#12075), which decides whether the stderr readers take a
/// SQLSTATE front off a message (<see cref="ErrorVerbosityAsync"/>).</para>
/// </summary>
public static class PgLogFormatCapability
{
    /// <summary>
    /// True exactly when <c>csvlog</c> is one of the target's log destinations, and (the second value) when <c>jsonlog</c> is,
    /// spaces stripped and compared case-insensitively (PostgreSQL accepts <c>'Stderr, CSVlog'</c>), the same normalisation
    /// <see cref="PgServerLogTail.TailCsvCteSql"/> and <see cref="PgServerLogTail.TailJsonCteSql"/> apply, so the probe and the
    /// queries cannot disagree. Both ride back as one colon-joined scalar (#4053), one round trip shared by
    /// <c>IsCsvlogEnabledAsync</c> and <c>IsJsonlogEnabledAsync</c>.
    /// </summary>
    public const string ProbeSql =
        "SELECT ('csvlog' = ANY (pg_catalog.string_to_array(pg_catalog.lower(pg_catalog.replace(pg_catalog.current_setting('log_destination'), ' ', '')), ',')))::text "
        + "|| ':' || "
        + "('jsonlog' = ANY (pg_catalog.string_to_array(pg_catalog.lower(pg_catalog.replace(pg_catalog.current_setting('log_destination'), ' ', '')), ',')))::text";

    /// <summary>
    /// The target's <c>log_error_verbosity</c> and where its value came from, <c>setting:source</c>, as one scalar (#12075).
    /// A separate statement from <see cref="ProbeSql"/>, run on the same connection only when a caller asks, and the answer
    /// rides in the same cache entry.
    /// </summary>
    public const string ErrorVerbositySql =
        "SELECT pg_catalog.concat_ws(':', s.setting, s.source) FROM pg_catalog.pg_settings AS s WHERE s.name = 'log_error_verbosity'";

    /// <summary>Cache TTL — a target's verdict is re-checked after this interval.</summary>
    public static TimeSpan CacheTtl { get; set; } = TimeSpan.FromHours(1);

    /// <summary>
    /// The collectors that read the csvlog tail when this cache says csvlog is on, and so whose no-file marker is evidence
    /// about THIS cache (#4053): <c>pg_log_events</c>, <c>pg_deadlocks</c> and <c>pg_plan_capture</c>. A collector still reading
    /// only the stderr tail must NOT be listed: its <see cref="PgNoStderrLogFileException"/> says nothing about csvlog, and on a
    /// csvlog-only target it would drop this verdict every cycle. Narrower than <see cref="PgReadBinaryFileCapability"/>'s grant
    /// cache, which all three share.
    /// </summary>
    public static readonly IReadOnlySet<string> RoutedCollectors = new HashSet<string>(StringComparer.Ordinal)
    {
        "pg_log_events",
        "pg_deadlocks",
        "pg_plan_capture",
    };

    /* ErrorVerbosity is null until a caller asks for it (#12075); the entry keeps the csvlog and jsonlog answers' own
       CheckedAtUtc, so all three share one lifetime and one invalidation. ErrorVerbosityForgotten is set when the setting
       is forgotten (#12078), so an entry forgets it at most once. */
    private sealed record CacheEntry(bool UsesCsvlog, bool UsesJsonlog, DateTime CheckedAtUtc, PgLogErrorVerbosity? ErrorVerbosity = null, bool ErrorVerbosityForgotten = false);

    /* The sources a server-level setting has (pg_settings.source): the compiled default, the configuration file
       (which ALTER SYSTEM writes too), the command line and an environment variable. Role, database and session
       sources, and the rest, are not the server's own value. */
    private static readonly HashSet<string> s_serverWideSources = new(StringComparer.OrdinalIgnoreCase)
    {
        "default",
        "configuration file",
        "command line",
        "environment variable",
    };

    /* Process-wide and static, like PgReadBinaryFileCapability's own cache: "reset on restart" is simply
       what a fresh process starts with. Reset() below exists for tests, which share this process-wide
       state across cases and must not leak a verdict between them. */
    private static readonly ConcurrentDictionary<string, CacheEntry> s_cache = new(StringComparer.Ordinal);

    /// <summary>
    /// Whether <paramref name="targetKey"/>'s <c>log_destination</c> includes <c>csvlog</c>, from cache when the last check is
    /// under <see cref="CacheTtl"/> old, otherwise re-probed on <paramref name="connection"/> (already open) and cached.
    /// <paramref name="targetKey"/> is the caller's stable identity for the target, as in <see cref="PgReadBinaryFileCapability"/>.
    /// </summary>
    public static async ValueTask<bool> IsCsvlogEnabledAsync(DbConnection connection, string targetKey, CancellationToken cancellationToken)
    {
        var entry = await ProbeAsync(connection, targetKey, cancellationToken);
        return entry.UsesCsvlog;
    }

    /// <summary>
    /// Whether <paramref name="targetKey"/>'s <c>log_destination</c> includes <c>jsonlog</c> (#4053), from the SAME cached probe
    /// <see cref="IsCsvlogEnabledAsync"/> reads, so both on a cache miss cost one round trip.
    /// </summary>
    public static async ValueTask<bool> IsJsonlogEnabledAsync(DbConnection connection, string targetKey, CancellationToken cancellationToken)
    {
        var entry = await ProbeAsync(connection, targetKey, cancellationToken);
        return entry.UsesJsonlog;
    }

    /// <summary>
    /// The target's server-wide <c>log_error_verbosity</c> (#12075), from the SAME cache entry as the csvlog and jsonlog
    /// answers, sharing their <see cref="CacheTtl"/> and <see cref="Invalidate"/>. The first ask for an entry sends
    /// <see cref="ErrorVerbositySql"/> on <paramref name="connection"/> (already open). <see cref="PgLogErrorVerbosity.Unknown"/>
    /// when the statement fails or returns no row, when the value is none of <c>terse</c>, <c>default</c> and <c>verbose</c>, and
    /// when its source is not server-level: a superuser can set it for one session, role or database, and this connection's
    /// session then sees that override. A failed read is not stored, so the next ask sends the statement again.
    /// </summary>
    public static async ValueTask<PgLogErrorVerbosity> ErrorVerbosityAsync(DbConnection connection, string targetKey, CancellationToken cancellationToken)
    {
        var entry = await ProbeAsync(connection, targetKey, cancellationToken);

        if (entry.ErrorVerbosity is { } known)
        {
            return known;
        }

        PgLogErrorVerbosity verbosity;

        try
        {
            using var command = connection.CreateCommand();
            command.CommandText = PgOwnStatement.Mark(ErrorVerbositySql);
            verbosity = ParseErrorVerbosity(await command.ExecuteScalarAsync(cancellationToken));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* #12075: a failed read is not stored, so the next ask on this entry sends the statement again. The stderr
               readers keep their rule for an unread setting meanwhile, and the answers above stand. */
            return PgLogErrorVerbosity.Unknown;
        }

        /* Stored only over the entry this read started from, so a probe that replaced it meanwhile is not overwritten. */
        s_cache.TryUpdate(targetKey, entry with { ErrorVerbosity = verbosity }, entry);
        return verbosity;
    }

    /// <summary>
    /// Forgets <paramref name="targetKey"/>'s cached <c>log_error_verbosity</c> (#12078), so the next
    /// <see cref="ErrorVerbosityAsync"/> sends <see cref="ErrorVerbositySql"/> again, at most once in the entry's lifetime: an
    /// entry forgotten once is left alone until <see cref="CacheTtl"/> or <see cref="Invalidate"/> ends it. The csvlog and
    /// jsonlog answers and the entry's age stay. Cleared only over the entry this call read, so a probe that replaced it
    /// meanwhile is not overwritten.
    /// </summary>
    public static void ForgetErrorVerbosity(string targetKey)
    {
        ArgumentNullException.ThrowIfNull(targetKey);

        if (s_cache.TryGetValue(targetKey, out var entry) && entry.ErrorVerbosity is not null && !entry.ErrorVerbosityForgotten)
        {
            s_cache.TryUpdate(targetKey, entry with { ErrorVerbosity = null, ErrorVerbosityForgotten = true }, entry);
        }
    }

    /// <summary>
    /// The <c>log_error_verbosity</c> <paramref name="targetKey"/>'s cache entry holds (#12078), whatever the entry's age, for a cycle
    /// that cannot read the target, else <see cref="PgLogErrorVerbosity.Unknown"/>. No connection and no statement.
    /// </summary>
    public static PgLogErrorVerbosity CachedErrorVerbosity(string targetKey)
    {
        ArgumentNullException.ThrowIfNull(targetKey);

        return s_cache.TryGetValue(targetKey, out var entry) && entry.ErrorVerbosity is { } known
            ? known
            : PgLogErrorVerbosity.Unknown;
    }

    private static PgLogErrorVerbosity ParseErrorVerbosity(object? scalar)
    {
        if (scalar is not string text)
        {
            return PgLogErrorVerbosity.Unknown;
        }

        var separator = text.IndexOf(':');

        if (separator < 0 || !s_serverWideSources.Contains(text[(separator + 1)..].Trim()))
        {
            return PgLogErrorVerbosity.Unknown;
        }

        var setting = text[..separator].Trim();

        if (string.Equals(setting, "verbose", StringComparison.OrdinalIgnoreCase))
        {
            return PgLogErrorVerbosity.Verbose;
        }

        if (string.Equals(setting, "default", StringComparison.OrdinalIgnoreCase))
        {
            return PgLogErrorVerbosity.Default;
        }

        return string.Equals(setting, "terse", StringComparison.OrdinalIgnoreCase)
            ? PgLogErrorVerbosity.Terse
            : PgLogErrorVerbosity.Unknown;
    }

    private static async ValueTask<CacheEntry> ProbeAsync(DbConnection connection, string targetKey, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(targetKey);

        if (s_cache.TryGetValue(targetKey, out var cached) && DateTime.UtcNow - cached.CheckedAtUtc < CacheTtl)
        {
            return cached;
        }

        using var command = connection.CreateCommand();
        command.CommandText = PgOwnStatement.Mark(ProbeSql);
        var result = await command.ExecuteScalarAsync(cancellationToken);

        var usesCsvlog = false;
        var usesJsonlog = false;

        if (result is string combined)
        {
            var separator = combined.IndexOf(':');

            if (separator >= 0)
            {
                _ = bool.TryParse(combined[..separator], out usesCsvlog);
                _ = bool.TryParse(combined[(separator + 1)..], out usesJsonlog);
            }
        }

        var entry = new CacheEntry(usesCsvlog, usesJsonlog, DateTime.UtcNow);
        s_cache[targetKey] = entry;
        return entry;
    }

    /// <summary>Drops every cached verdict. Tests only — a real restart already starts with an empty cache.</summary>
    public static void Reset() => s_cache.Clear();

    /// <summary>
    /// Whether the cached verdict for <paramref name="targetKey"/> (fresh or not) says the target writes neither csvlog nor
    /// jsonlog, the only verdict a missing stderr file contradicts (#4053). On a jsonlog-only target, pg_deadlocks and
    /// pg_plan_capture still read stderr and find no file every cycle, which agrees with a jsonlog verdict and must not clear it.
    /// False when nothing is cached.
    /// </summary>
    public static bool CachedVerdictIsStderrOnly(string targetKey) =>
        s_cache.TryGetValue(targetKey, out var cached) && !cached.UsesCsvlog && !cached.UsesJsonlog;

    /// <summary>
    /// Drops <paramref name="targetKey"/>'s cached verdict so the next <see cref="IsCsvlogEnabledAsync"/> re-checks instead of
    /// waiting out <see cref="CacheTtl"/> (#4053). <c>log_destination</c> is SIGHUP, so a target that just threw
    /// <see cref="PgNoCsvlogFileException"/> or <see cref="PgNoStderrLogFileException"/> has direct evidence the verdict is
    /// wrong, as <see cref="PgReadBinaryFileCapability.Invalidate"/> does for a stale grant.
    /// </summary>
    public static void Invalidate(string targetKey)
    {
        ArgumentNullException.ThrowIfNull(targetKey);
        s_cache.TryRemove(targetKey, out _);
    }
}
