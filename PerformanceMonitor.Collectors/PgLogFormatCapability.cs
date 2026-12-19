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
/// Whether a target's <c>log_destination</c> includes <c>csvlog</c> (#4053 part a1b), cached per target on
/// the same shape <see cref="PgReadBinaryFileCapability"/> uses for its own grant check, so
/// <c>pg_log_events</c> asks at most once an hour rather than on every cycle.
///
/// <para><b>Why a cached probe rather than a CASE inside the query.</b> <c>log_destination</c> is a plain
/// GUC any role can read with <c>current_setting</c>, so unlike <see cref="PgReadBinaryFileCapability"/>
/// there is no permission concern that forces two distinct query texts chosen by an out-of-band check —
/// <c>PgLogEventsCollector.BuildQuery</c> could ask <c>current_setting('log_destination')</c> inline every
/// cycle for free. The cache exists anyway because <c>BuildQuery</c> is synchronous and has no connection of
/// its own to probe with: the format decision has to be made on the connection the runner is about to hand
/// the definition, before <c>BuildQuery</c> runs — the same shape <see cref="CollectorContext.PgReadBinaryFileGranted"/>
/// already has and for the same reason.</para>
///
/// <para><b>An hour, not connect time.</b> <c>log_destination</c> is a <c>SIGHUP</c> setting: an operator's
/// <c>ALTER SYSTEM</c> plus a reload takes effect with no restart and no reconnect, so pinning this to
/// connect-time facts on <see cref="CollectorTargetInfo"/> could leave a csvlog switch unnoticed for as long
/// as the connection happens to live. An hour bounds that instead, independent of connection lifetime —
/// <see cref="PgReadBinaryFileCapability.CacheTtl"/>'s own reasoning, restated here rather than shared,
/// because the two caches answer unrelated questions and must invalidate independently.</para>
///
/// <para><b>jsonlog wins over csvlog, which wins over stderr</b> (#4053 part a2). <c>pg_log_events</c>'s
/// own <c>BuildQuery</c> checks <see cref="CollectorContext.PgLogUsesJsonlog"/> before
/// <see cref="CollectorContext.PgLogUsesCsvlog"/>: a jsonlog record's fields are JSON-string-escaped, so a
/// value planted with a raw newline can never forge a record boundary the way an unescaped csvlog or
/// stderr field can (see <see cref="PgServerLogJsonParser"/>'s own remarks). Both flags can be true at once
/// when an operator lists both destinations; this cache answers both from the one probe and lets the
/// collector pick.</para>
///
/// <para><b>The same entry also holds <c>log_error_verbosity</c></b> (#12075), which decides whether the stderr readers take
/// a SQLSTATE front off a message (<see cref="ErrorVerbosityAsync"/>).</para>
/// </summary>
public static class PgLogFormatCapability
{
    /// <summary>
    /// True exactly when <c>csvlog</c> is one of the target's configured log destinations, and true (the
    /// second value) exactly when <c>jsonlog</c> is, spaces stripped and compared case-insensitively
    /// (PostgreSQL accepts <c>'Stderr, CSVlog'</c>) — the same normalisation <see cref="PgServerLogTail.TailCsvCteSql"/>'s
    /// and <see cref="PgServerLogTail.TailJsonCteSql"/>'s own <c>WHERE</c> clauses apply, spelled once here so
    /// the probe and the two queries can never disagree about what counts. Both values ride back as one
    /// scalar (#4053 part a2, the same shape <see cref="PgReadBinaryFileCapability.ProbeSql"/> uses for its
    /// own two-part answer), joined with a colon, so a cache miss costs one round trip rather than two —
    /// <c>IsCsvlogEnabledAsync</c> and <c>IsJsonlogEnabledAsync</c> share the same cached verdict.
    /// </summary>
    public const string ProbeSql =
        "SELECT ('csvlog' = ANY (pg_catalog.string_to_array(pg_catalog.lower(pg_catalog.replace(pg_catalog.current_setting('log_destination'), ' ', '')), ',')))::text "
        + "|| ':' || "
        + "('jsonlog' = ANY (pg_catalog.string_to_array(pg_catalog.lower(pg_catalog.replace(pg_catalog.current_setting('log_destination'), ' ', '')), ',')))::text";

    /// <summary>
    /// The target's <c>log_error_verbosity</c> and where its current value came from, <c>setting:source</c>, as one scalar
    /// (#12075). A separate statement from <see cref="ProbeSql"/>, run on the same connection only when a caller asks for
    /// the verbosity, and the answer rides in the same cache entry.
    /// </summary>
    public const string ErrorVerbositySql =
        "SELECT pg_catalog.concat_ws(':', s.setting, s.source) FROM pg_catalog.pg_settings AS s WHERE s.name = 'log_error_verbosity'";

    /// <summary>Cache TTL — a target's verdict is re-checked after this interval.</summary>
    public static TimeSpan CacheTtl { get; set; } = TimeSpan.FromHours(1);

    /// <summary>
    /// The collectors that read the csvlog tail when this cache says csvlog is on, and so whose no-file marker
    /// is evidence about THIS cache (#4053 review L1): <c>pg_log_events</c> (part a1b) and <c>pg_deadlocks</c>
    /// (part b1) and <c>pg_plan_capture</c> (part b2). A collector still reading only the stderr tail must NOT
    /// be listed: its own <see cref="PgNoStderrLogFileException"/> says nothing about whether csvlog is
    /// configured, and on a csvlog-only target it would drop this verdict every cycle. Deliberately narrower than
    /// <see cref="PgReadBinaryFileCapability"/>'s own grant cache, which is genuinely shared by all three.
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
    /// Whether <paramref name="targetKey"/>'s <c>log_destination</c> includes <c>csvlog</c>, from cache when
    /// the last check is under <see cref="CacheTtl"/> old, otherwise re-probed on <paramref name="connection"/>
    /// (which must already be open) and cached. <paramref name="targetKey"/> is the caller's stable identity
    /// for the target, the same key <see cref="PgReadBinaryFileCapability"/> uses.
    /// </summary>
    public static async ValueTask<bool> IsCsvlogEnabledAsync(DbConnection connection, string targetKey, CancellationToken cancellationToken)
    {
        var entry = await ProbeAsync(connection, targetKey, cancellationToken);
        return entry.UsesCsvlog;
    }

    /// <summary>
    /// Whether <paramref name="targetKey"/>'s <c>log_destination</c> includes <c>jsonlog</c> (#4053 part a2),
    /// from the SAME cached probe <see cref="IsCsvlogEnabledAsync"/> reads — one row answers both booleans,
    /// so calling one after the other on a cache miss still costs one round trip, not two.
    /// </summary>
    public static async ValueTask<bool> IsJsonlogEnabledAsync(DbConnection connection, string targetKey, CancellationToken cancellationToken)
    {
        var entry = await ProbeAsync(connection, targetKey, cancellationToken);
        return entry.UsesJsonlog;
    }

    /// <summary>
    /// The target's server-wide <c>log_error_verbosity</c> (#12075), from the SAME cache entry the csvlog and jsonlog
    /// answers live in, so it shares their <see cref="CacheTtl"/> and their <see cref="Invalidate"/>. The first ask for an
    /// entry sends <see cref="ErrorVerbositySql"/> on <paramref name="connection"/> (which must already be open) and
    /// stores the answer in the entry. <see cref="PgLogErrorVerbosity.Unknown"/> when the statement fails or returns no
    /// row, when the value is none of <c>terse</c>, <c>default</c> and <c>verbose</c>, and when its source is not a
    /// server-level one: a superuser can set the value for one session, role or database, and this connection's own
    /// session then sees that override instead of the server's. A failed read is not stored, so the next ask on the entry
    /// sends the statement again, and it changes neither the csvlog nor the jsonlog answer.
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
    /// <see cref="ErrorVerbosityAsync"/> on it sends <see cref="ErrorVerbositySql"/> again, at most once in the entry's
    /// lifetime: an entry that was forgotten once is left alone until <see cref="CacheTtl"/> or <see cref="Invalidate"/> ends it.
    /// Only the verbosity is cleared: the csvlog and jsonlog answers and the entry's age stay. An entry that is not there, or
    /// whose verbosity was not read, is left alone. Cleared only over the entry this call read, so a probe that replaced it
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
    /// Whether the cached verdict for <paramref name="targetKey"/> (fresh or not) says the target writes
    /// neither csvlog nor jsonlog, the only verdict a missing stderr file contradicts (#4053 a2 review W1).
    /// On a jsonlog-only target, pg_deadlocks and pg_plan_capture still read stderr and find no file every
    /// cycle; that fault agrees with a jsonlog verdict and must not clear it. False when nothing is cached.
    /// </summary>
    public static bool CachedVerdictIsStderrOnly(string targetKey) =>
        s_cache.TryGetValue(targetKey, out var cached) && !cached.UsesCsvlog && !cached.UsesJsonlog;

    /// <summary>
    /// Drops <paramref name="targetKey"/>'s cached verdict, so the next <see cref="IsCsvlogEnabledAsync"/>
    /// re-checks instead of waiting out <see cref="CacheTtl"/> (#4053 review L1). <c>log_destination</c> is
    /// SIGHUP and the verdict can be up to an hour stale: a target that just threw
    /// <see cref="PgNoCsvlogFileException"/> (the cache said csvlog, but csvlog was removed) or
    /// <see cref="PgNoStderrLogFileException"/> (the cache said stderr-only, but csvlog was just added) has
    /// direct evidence the cached verdict is wrong right now, the same shape
    /// <see cref="PgReadBinaryFileCapability.Invalidate"/> answers for a stale grant.
    /// </summary>
    public static void Invalidate(string targetKey)
    {
        ArgumentNullException.ThrowIfNull(targetKey);
        s_cache.TryRemove(targetKey, out _);
    }
}
