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
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Whether a target has granted <c>pg_read_binary_file</c> (#4046), cached per target so the grant is checked at most
/// once an hour rather than every cycle of each of the three log-tail collectors.
///
/// <para>A failed login can plant one byte that is not valid UTF-8 (0xFF) in the FATAL message <c>%u</c>/<c>%d</c> echo
/// into the log. <c>pg_read_file</c> returns <c>text</c>, which PostgreSQL validates against the database encoding, so
/// that byte throws 22021 for the whole 4 MB tail read and every reader sharing <see cref="PgServerLogTail.TailCteSql"/>
/// goes blind while it sits in the window. <c>pg_read_binary_file</c> returns <c>bytea</c> and has no such check. A
/// target that has not granted it must never be sent a query that references it: PostgreSQL checks a function's
/// permission at executor init, so even a <c>CASE</c> branch that is not taken throws. The two routes are therefore two
/// query texts, chosen by a check made first on its own round trip.</para>
///
/// <para><see cref="ProbeSql"/> is <c>has_function_privilege</c> against the exact argument types
/// <see cref="PgServerLogTail.TailCteSql"/> and <see cref="PgServerLogTail.TailCteBinarySql"/> use, so the answer is
/// exact for the overload actually called.</para>
///
/// <para>The binary route decodes in the database's own <c>server_encoding</c> (#4062), not hard-coded UTF-8.
/// SQL_ASCII is served although <see cref="PgServerEncoding"/> does not resolve it to a distinct code page: PostgreSQL
/// checks the text as UTF-8 on the way out, so the text route meets 22021 there too, and any text it returns is valid
/// UTF-8. <see cref="ProbeSql"/> answers the grant unconditionally and C# decides whether the encoding is served.
/// <see cref="IsGrantedAsync"/> returns granted-and-mapped, and <see cref="IsCachedAsUnsupportedEncoding"/> means
/// granted but unmapped (EUC_TW, LATIN6, LATIN8, LATIN10, MULE_INTERNAL, anything this runtime cannot resolve), so a
/// fault message can say the grant does not help.</para>
///
/// <para>The cache, not the connect-time <see cref="CollectorTargetInfo"/> facts: those live for the connection, which
/// can be days, and suit an extension that needs a restart. A <c>GRANT EXECUTE</c> takes effect immediately, so an hour
/// bounds how long an operator's fix goes unnoticed, as <c>PgBaselineProvider.CacheTtl</c> does.</para>
/// </summary>
public static class PgReadBinaryFileCapability
{
    /// <summary>
    /// The database's <c>server_encoding</c> and the privilege check against the exact argument types
    /// <see cref="PgServerLogTail.TailCteBinarySql"/> calls <c>pg_read_binary_file</c> with (PostgreSQL grants are
    /// per-overload). C# decides whether the binary route serves the encoding via <see cref="PgServerEncoding"/> (#4062).
    /// Both values ride back as one scalar joined with a colon, which no <c>server_encoding</c> name contains. Callable
    /// by any role.
    /// </summary>
    public const string ProbeSql =
        "SELECT pg_catalog.current_setting('server_encoding') || ':' || "
        + "pg_catalog.has_function_privilege(current_user, 'pg_catalog.pg_read_binary_file(text, bigint, bigint)', 'EXECUTE')::text";

    /// <summary>Cache TTL — a target's verdict is re-checked after this interval.</summary>
    public static TimeSpan CacheTtl { get; set; } = TimeSpan.FromHours(1);

    /* Granted is true when the privilege is granted AND PgServerEncoding maps the server_encoding: the binary
       route serves this target. Granted is null when the privilege IS granted but the encoding is not one
       PgServerEncoding maps: the grant does not help. Granted is false when the privilege is not granted,
       regardless of encoding. Encoding carries the mapped .NET Encoding when PgServerEncoding mapped the
       server_encoding (independent of Granted), so CollectorContext.PgLogEncoding can be filled from cache. */
    private sealed record CacheEntry(bool? Granted, Encoding? Encoding, DateTime CheckedAtUtc);

    /* Process-wide and static, like PgBaselineProvider's cache: "reset on restart" is then simply what a
       fresh process starts with — an empty dictionary — and needs no explicit action. Reset() below exists
       for tests, which share this process-wide state across cases and must not leak a verdict between them. */
    private static readonly ConcurrentDictionary<string, CacheEntry> s_cache = new(StringComparer.Ordinal);

    /// <summary>
    /// Whether <paramref name="targetKey"/> has granted <c>pg_read_binary_file</c>, from cache when the last check is
    /// under <see cref="CacheTtl"/> old, otherwise re-probed on <paramref name="connection"/> (already open) and cached.
    /// <paramref name="targetKey"/> is the server's storage name, the value <see cref="CollectorContext.ServerName"/>
    /// carries.
    /// </summary>
    public static async ValueTask<bool> IsGrantedAsync(DbConnection connection, string targetKey, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(targetKey);

        if (s_cache.TryGetValue(targetKey, out var cached) && DateTime.UtcNow - cached.CheckedAtUtc < CacheTtl)
        {
            return cached.Granted == true;
        }

        using var command = connection.CreateCommand();
        command.CommandText = PgOwnStatement.Mark(ProbeSql);
        var result = await command.ExecuteScalarAsync(cancellationToken);

        bool? granted;
        Encoding? mappedEncoding = null;

        if (result is string combined)
        {
            var separator = combined.LastIndexOf(':');
            if (separator >= 0
                && bool.TryParse(combined[(separator + 1)..], out var privilegeGranted))
            {
                var serverEncodingName = combined[..separator];
                var mapped = PgServerEncoding.TryGet(serverEncodingName, out var encoding);

                if (mapped)
                {
                    mappedEncoding = encoding;
                }

                granted = !privilegeGranted ? false : mapped ? true : (bool?)null;
            }
            else
            {
                granted = null;
            }
        }
        else
        {
            granted = null;
        }

        s_cache[targetKey] = new CacheEntry(granted, mappedEncoding, DateTime.UtcNow);
        return granted == true;
    }

    /// <summary>
    /// The cached <see cref="Encoding"/> for <paramref name="targetKey"/> without a round trip, taken after
    /// <see cref="IsGrantedAsync"/> has run this cycle. False when nothing is cached or the encoding is one
    /// <see cref="PgServerEncoding"/> does not map, the caller's cue to leave <see cref="CollectorContext.PgLogEncoding"/>
    /// unset and stay on the text route.
    /// </summary>
    public static bool TryGetCachedEncoding(string targetKey, [System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out Encoding? encoding)
    {
        ArgumentNullException.ThrowIfNull(targetKey);

        if (s_cache.TryGetValue(targetKey, out var cached) && cached.Encoding is not null)
        {
            encoding = cached.Encoding;
            return true;
        }

        encoding = null;
        return false;
    }

    /// <summary>Drops every cached verdict. Tests only — a real restart already starts with an empty cache.</summary>
    public static void Reset() => s_cache.Clear();

    /// <summary>
    /// Drops <paramref name="targetKey"/>'s cached verdict so the next <see cref="IsGrantedAsync"/> re-checks instead of
    /// waiting out <see cref="CacheTtl"/>, for a caller that has seen a fault saying the verdict is stale.
    /// </summary>
    public static void Invalidate(string targetKey)
    {
        ArgumentNullException.ThrowIfNull(targetKey);
        s_cache.TryRemove(targetKey, out _);
    }

    /// <summary>
    /// The cached verdict for <paramref name="targetKey"/> without a round trip and without refreshing an expired entry,
    /// for <see cref="PgReadBinaryFileAdvisory"/> after <see cref="IsGrantedAsync"/> has run this cycle. Returns false with
    /// <paramref name="granted"/> unset when nothing is cached (a managed target reading its log through the RDS API never
    /// calls <see cref="IsGrantedAsync"/>) and for a database whose encoding <see cref="PgServerEncoding"/> does not map.
    /// </summary>
    public static bool TryGetCachedVerdict(string targetKey, out bool granted)
    {
        ArgumentNullException.ThrowIfNull(targetKey);

        if (s_cache.TryGetValue(targetKey, out var cached) && cached.Granted is { } verdict)
        {
            granted = verdict;
            return true;
        }

        granted = false;
        return false;
    }

    /// <summary>
    /// True when <paramref name="targetKey"/>'s cached check found the privilege granted on a database whose
    /// <c>server_encoding</c> <see cref="PgServerEncoding"/> does not map. A grant cannot change that, so a fault message
    /// says so and a planted-byte fault leaves this entry in place. Takes no round trip and does not refresh an expired
    /// entry.
    /// </summary>
    public static bool IsCachedAsUnsupportedEncoding(string targetKey)
    {
        ArgumentNullException.ThrowIfNull(targetKey);
        return s_cache.TryGetValue(targetKey, out var cached) && cached.Granted is null;
    }
}
