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
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Whether a target has granted read access to <c>pg_file_settings</c> (#4251), cached per target for an hour so the grant is not checked on every
/// <c>pg_server_config</c> cycle.
///
/// <para><c>pg_settings.pending_restart</c> is only true on the connection that was open when <c>pg_reload_conf()</c> ran, so the collector's fresh connection
/// reads <c>false</c> for a setting that is pending a restart. <c>pg_file_settings</c> is read from the file, so a <c>postmaster</c>-context row with error
/// <c>'setting could not be applied'</c> is pending regardless of the connection.</para>
///
/// <para>Superusers only by default (https://www.postgresql.org/docs/current/view-pg-file-settings.html). <see cref="IsReadableAsync"/> probes
/// <c>has_table_privilege</c> and <c>has_function_privilege</c> together, because both grants are required and independent: <c>GRANT SELECT ON pg_file_settings</c>
/// alone still fails with <c>permission denied for function pg_show_all_file_settings</c>, since the view's owner privilege covers tables it reads, not functions it calls.
/// <see cref="PgServerConfigCollector"/> picks one of its two query texts before either runs, as <see cref="PgReadBinaryFileCapability"/> does.</para>
///
/// <para>A <c>GRANT</c> takes effect immediately with no reconnect, so the hour cache (not a connect-time fact) bounds how long a fix goes unnoticed
/// (<see cref="PgReadBinaryFileCapability.CacheTtl"/>).</para>
/// </summary>
public static class PgFileSettingsCapability
{
    /// <summary>
    /// Both grants a real <c>SELECT FROM pg_file_settings</c> needs: <c>SELECT</c> on the view and <c>EXECUTE</c> on the function it wraps, checked against the
    /// calling role independently. Safe to send unconditionally, since both check functions are callable by any role and only the answer can be false.
    ///
    /// <para><c>to_regclass</c>/<c>to_regprocedure</c> make a target without the view or function answer <c>NULL</c> instead of raising 42P01/42883, and
    /// <c>coalesce(..., false)</c> reads that as "not readable", so it does not fail every <c>pg_server_config</c> cycle uncached.</para>
    ///
    /// <para>A second fact rides in the same round trip, joined with <c>:</c> (as <see cref="PgReadBinaryFileCapability"/> carries an encoding): whether
    /// <c>pg_catalog.version()</c> matches <see cref="WindowsVacuumTick.WindowsVersionPattern"/>, case-insensitively. PostgreSQL up to 16 reads
    /// "...compiled by Visual C++ build ...", 17 and later "...on x86_64-windows, compiled by msvc-...". The stale <c>pending_restart</c> only happens on Windows,
    /// so callers gate the caveat, the log line and the enhanced query on this fact as well as on <see cref="IsReadableAsync"/>.</para>
    /// </summary>
    public const string ProbeSql =
        "SELECT coalesce(pg_catalog.has_table_privilege(current_user, "
        + "pg_catalog.to_regclass('pg_catalog.pg_file_settings'), 'SELECT') "
        + "AND pg_catalog.has_function_privilege(current_user, "
        + "pg_catalog.to_regprocedure('pg_catalog.pg_show_all_file_settings()'), 'EXECUTE'), false)::text "
        + "|| ':' || (pg_catalog.version() ~* '" + WindowsVacuumTick.WindowsVersionPattern + "')::text";

    /// <summary>
    /// The line <c>get_pg_server_config</c> and <c>get_pg_logging_audit</c> attach when the target is Windows AND its cached verdict says <c>pg_file_settings</c>
    /// is unreadable (#4251). Never attached on a non-Windows target: there every backend inherits the flag from the postmaster, so <c>pending_restart</c> is correct
    /// and the grants would fix nothing.
    /// </summary>
    public const string UnreadableCaveat =
        "pending_restart above can under-report on this Windows PostgreSQL server: on Windows, a connection "
        + "opened after pg_reload_conf() reads pending_restart = false for a setting that is still waiting for a "
        + "restart, and this collector opens a new connection every cycle. Reading pg_file_settings closes that "
        + "gap, but it needs two grants: GRANT SELECT ON pg_file_settings and GRANT EXECUTE ON FUNCTION "
        + "pg_show_all_file_settings() to the monitoring role. Both are superuser-only by default for a reason: "
        + "they show every line of every configuration file, including lines that are not the running value "
        + "(a superseded or misspelled primary_conninfo with its password, for example) and each file's path. "
        + "Grant them only if that exposure is acceptable for this role; the collector reads nothing from the "
        + "view but a setting's name and its error text.";

    /// <summary>Cache TTL — a target's verdict is re-checked after this interval.</summary>
    public static TimeSpan CacheTtl { get; set; } = TimeSpan.FromHours(1);

    /// <summary>#4251 round-1 review, H1(a): <see cref="IsWindowsTarget"/> rides alongside <see cref="Readable"/>
    /// from the same probe round trip, so a caller can tell "not readable, and it matters" from "not readable,
    /// and it does not" without a second query.</summary>
    private sealed record CacheEntry(bool Readable, bool IsWindowsTarget, DateTime CheckedAtUtc);

    /* Process-wide and static, like PgReadBinaryFileCapability's cache: "reset on restart" is then simply
       what a fresh process starts with — an empty dictionary — and needs no explicit action. Reset() below
       exists for tests, which share this process-wide state across cases and must not leak a verdict
       between them. */
    private static readonly ConcurrentDictionary<string, CacheEntry> s_cache = new(StringComparer.Ordinal);

    /* Separate from s_cache and never cleared by a TTL refresh: the brief this exists for is "log it once",
       not "log it once an hour" — an hourly re-check that still finds the view unreadable must not re-log
       every hour. Cleared only by Reset(), like the verdict cache itself. */
    private static readonly ConcurrentDictionary<string, byte> s_logged = new(StringComparer.Ordinal);

    /// <summary>
    /// Whether <paramref name="targetKey"/> can read <c>pg_file_settings</c>, from cache when the last check is under <see cref="CacheTtl"/> old, otherwise
    /// re-probed on <paramref name="connection"/> (which must already be open). <paramref name="targetKey"/> is the caller's stable identity for the target
    /// (Darling uses the storage name, as in <see cref="CollectorContext.ServerName"/>).
    /// </summary>
    public static async ValueTask<bool> IsReadableAsync(DbConnection connection, string targetKey, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(targetKey);

        if (s_cache.TryGetValue(targetKey, out var cached) && DateTime.UtcNow - cached.CheckedAtUtc < CacheTtl)
        {
            return cached.Readable;
        }

        using var command = connection.CreateCommand();
        command.CommandText = PgOwnStatement.Mark(ProbeSql);
        var result = await command.ExecuteScalarAsync(cancellationToken);

        /* "readable:isWindows" - see ProbeSql's own remarks (#4251 round-1 review, H1(a)) for why a second
           fact rides here rather than costing a second round trip, the same "combined:bool" shape
           PgReadBinaryFileCapability.IsGrantedAsync parses for its own encoding-plus-verdict scalar. The
           separator is REQUIRED, matching that parser: a scalar with no ':' is not "the readable half with
           an empty Windows half", it is malformed, and both facts read as false, same as an unparsable half
           on either side of a present separator. */
        var readable = false;
        var isWindowsTarget = false;
        if (result is string text)
        {
            var separator = text.IndexOf(':');
            if (separator >= 0)
            {
                readable = bool.TryParse(text[..separator], out var parsedReadable) && parsedReadable;
                isWindowsTarget = bool.TryParse(text[(separator + 1)..], out var parsedWindows) && parsedWindows;
            }
        }

        s_cache[targetKey] = new CacheEntry(readable, isWindowsTarget, DateTime.UtcNow);
        return readable;
    }

    /// <summary>
    /// The cached verdict for <paramref name="targetKey"/> without a round trip and without refreshing an expired entry, for a reader that runs after
    /// <see cref="IsReadableAsync"/> in the same cycle. Returns false with <paramref name="readable"/> and <paramref name="isWindowsTarget"/> unset when nothing is cached.
    /// Show the caveat only when this returns true, <paramref name="readable"/> is false AND <paramref name="isWindowsTarget"/> is true (#4251).
    /// </summary>
    public static bool TryGetCachedVerdict(string targetKey, out bool readable, out bool isWindowsTarget)
    {
        ArgumentNullException.ThrowIfNull(targetKey);

        if (s_cache.TryGetValue(targetKey, out var cached))
        {
            readable = cached.Readable;
            isWindowsTarget = cached.IsWindowsTarget;
            return true;
        }

        readable = false;
        isWindowsTarget = false;
        return false;
    }

    /// <summary>
    /// True the first time <paramref name="targetKey"/> is found unreadable, false after, even across an hourly re-check, so the finding logs once.
    /// Call once per collection cycle per target, as <see cref="PgReadBinaryFileAdvisory.ShouldNote"/> requires of its latch.
    /// </summary>
    public static bool ShouldLogUnreadable(string targetKey)
    {
        ArgumentNullException.ThrowIfNull(targetKey);
        return s_logged.TryAdd(targetKey, 0);
    }

    /// <summary>Drops every cached verdict and every "already logged" latch. Tests only — a real restart
    /// already starts with both empty.</summary>
    public static void Reset()
    {
        s_cache.Clear();
        s_logged.Clear();
    }

    /// <summary>
    /// Drops <paramref name="targetKey"/>'s cached verdict so the next <see cref="IsReadableAsync"/> re-checks. Keeps the "already logged" latch, so a
    /// grant that is revoked again does not re-log.
    /// </summary>
    public static void Invalidate(string targetKey)
    {
        ArgumentNullException.ThrowIfNull(targetKey);
        s_cache.TryRemove(targetKey, out _);
    }
}
