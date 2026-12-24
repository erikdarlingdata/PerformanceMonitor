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
/// The once-a-day nudge for a self-hosted target still on the text route, not granted <c>pg_read_binary_file</c> (#4046). Earlier than
/// the 22021 fault message in <c>DarlingWorker.PostgresFaultOutcome</c>, which needs a bad byte in the window.
/// <para>Static like <see cref="PgReadBinaryFileCapability"/>'s cache, so a restart notes again. <see cref="Reset"/> is for tests.</para>
/// <para>Only <c>pg_log_events</c> applies it (gated in <c>DarlingWorker.RunOneAsync</c>), so one note a day covers all three log
/// tails.</para>
/// </summary>
public static class PgReadBinaryFileAdvisory
{
    /// <summary>
    /// The three facts the sentence carries (#4046): the readers are on the text route, one invalid byte a failed login
    /// can plant blinds all three for as long as it sits in the 4 MB window, and the grant that switches the target to
    /// the binary route.
    /// </summary>
    public const string Sentence =
        "This target's three log readers (pg_log_events, pg_deadlocks, pg_plan_capture) are on the text "
        + "route, pg_read_file: one byte that is not valid UTF-8, which a client can plant with nothing but "
        + "a failed login, blinds all three until it leaves the 4 MB tail window (#4046). Grant EXECUTE ON "
        + "FUNCTION pg_read_binary_file(text, bigint, bigint) to the monitoring role and the collector "
        + "switches to the binary route on its own, which carries no such failure.";

    /// <summary>How often a target may be noted again. Settable for tests; a real process never sets it.</summary>
    public static TimeSpan NoteInterval { get; set; } = TimeSpan.FromHours(24);

    /// <summary>The clock <see cref="ShouldNote"/> reads. Null, the default, is the wall clock; a test sets a clock it
    /// steps across <see cref="NoteInterval"/> instead of waiting the interval out. A real process never sets it.</summary>
    internal static Func<DateTime>? ClockForTests { get; set; }

    private static DateTime UtcNow() => ClockForTests?.Invoke() ?? DateTime.UtcNow;

    /* Process-wide and static for the reason the type header gives. Ordinal keys: targetKey is
       CollectorContext.ServerName / ServerRuntime.StorageName, compared exactly as PgReadBinaryFileCapability
       already compares it. */
    private static readonly ConcurrentDictionary<string, DateTime> s_lastNotedUtc = new(StringComparer.Ordinal);

    /// <summary>
    /// True the first time <paramref name="targetKey"/> is asked, and again once <see cref="NoteInterval"/> has passed
    /// since the last true answer. Recording happens on the same call that returns true, so a caller must use the true
    /// answer (<c>DarlingWorker.RunOneAsync</c> does, once per cycle per target).
    /// </summary>
    public static bool ShouldNote(string targetKey)
    {
        ArgumentNullException.ThrowIfNull(targetKey);

        var now = UtcNow();

        /* #4732: a stamp ahead of the clock (it stepped back since the note) is replaced by this reading and counted
           from there. This project references PerformanceMonitor.Common, but the COMPILED assembly must carry no
           reference to it (PerfmonCounterTypeTests pins that on the compiled assembly's referenced assemblies), so
           LastFiredStamp, which lives in Common, cannot be called from here: the rule it holds for stamps kept in
           maps is spelled out here. */
        if (s_lastNotedUtc.TryGetValue(targetKey, out var last))
        {
            if (last > now)
            {
                last = now;
                s_lastNotedUtc[targetKey] = now;
            }

            if (now - last < NoteInterval)
            {
                return false;
            }
        }

        s_lastNotedUtc[targetKey] = now;
        return true;
    }

    /// <summary>Drops every recorded "already noted" verdict. Tests only.</summary>
    public static void Reset() => s_lastNotedUtc.Clear();
}
