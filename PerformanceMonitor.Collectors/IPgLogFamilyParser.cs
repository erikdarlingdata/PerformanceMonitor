/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// One log family's parser (#3601). A family is a kind of line PostgreSQL writes (an error, a connection, a lock-wait
/// report) and its parser recognises that kind and lifts the structure out of it.
///
/// <para>A parser sees a <see cref="PgLogEntry"/> with the prefix read, the zone checked and the companion lines
/// attached, and returns a <see cref="PgLogEvent"/> through <see cref="PgLogEvent.From"/>, which normalizes the SQL.
/// It knows nothing of the transport, touches no cursor and cannot store a statement's text. A new family is one class
/// and one line in <see cref="PgLogEventClassifier.DefaultParsers"/> (#3602, #3603), and lifted structure rides the
/// same row as nullable columns (<see cref="PgLogEventMetrics"/>, V130).</para>
///
/// <para>Parsers are consulted in registration order and the first to accept wins. The error family goes first, on
/// severity, so a <c>FATAL</c> connection failure is an error event carrying its SQLSTATE. The LOG-level families
/// follow, on message shape.</para>
/// </summary>
public interface IPgLogFamilyParser
{
    /// <summary>The family name this parser emits — one of <see cref="PgLogFamilies.All"/>.</summary>
    string Family { get; }

    /// <summary>
    /// Whether this entry is one of this family's, and if so the event to store. False means "not mine" and the
    /// classifier asks the next parser. A parser must not accept an entry it did not recognise just because it could
    /// build a row from it, or a generic family swallows a specific one registered after it.
    /// </summary>
    bool TryParse(in PgLogEntry entry, out PgLogEvent logEvent);
}

/// <summary>
/// The family vocabulary of <c>collect.pg_log_events</c> (#3601): the closed set the <c>family</c> column takes and
/// the read's <c>family</c> filter validates against.
///
/// <para><see cref="Error"/>, <see cref="Connection"/>, <see cref="LockWait"/>, <see cref="TempFile"/> (#3602) and
/// <see cref="Autovacuum"/> (#3603) have parsers. <see cref="Checkpoint"/> is recognised only: stored under its own
/// name with nothing lifted. <see cref="Other"/> is reserved for an entry a parser accepts without naming a family,
/// and no parser does.</para>
///
/// <para>An unrecognised LOG / INFO / NOTICE line (for example "database system is ready" outside the lifecycle
/// family, #12098) is dropped and not stored as <c>other</c>, which would make this table a copy of the log at a
/// volume its retention was not sized for. A line that matters and is missing is a family to add.</para>
/// </summary>
public static class PgLogFamilies
{
    /// <summary>WARNING or worse, whatever the message, plus the postmaster's LOG-level <c>could not fork</c> line (#12187) — the "check the error log" family.</summary>
    public const string Error = "error";

    /// <summary><c>log_connections</c> / <c>log_disconnections</c>: received, authorized, disconnection with session time.</summary>
    public const string Connection = "connection";

    /// <summary><c>log_lock_waits</c>: "process N still waiting for ..." and the "acquired ... after" that ends it.</summary>
    public const string LockWait = "lock_wait";

    /// <summary><c>log_temp_files</c>: one event per spilled file, <c>bytes</c> lifted, the statement fingerprinted (#3602).</summary>
    public const string TempFile = "temp_file";

    /// <summary><c>log_autovacuum_min_duration</c> (and <c>log_autoanalyze_min_duration</c> for analyze runs on PostgreSQL 19 and later): one event per completed run — relation, duration, pages, tuples, buffers, WAL (#3603).</summary>
    public const string Autovacuum = "autovacuum";

    /// <summary><c>log_min_duration_statement</c>: one event per statement that ran past the threshold, <c>duration_ms</c> lifted, the statement masked in the message and fingerprinted (#12049).</summary>
    public const string SlowStatement = "slow_statement";

    /// <summary>The server's own start, stop and crash lines: terminated by a signal, not properly shut down, ready to accept connections, a shutdown request (#12098).</summary>
    public const string Lifecycle = "lifecycle";

    /// <summary>An entry whose SQLSTATE is <c>XX001</c> (data_corrupted) or <c>XX002</c> (index_corrupted): the server's own report that a page or an index on disk is damaged (#12130). Stored under this family INSTEAD of <see cref="Error"/>, which would otherwise take it on severity.</summary>
    public const string Corruption = "corruption";

    /// <summary><c>log_checkpoints</c>: recognised, stored generic.</summary>
    public const string Checkpoint = "checkpoint";

    /// <summary>Reserved: a parser that accepts an entry without a family of its own. Unused tonight.</summary>
    public const string Other = "other";

    /// <summary>The closed set, in the order the read's description lists them.</summary>
    public static IReadOnlyList<string> All { get; } = new[]
    {
        Error, Connection, LockWait, TempFile, Autovacuum, SlowStatement, Lifecycle, Corruption, Checkpoint, Other,
    };

    /// <summary>The families with a structured parser — #3601's three, then #3602's and #3603's.</summary>
    public static IReadOnlyList<string> Parsed { get; } = new[] { Error, Connection, LockWait, TempFile, Autovacuum, SlowStatement, Lifecycle, Corruption };

    /// <summary>The families recognised by message shape and stored generic, awaiting an issue of their own.</summary>
    public static IReadOnlyList<string> RecognisedOnly { get; } = new[] { Checkpoint };

    /// <summary>
    /// Whether a caller-supplied family name is one a reader can ask for. Ordinal, lower-case, like the column.
    /// <see cref="Other"/> is not known here even though it is in <see cref="All"/>: no parser emits it, so a filter on it
    /// would answer "no events" for a family that cannot have any, and the read's error message lists only the askable ones.
    /// </summary>
    public static bool IsKnown(string? family)
    {
        if (string.IsNullOrWhiteSpace(family) || string.Equals(family, Other, StringComparison.Ordinal))
        {
            return false;
        }

        foreach (var known in All)
        {
            if (string.Equals(known, family, StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }
}
