/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Text.RegularExpressions;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The <c>corruption</c> family (#12130): SQLSTATE <c>XX001</c> or <c>XX002</c>, the server's report of a damaged page
/// or index. SQLSTATE only, since <c>lc_messages</c> translates text. A log with no code leaves the entry in
/// <c>error</c>. Registered ahead of <see cref="PgErrorEventParser"/>, which would claim it on severity.
/// </summary>
public sealed class PgCorruptionEventParser : IPgLogFamilyParser
{
    public string Family => PgLogFamilies.Corruption;

    public bool TryParse(in PgLogEntry entry, out PgLogEvent logEvent)
    {
        if (!string.Equals(entry.SqlState, "XX001", StringComparison.Ordinal)
            && !string.Equals(entry.SqlState, "XX002", StringComparison.Ordinal))
        {
            logEvent = default;
            return false;
        }

        logEvent = PgLogEvent.From(entry, Family);
        return true;
    }
}

/// <summary>
/// The <c>error</c> family (#3601): WARNING or worse, plus the LOG-level <c>could not fork</c> line (#12187). Severity
/// is the recogniser since message text would miss shapes. Registered first, so a password-failure FATAL is an error,
/// not a connection event.
/// </summary>
public sealed class PgErrorEventParser : IPgLogFamilyParser
{
    /* `for user "name"` / `role "name"` / `database "name" does not exist` — the identifiers PostgreSQL
       double-quotes in authentication and startup failures, lifted here so a FATAL connection storm groups by
       who was refused. */
    private static readonly Regex s_forUser = new(
        @"\b(?:for user|role) ""(?<user>[^""]+)""", RegexOptions.Compiled | RegexOptions.CultureInvariant);

    private static readonly Regex s_forDatabase = new(
        @"\bdatabase ""(?<db>[^""]+)""", RegexOptions.Compiled | RegexOptions.CultureInvariant);

    public string Family => PgLogFamilies.Error;

    public bool TryParse(in PgLogEntry entry, out PgLogEvent logEvent)
    {
        /* #12187: the postmaster writes a failed fork() at LOG, under WARNING, so severity alone would drop it. It is the one LOG
           shape this family keeps: a server that cannot start a backend is refusing every new connection, and the OS process limit
           is the only thing that names why. Matched on the English text (the line carries no SQLSTATE: LOG is 00000). */
        if (PgLogEntry.RankOf(entry.Severity) < PgLogEntry.RankOf("WARNING")
            && !(string.Equals(entry.Severity, "LOG", StringComparison.Ordinal)
                 && entry.Message.StartsWith("could not fork", StringComparison.Ordinal)))
        {
            logEvent = default;
            return false;
        }

        var user = s_forUser.Match(entry.Message);
        var database = s_forDatabase.Match(entry.Message);

        logEvent = PgLogEvent.From(
            entry,
            Family,
            databaseName: database.Success ? database.Groups["db"].Value : null,
            userName: user.Success ? user.Groups["user"].Value : null);
        return true;
    }
}

/// <summary>
/// The <c>connection</c> family (#3601): <c>log_connections</c> and <c>log_disconnections</c> lines at LOG, recognised
/// by the opening words. User, database and application come from <c>key=value</c> pairs, which the default prefix
/// lacks. The volume family: reads filter by family.
/// </summary>
public sealed class PgConnectionEventParser : IPgLogFamilyParser
{
    private static readonly Regex s_shape = new(
        @"^(?:replication )?(?:connection (?:received|authenticated|authorized|ready)|disconnection):",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /* What PostgreSQL writes after the names, taken off first: the same words inside a name belong to the name (#13662). Only a
       disconnection line ends with the host. */
    private static readonly Regex s_hostTail = new(@" host=\S+(?: port=\S+)?\s*$", RegexOptions.Compiled | RegexOptions.CultureInvariant);
    private static readonly Regex s_secureTail = new(
        @"(?: SSL enabled \(protocol=[^()]*\))?(?: GSS \(authenticated=[^()]*\))?\s*$",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /* A role or database name can hold spaces, so each value runs to the next field PostgreSQL writes (#13627).
       The trust line of 17+ quotes the role, and a walsender writes an empty database. */
    private static readonly Regex s_user = new(@"\buser=(?:""(?<v>.+?)"" method=|(?<v>\S.*?)(?= database=| application_name=|$))", RegexOptions.Compiled | RegexOptions.CultureInvariant);
    private static readonly Regex s_database = new(@"^(?:(?! application_name=).)*?\bdatabase=(?<v>\S.*?)(?= application_name=|$)", RegexOptions.Compiled | RegexOptions.CultureInvariant);
    private static readonly Regex s_application = new(@"\bapplication_name=(?<v>.+)$", RegexOptions.Compiled | RegexOptions.CultureInvariant);

    public string Family => PgLogFamilies.Connection;

    public bool TryParse(in PgLogEntry entry, out PgLogEvent logEvent)
    {
        if (!string.Equals(entry.Severity, "LOG", StringComparison.Ordinal) || !s_shape.IsMatch(entry.Message))
        {
            logEvent = default;
            return false;
        }

        var tail = entry.Message.StartsWith("disconnection:", StringComparison.Ordinal) ? s_hostTail : s_secureTail;
        var names = tail.Replace(entry.Message, string.Empty, 1);
        var user = s_user.Match(names);
        var database = s_database.Match(names);
        var application = s_application.Match(names);

        /* A csvlog or jsonlog record has no prefix, and its own fields hold the whole names. A name read from a stderr prefix ends at a space. */
        var hasFields = entry.PrefixRest.Length == 0;
        logEvent = PgLogEvent.From(
            entry,
            Family,
            databaseName: (hasFields ? entry.DatabaseName : null) ?? (database.Success ? database.Groups["v"].Value : null),
            userName: (hasFields ? entry.UserName : null) ?? (user.Success ? user.Groups["v"].Value : null),
            applicationName: (hasFields ? entry.ApplicationName : null) ?? (application.Success ? application.Groups["v"].Value.Trim() : null));
        return true;
    }
}

/// <summary>
/// The <c>lock_wait</c> family (#3601): <c>log_lock_waits</c> lines opening <c>process N</c>. Message, detail and
/// context are stored as written (#3944), and the statement is fingerprinted, never stored. Unlike
/// <c>pg_blocking</c>'s sampling, it records every wait past <c>deadlock_timeout</c>.
/// </summary>
public sealed class PgLockWaitEventParser : IPgLogFamilyParser
{
    private static readonly Regex s_shape = new(
        @"^process \d+ (?:still waiting for|acquired|avoided deadlock for|detected deadlock while waiting for) ",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    public string Family => PgLogFamilies.LockWait;

    public bool TryParse(in PgLogEntry entry, out PgLogEvent logEvent)
    {
        if (!string.Equals(entry.Severity, "LOG", StringComparison.Ordinal) || !s_shape.IsMatch(entry.Message))
        {
            logEvent = default;
            return false;
        }

        logEvent = PgLogEvent.From(entry, Family);
        return true;
    }
}

/// <summary>
/// The <c>temp_file</c> family (#3602): <c>log_temp_files</c> lines, one per spill file. The size is printed without a
/// locale. The path is a pgsql_tmp file, not a relation, so it is not lifted into <c>relation_name</c>. <c>bytes</c>
/// is null when the size does not parse.
/// </summary>
public sealed class PgTempFileEventParser : IPgLogFamilyParser
{
    private static readonly Regex s_shape = new(@"^temporary file: ", RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /* `size N` at the end of the line — the one number in the message. Anchored on the keyword rather
       than on the path's closing quote, because a path is an operating-system string and can carry a quote
       of its own. */
    private static readonly Regex s_size = new(@"\bsize (?<n>\d+)\s*$", RegexOptions.Compiled | RegexOptions.CultureInvariant);

    public string Family => PgLogFamilies.TempFile;

    public bool TryParse(in PgLogEntry entry, out PgLogEvent logEvent)
    {
        if (!string.Equals(entry.Severity, "LOG", StringComparison.Ordinal) || !s_shape.IsMatch(entry.Message))
        {
            logEvent = default;
            return false;
        }

        var size = s_size.Match(entry.Message);
        long? bytes = size.Success && long.TryParse(size.Groups["n"].Value, NumberStyles.None, CultureInfo.InvariantCulture, out var parsed)
            ? parsed
            : null;

        logEvent = PgLogEvent.From(entry, Family, metrics: new PgLogEventMetrics(Bytes: bytes));
        return true;
    }
}

/// <summary>
/// The <c>autovacuum</c> family (#3603): <c>log_autovacuum_min_duration</c> completion reports (PostgreSQL 19 and
/// later logs analyze under <c>log_autoanalyze_min_duration</c>), one entry with continuation lines.
///
/// <para>Clauses are matched by keyword, independently, so a missing or reordered one leaves its columns null. Version
/// drift: 18 renamed buffer <c>misses</c> to <c>reads</c> (both land in <c>buffer_misses</c>) and appends terms to
/// pages and WAL. PostgreSQL 15's one-line autoanalyze still yields relation and duration.</para>
///
/// <para>Numbers are printed without a locale, so parse with <see cref="CultureInfo.InvariantCulture"/>. Translated
/// <c>lc_messages</c> match nothing.</para>
///
/// <para>The relation splits on the FIRST dot into <c>database_name</c> and <c>schema.table</c>
/// (<c>relation_name</c>). A name may contain a dot, unquoted.</para>
/// </summary>
public sealed class PgAutovacuumEventParser : IPgLogFamilyParser
{
    /* The header: the recogniser, plus the two facts it carries — which kind of run, and of what. */
    private static readonly Regex s_header = new(
        @"^automatic (?:aggressive )?(?<kind>vacuum|analyze)(?: to prevent wraparound)? of table ""(?<rel>[^""]+)""",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /* Each clause by keyword, each independent; `(?m)` so `^` is a continuation line's head after the
       assembler's fold. Terms beyond the ones lifted are left to the line — see the class remarks. */
    private static readonly Regex s_pages = new(
        @"(?m)^pages: (?<removed>\d+) removed, (?<remain>\d+) remain\b",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    private static readonly Regex s_tuples = new(
        @"(?m)^tuples: (?<removed>\d+) removed, (?<remain>\d+) remain\b",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /* `misses` (16, 17) or `reads` (18): one quantity under two names. */
    private static readonly Regex s_buffers = new(
        @"(?m)^buffer usage: (?<hits>\d+) hits, (?<misses>\d+) (?:misses|reads), (?<dirtied>\d+) dirtied\b",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    private static readonly Regex s_wal = new(
        @"(?m)^WAL usage: (?<records>\d+) records, \d+ full page images, (?<bytes>\d+) bytes\b",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /* `elapsed: N.NN s` — the tail of pg_rusage_show, on every version's last line. Not anchored to the
       line head: on PostgreSQL 15 the whole analyze report is ONE line and this clause follows the
       relation on it. */
    private static readonly Regex s_elapsed = new(
        @"\belapsed: (?<s>\d+(?:\.\d+)?) s\b",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    public string Family => PgLogFamilies.Autovacuum;

    public bool TryParse(in PgLogEntry entry, out PgLogEvent logEvent)
    {
        if (!string.Equals(entry.Severity, "LOG", StringComparison.Ordinal))
        {
            logEvent = default;
            return false;
        }

        var header = s_header.Match(entry.Message);

        if (!header.Success)
        {
            logEvent = default;
            return false;
        }

        var isAnalyze = string.Equals(header.Groups["kind"].Value, "analyze", StringComparison.Ordinal);
        var (database, relation) = SplitRelation(header.Groups["rel"].Value);

        var pages = s_pages.Match(entry.Message);
        var tuples = s_tuples.Match(entry.Message);
        var buffers = s_buffers.Match(entry.Message);
        var wal = s_wal.Match(entry.Message);
        var elapsed = s_elapsed.Match(entry.Message);

        var metrics = new PgLogEventMetrics(
            RelationName: relation,
            DurationMs: elapsed.Success ? ElapsedMilliseconds(elapsed.Groups["s"].Value) : null,
            PagesRemoved: Whole(pages, "removed"),
            PagesRemaining: Whole(pages, "remain"),
            TuplesRemoved: Whole(tuples, "removed"),
            TuplesRemaining: Whole(tuples, "remain"),
            BufferHits: Whole(buffers, "hits"),
            BufferMisses: Whole(buffers, "misses"),
            BufferDirtied: Whole(buffers, "dirtied"),
            WalRecords: Whole(wal, "records"),
            WalBytes: Whole(wal, "bytes"),
            IsAnalyze: isAnalyze);

        logEvent = PgLogEvent.From(entry, Family, databaseName: database, metrics: metrics);
        return true;
    }

    /// <summary><c>"db.schema.table"</c> → (<c>db</c>, <c>schema.table</c>); split on the first dot only. A
    /// value with no dot (not a shape PostgreSQL writes) is kept whole as the relation with no database.</summary>
    public static (string? Database, string Relation) SplitRelation(string qualified)
    {
        var dot = qualified.IndexOf('.', StringComparison.Ordinal);
        return dot <= 0 || dot == qualified.Length - 1
            ? (null, qualified)
            : (qualified[..dot], qualified[(dot + 1)..]);
    }

    /// <summary><c>elapsed: 12.34 s</c> → 12340. Invariant parse; rounded to whole milliseconds because
    /// centiseconds is all PostgreSQL prints and a fractional millisecond would be a claim it never made.</summary>
    public static long? ElapsedMilliseconds(string seconds)
        => double.TryParse(seconds, NumberStyles.AllowDecimalPoint, CultureInfo.InvariantCulture, out var s)
            ? (long)Math.Round(s * 1000.0, MidpointRounding.AwayFromZero)
            : null;

    private static long? Whole(Match clause, string group)
        => clause.Success && long.TryParse(clause.Groups[group].Value, NumberStyles.None, CultureInfo.InvariantCulture, out var n)
            ? n
            : null;
}

/// <summary>
/// The recognised-only family (#3601): <c>checkpoint</c> and <c>restartpoint</c> start and completion lines, stored
/// with nothing lifted. <c>temp_file</c> and <c>autovacuum</c> have their own classes, registered ahead.
/// </summary>
public sealed class PgRecognisedFamilyParser : IPgLogFamilyParser
{
    private static readonly Regex s_checkpoint = new(@"^(?:checkpoint|restartpoint) (?:starting|complete):", RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>Reported as the family it would emit for a given entry, or null; the classifier reads the family off the event.</summary>
    public string Family => PgLogFamilies.Other;

    /// <summary>Which recognised family this LOG message is, or null when it is none of them.</summary>
    public static string? FamilyOf(in PgLogEntry entry)
    {
        if (!string.Equals(entry.Severity, "LOG", StringComparison.Ordinal))
        {
            return null;
        }

        if (s_checkpoint.IsMatch(entry.Message)) return PgLogFamilies.Checkpoint;
        return null;
    }

    public bool TryParse(in PgLogEntry entry, out PgLogEvent logEvent)
    {
        var family = FamilyOf(entry);

        if (family is null)
        {
            logEvent = default;
            return false;
        }

        logEvent = PgLogEvent.From(entry, family);
        return true;
    }
}

/// <summary>
/// The <c>lifecycle</c> family (#12098): server down, why, and back (signal kill, automatic recovery, ready for
/// connections, shutdown request, and standby promotion, which does not restart the postmaster). Matched on English
/// text (SQLSTATE 00000), so a non-English <c>lc_messages</c> stores nothing.
/// </summary>
public sealed class PgLifecycleEventParser : IPgLogFamilyParser
{
    private static readonly Regex s_shape = new(
        @"^(?:.*\(PID \d+\) was terminated by signal \d+"
        + @"|database system was not properly shut down"
        + @"|database system is ready to accept (?:read-only )?connections"
        + @"|received (?:fast|immediate|smart) shutdown request"
        + @"|received promote request"
        + @"|selected new timeline ID: \d+"
        + @"|archive recovery complete)",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    public string Family => PgLogFamilies.Lifecycle;

    public bool TryParse(in PgLogEntry entry, out PgLogEvent logEvent)
    {
        if (!string.Equals(entry.Severity, "LOG", StringComparison.Ordinal) || !s_shape.IsMatch(entry.Message))
        {
            logEvent = default;
            return false;
        }

        logEvent = PgLogEvent.From(entry, Family);
        return true;
    }
}

/// <summary>
/// The <c>slow_statement</c> family (#12049): <c>log_min_duration_statement</c> lines (statement, parse, bind,
/// execute). Bare <c>duration:</c> and auto_explain plans are not claimed.
///
/// <para>The SQL is user data, so it goes through <see cref="PgLogTextRedactor.RedactStoredStatement"/> and is capped
/// at <see cref="MaxStoredStatementLength"/> AFTER masking (a cut before could end inside a literal).
/// <c>DETAIL: parameters</c> holds bound values no masking reads, so it is dropped.</para>
/// </summary>
public sealed class PgSlowStatementEventParser : IPgLogFamilyParser
{
    /// <summary>The longest masked statement kept in the message. Masked text has no literals left, so cutting it
    /// is safe.</summary>
    public const int MaxStoredStatementLength = 4000;

    private static readonly Regex s_shape = new(
        @"^duration: (?<ms>\d+(?:\.\d+)?) ms  (?<head>statement|parse|bind|execute) ?(?<name>[^:\r\n]*): (?<sql>.*)$",
        RegexOptions.Compiled | RegexOptions.CultureInvariant | RegexOptions.Singleline);

    public string Family => PgLogFamilies.SlowStatement;

    /// <summary>The statement text of a slow-statement entry exactly as PostgreSQL wrote it, or null for any other entry.
    /// Used only to fingerprint (the keyed hash of the masked form); never stored.</summary>
    public static string? StatementOf(in PgLogEntry entry)
    {
        var m = s_shape.Match(entry.Message);
        return m.Success ? m.Groups["sql"].Value : null;
    }

    /// <summary>
    /// Whether <paramref name="entry"/> is the wait sampler's own sleep (#12086), which a low
    /// <c>log_min_duration_statement</c> would rank among the target's slow statements. Matches
    /// <see cref="PgWaitSamplingCollector.SamplerSleepLoggedText"/> from the monitoring login (<c>%u</c>). With no
    /// user in the prefix, the text alone decides, since it carries the service's own-statement marker.
    /// </summary>
    public static bool IsSamplerSleep(in PgLogEntry entry, string? monitoringLogin)
    {
        if (!string.Equals(entry.Severity, "LOG", StringComparison.Ordinal)
            || !entry.Message.StartsWith("duration: ", StringComparison.Ordinal))
        {
            return false;
        }

        if (!string.IsNullOrEmpty(entry.UserName) && !string.Equals(entry.UserName, monitoringLogin, StringComparison.Ordinal))
        {
            return false;
        }

        var statement = StatementOf(entry);
        return statement is not null
            && string.Equals(statement.Trim(), PgWaitSamplingCollector.SamplerSleepLoggedText, StringComparison.Ordinal);
    }

    public bool TryParse(in PgLogEntry entry, out PgLogEvent logEvent)
    {
        if (!string.Equals(entry.Severity, "LOG", StringComparison.Ordinal))
        {
            logEvent = default;
            return false;
        }

        var m = s_shape.Match(entry.Message);

        if (!m.Success)
        {
            logEvent = default;
            return false;
        }

        var masked = PgLogTextRedactor.RedactStoredStatement(m.Groups["sql"].Value) ?? PgLogTextRedactor.WithheldStatement;

        if (masked.Length > MaxStoredStatementLength)
        {
            masked = masked[..MaxStoredStatementLength];
        }

        var head = m.Groups["head"].Value;
        var name = m.Groups["name"].Value;
        var label = head == "statement" || name.Length == 0 ? head : head + " " + name;
        var message = "duration: " + m.Groups["ms"].Value + " ms  " + label + ": " + masked;

        logEvent = PgLogEvent.From(
            entry with { Message = message, Detail = null, DetailComplete = false },
            Family,
            metrics: new PgLogEventMetrics(DurationMs: MillisecondsOf(m.Groups["ms"].Value)));
        return true;
    }

    /// <summary><c>5012.345</c> → 5012, whole milliseconds, invariant parse.</summary>
    private static long? MillisecondsOf(string ms)
        => double.TryParse(ms, NumberStyles.AllowDecimalPoint, CultureInfo.InvariantCulture, out var v)
            ? (long)Math.Round(v, MidpointRounding.AwayFromZero)
            : null;
}
