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
/// The <c>corruption</c> family (#12130): an entry whose SQLSTATE is <c>XX001</c> (data_corrupted, "invalid page in block N of
/// relation ...", a short read) or <c>XX002</c> (index_corrupted). Each is the server's own report that a page or an index on
/// disk is damaged.
///
/// <para>The SQLSTATE is the whole recogniser, because <c>lc_messages</c> translates the text, never the code. Where the log
/// carries no SQLSTATE (stderr without <c>%e</c> and not verbose) nothing is classified here and the entry stays in the
/// <c>error</c> family. csvlog and jsonlog always carry it.</para>
///
/// <para>First in the registration order, ahead of <see cref="PgErrorEventParser"/>, which would claim a corruption ERROR (or a
/// WARNING under <c>zero_damaged_pages</c>) on severity. An event is stored once.</para>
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
/// The <c>error</c> family (#3601): any entry at WARNING or worse, plus the postmaster's LOG-level <c>could not fork</c> line
/// (#12187), the one entry kept below WARNING.
///
/// <para>Severity is the recogniser, bar the #12187 line: it is the server's own judgment of "wrong", and message text would
/// miss shapes. A deadlock's <c>ERROR:  deadlock detected</c> lands here too, beside its graph in <c>pg_deadlocks</c>.</para>
///
/// <para>First in the registration order, so a <c>FATAL:  password authentication failed</c> is an error carrying its SQLSTATE
/// and user, not a connection event. Where the prefix has no <c>%u@%d</c>, the message's <c>for user "app_rw"</c> is lifted.</para>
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
/// The <c>connection</c> family (#3601): what <c>log_connections</c> and <c>log_disconnections</c> write.
///
/// <para>Shapes, all at LOG: <c>connection received</c>, <c>connection authenticated</c>, <c>connection authorized</c>
/// (user, database, application_name, and an SSL clause under TLS), 18's <c>connection ready</c>, <c>disconnection: session
/// time</c>, and <c>replication connection authorized</c>. Recognised by the message's opening words, with user, database and
/// application name lifted from the <c>key=value</c> pairs, which is how this family gets an identity the default prefix lacks.</para>
///
/// <para>The volume family: a pool that reconnects per statement writes three of these per query, which is why the read
/// filters by family (see <c>CollectorScheduleDefaults</c> for retention). The session time stays in the message text.</para>
/// </summary>
public sealed class PgConnectionEventParser : IPgLogFamilyParser
{
    private static readonly Regex s_shape = new(
        @"^(?:replication )?(?:connection (?:received|authenticated|authorized|ready)|disconnection):",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    private static readonly Regex s_user = new(@"\buser=(?<v>\S+)", RegexOptions.Compiled | RegexOptions.CultureInvariant);
    private static readonly Regex s_database = new(@"\bdatabase=(?<v>\S+)", RegexOptions.Compiled | RegexOptions.CultureInvariant);
    private static readonly Regex s_application = new(@"\bapplication_name=(?<v>.+?)(?: SSL enabled| GSS |$)", RegexOptions.Compiled | RegexOptions.CultureInvariant);

    public string Family => PgLogFamilies.Connection;

    public bool TryParse(in PgLogEntry entry, out PgLogEvent logEvent)
    {
        if (!string.Equals(entry.Severity, "LOG", StringComparison.Ordinal) || !s_shape.IsMatch(entry.Message))
        {
            logEvent = default;
            return false;
        }

        var user = s_user.Match(entry.Message);
        var database = s_database.Match(entry.Message);
        var application = s_application.Match(entry.Message);

        logEvent = PgLogEvent.From(
            entry,
            Family,
            databaseName: database.Success ? database.Groups["v"].Value : null,
            userName: user.Success ? user.Groups["v"].Value : null,
            applicationName: application.Success ? application.Groups["v"].Value.Trim() : null);
        return true;
    }
}

/// <summary>
/// The <c>lock_wait</c> family (#3601): what <c>log_lock_waits</c> writes once a wait outlives <c>deadlock_timeout</c>.
///
/// <para>Four shapes, all at LOG, all opening <c>process N</c>: <c>still waiting for &lt;mode&gt; on &lt;resource&gt; after N ms</c>,
/// <c>acquired &lt;mode&gt; on &lt;resource&gt; after N ms</c> (the same wait ending, pair by pid for its length),
/// <c>avoided deadlock for ... by rearranging queue order after N ms</c>, and <c>detected deadlock while waiting for ... after
/// N ms</c>. The <c>DETAIL</c> names the holder and queue, the <c>STATEMENT</c> is the waiter's SQL, and the <c>CONTEXT</c>
/// names the tuple and relation. Message, detail and context are stored as written (#3944), and the statement is
/// fingerprinted and never stored.</para>
///
/// <para>Beside <c>pg_blocking</c>: that collector SAMPLES <c>pg_blocking_pids()</c> and can miss a wait that starts and ends
/// between samples. This is the server's own record of every wait past the timeout, but one line of detail.</para>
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
/// The <c>temp_file</c> family (#3602): what <c>log_temp_files</c> writes when a sort, hash, or materialisation outgrows
/// <c>work_mem</c> and its spill file is deleted, one line per FILE, with the <c>STATEMENT:</c> companion naming the statement.
///
/// <para>One shape, locale-safe: <c>temporary file: path "base/pgsql_tmp/pgsql_tmp4102.0", size 4294967296</c>
/// (<c>fd.c</c>, <c>ReportTemporaryFileUsage</c>). The size is an unsigned long of bytes printed by PostgreSQL's own
/// <c>snprintf</c>, which never applies a locale, so it parses invariantly. The path names a pgsql_tmp file, not a relation,
/// so it stays in <c>message</c> and is NOT lifted into <c>relation_name</c>. One statement can write several files, each its
/// own event, and summing per fingerprint is a reader's job.</para>
///
/// <para>Beside the counters: <c>pg_stat_database.temp_bytes</c> and <c>pg_stat_statements.temp_blks_written</c> know THAT
/// spilling happened, only this line knows which execution spilled and how much. The statement fingerprint is the join back
/// to the shape's counters.</para>
///
/// <para>Acceptance is the opening <c>temporary file: </c>, the recogniser <see cref="PgRecognisedFamilyParser"/> used for
/// this family, with <c>bytes</c> null where the size clause does not parse.</para>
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
/// The <c>autovacuum</c> family (#3603): the completion report <c>log_autovacuum_min_duration</c> writes for each automatic
/// vacuum and analyze that ran at least that long (on PostgreSQL 19 and later that setting covers vacuum only and
/// <c>log_autoanalyze_min_duration</c> the analyze runs). It answers what a run COST, which <c>get_pg_autovacuum_health</c>'s
/// catalog sample cannot.
///
/// <para>One entry is a header line plus tab-indented continuations, folded into <see cref="PgLogEntry.Message"/>. The header
/// is <c>automatic [aggressive ]vacuum[ to prevent wraparound] of table "db.schema.table": index scans: N</c>
/// (<c>vacuumlazy.c</c>) or <c>automatic analyze of table "db.schema.table"</c> (<c>analyze.c</c>). Lifted clauses:</para>
/// <list type="bullet">
/// <item><c>pages: N removed, N remain, ...</c> (vacuum only): the first two terms. 18 appends <c>, N eagerly scanned</c>.</item>
/// <item><c>tuples: N removed, N remain, ...</c> (vacuum only): the first two terms.</item>
/// <item><c>buffer usage: N hits, N misses, N dirtied</c>: 18 renamed the middle term <c>reads</c>, and both land in
/// <c>buffer_misses</c>.</item>
/// <item><c>WAL usage: N records, N full page images, N bytes</c>: records and bytes. 18 appends <c>, N buffers full</c> and
/// is the first to write the clause on an analyze line.</item>
/// <item><c>system usage: CPU: ..., elapsed: N.NN s</c> (<c>pg_rusage.c</c>): <c>elapsed</c> becomes <c>duration_ms</c>, the
/// one clause every version writes on every line.</item>
/// </list>
/// <para>Left in <c>message</c>: <c>index scans</c>, <c>removable cutoff</c>, <c>new relfrozenxid</c>, <c>frozen</c>,
/// <c>visibility map</c>, per-index lines, <c>I/O timings</c>, <c>avg read rate</c> and <c>avg write rate</c> (derived, and
/// <c>0.000</c> on a sub-second run), <c>delay time</c>. Each clause is matched by keyword and read independently, so a
/// clause a version does not write or reorders leaves its columns null instead of failing the line, and PostgreSQL 15's
/// one-line autoanalyze shape still yields its relation and duration.</para>
///
/// <para>Numbers are invariant: PostgreSQL prints figures through its own <c>snprintf</c>, with no locale, so parsing uses
/// <see cref="CultureInfo.InvariantCulture"/> (a de-DE host reads <c>elapsed: 1.23 s</c> as 1230 ms, not 123000).
/// <c>lc_messages</c> translation matches no keyword, and the pipeline already requires English.</para>
///
/// <para>The relation is split once on the FIRST dot: <c>"db.schema.table"</c> gives <c>database_name</c> (an autovacuum
/// worker's prefix has no <c>%d</c>) and <c>schema.table</c> as <c>relation_name</c>, the key <c>get_pg_autovacuum_health</c>
/// joins on. A schema or table name may itself contain a dot, and PostgreSQL does not quote the parts.</para>
///
/// <para>Acceptance is the header, the recogniser <see cref="PgRecognisedFamilyParser"/> used for this family.</para>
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
/// The RECOGNISED-ONLY family (#3601): <c>checkpoint</c>, recognised by message shape and stored as a generic event under its
/// own family name with nothing lifted. <c>temp_file</c> and <c>autovacuum</c> have classes of their own
/// (<see cref="PgTempFileEventParser"/>, <see cref="PgAutovacuumEventParser"/>), registered ahead of this arm.
///
/// <para>Shapes: <c>checkpoint starting: ...</c> / <c>checkpoint complete: ...</c> and their <c>restartpoint</c> twins on a
/// standby (<c>log_checkpoints</c>).</para>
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
/// The <c>lifecycle</c> family (#12098): the LOG lines that say a PostgreSQL server went down, why, and that it came back.
/// <c>get_pg_write_stats</c> finds a restart from the postmaster start time, and these lines name the cause next to it:
/// <c>server process (PID n) was terminated by signal 9: Killed</c> (9 is the Linux out-of-memory killer's, 11 a backend crash,
/// 6 an abort), <c>database system was not properly shut down; automatic recovery in progress</c>,
/// <c>database system is ready to accept connections</c> (or <c>read-only connections</c> on a standby), and
/// <c>received fast|immediate|smart shutdown request</c>.
///
/// <para>A standby promotion does not restart the postmaster, so the log is the only record of it here:
/// <c>received promote request</c> starts one, <c>selected new timeline ID: N</c> names the timeline and
/// <c>archive recovery complete</c> ends it. The restart list pairs them (#12098).</para>
///
/// <para>The shapes are matched on English text, as every other family here is: these lines carry SQLSTATE 00000, so there is
/// no code to match. On a non-English <c>lc_messages</c> the family stores nothing and the restart list's <c>cause</c> stays empty.</para>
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
/// The <c>slow_statement</c> family (#12049): what <c>log_min_duration_statement</c> writes for a statement past the
/// threshold, the PostgreSQL twin of <c>get_long_query_completions</c>. <c>pg_stat_statements</c> cannot say that ONE
/// execution was slow.
///
/// <para>Four shapes, all at LOG (<c>postgres.c</c>): <c>duration: N ms  statement: SQL</c> (simple protocol), and
/// <c>duration: N ms  parse NAME: SQL</c>, <c>bind NAME: SQL</c>, <c>execute NAME: SQL</c> (extended protocol, NAME is
/// <c>&lt;unnamed&gt;</c> or the prepared statement's name). Two spaces follow <c>ms</c>. A bare <c>duration: N ms</c>
/// (<c>log_duration</c>) and auto_explain's <c>duration: N ms  plan:</c> carry no such head and are not claimed.</para>
///
/// <para>The statement text is the user's data and rides the primary message, so the message is NOT stored as written: the SQL
/// goes through <see cref="PgLogTextRedactor.RedactStoredStatement"/> (literals masked, comments dropped, withheld when it
/// cannot be read to its end) and is capped at <see cref="MaxStoredStatementLength"/> characters AFTER masking, since a cut
/// before masking could end inside a literal. The <c>DETAIL: parameters: $1 = '...'</c> companion holds bound VALUES no
/// masking pass reads, so it is dropped whole. <c>duration_ms</c> is the line's figure rounded to whole milliseconds.</para>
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
    /// Whether <paramref name="entry"/> is one of the wait sampler's own one-second sleeps (#12086): a slow-statement line whose
    /// statement text is exactly <see cref="PgWaitSamplingCollector.SamplerSleepLoggedText"/>, sent by the monitoring login.
    /// On a target whose <c>log_min_duration_statement</c> is a second or lower every sleep is logged and would rank among the
    /// target's own slow statements.
    /// <para>The login is the line's <c>%u</c>. A line from another login with the same text is kept. A line whose prefix has no
    /// user is judged by the text alone, since it ends in the service's own-statement marker no other client sends.
    /// <c>application_name</c> is not read (the managed default prefix has no <c>%a</c>). A user's own <c>pg_sleep</c>, or the
    /// same call without the marker, is kept.</para>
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
