/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// One ASSEMBLED PostgreSQL server-log entry (#3601): the primary line plus every companion field line
/// PostgreSQL wrote for the same message — <c>DETAIL</c>, <c>HINT</c>, <c>STATEMENT</c>, <c>CONTEXT</c>,
/// <c>QUERY</c>, <c>LOCATION</c> — with their tab-indented continuations folded in.
///
/// <para><b>This is the seam every log family parser consumes, on both transports.</b> The deadlock and
/// plan parsers each matched their block out of raw text with a regex that re-derived the log prefix —
/// timestamp, zone, pid — for themselves, which is why <see cref="PgDeadlockLogParser"/> carries a page on
/// the two prefix families. The assembler derives that ONCE and hands every parser the same record, so a
/// family parser (#3602's <c>log_temp_files</c>, #3603's autovacuum completions) reads <see cref="Message"/>
/// and the companion fields and never sees a prefix at all.</para>
///
/// <para><b><see cref="OccurredAtUtc"/> is already checked.</b> The assembler has applied
/// <see cref="PgDeadlockLogParser.IsZeroOffsetLogZone"/> to the prefix zone before this record exists, and
/// refused the whole read (<see cref="PgLogTimezoneUnsupportedException"/>) where it was not zero — the
/// same rule, the same exception, for the same reason (#2993). A parser does not have to think about
/// <c>log_timezone</c>.</para>
///
/// <para><b>Nothing here is normalized.</b> This is the RAW entry, and it is what a parser needs to extract
/// structure from — a lock wait's pid and mode, a spill's byte count. The SQL in it is normalized where it is
/// about to be STORED, in <see cref="PgLogTextRedactor"/> inside <see cref="PgLogEvent.From"/>, and the
/// statement is only fingerprinted. An entry's SQL must not leave the collector process as written, and the
/// type boundary is what says so: <see cref="PgLogEntry"/> is in-process only, <see cref="PgLogEvent"/> is
/// what gets written.</para>
/// </summary>
/// <param name="TimestampText">The prefix's <c>%m</c> or <c>%t</c> stamp as written.</param>
/// <param name="ZoneText">The prefix's zone token as written — <c>log_timezone</c> rendered for THIS line.</param>
/// <param name="OccurredAtUtc">The stamp, read as UTC. Kind is Utc.</param>
/// <param name="Pid">The backend's <c>%p</c>.</param>
/// <param name="PrefixRest">Whatever the prefix carried besides the stamp, the zone and the pid, before the pid and
/// after it — user@db under a <c>%u@%d</c> prefix, a query id under <c>%Q</c>, a SQLSTATE under <c>%e</c>. Best-effort
/// extraction from it lives on the assembler; the raw text is kept so a parser can ask for more.</param>
/// <param name="Severity">PostgreSQL's own label: LOG, INFO, NOTICE, WARNING, ERROR, FATAL, PANIC (or a
/// DEBUGn, which nothing stores).</param>
/// <param name="Message">The primary line's text after <c>SEVERITY:  </c>, continuations joined with
/// newlines and their leading tab removed.</param>
/// <param name="Detail">The <c>DETAIL:</c> companion, or null.</param>
/// <param name="Hint">The <c>HINT:</c> companion, or null.</param>
/// <param name="Statement">The <c>STATEMENT:</c> companion — the user's SQL, with literals — or null.</param>
/// <param name="Context">The <c>CONTEXT:</c> companion, or null.</param>
/// <param name="UserName">From the prefix where it carried <c>%u@%d</c>; null otherwise. A family parser
/// may override from the message (connection lines name the user themselves).</param>
/// <param name="DatabaseName">From the prefix where it carried <c>%u@%d</c>; null otherwise.</param>
/// <param name="SqlState">From the front of a verbose stderr entry's message (#12065), else from the prefix where
/// it carried <c>%e</c>; null otherwise. The default stderr prefix does not carry it, so this is null on most
/// self-hosted targets that are not verbose.</param>
/// <param name="RawText">The whole entry as it appeared in the log — every line, verbatim. Hashed for
/// identity across overlapping tail reads; never stored.</param>
/// <param name="DetailComplete">Whether the DETAIL is proven whole (#3996's review): another companion followed it
/// in this entry and nothing cut into its lines. <see cref="PgLogTextRedactor.RedactDetail"/> trusts a deadlock
/// report's later query heads after one that does not read to its end only then.</param>
/// <param name="Location">The reporting function's own name — csvlog's <c>location</c> column (index 21 of the 24 or 26 columns,
/// rendered <c>funcname, file:line</c>) or jsonlog's <c>func_name</c> key — filled only under
/// <c>log_error_verbosity = verbose</c>, and null on every other verbosity. On stderr it is the text of the entry's
/// <c>LOCATION:</c> companion line (#12065). A genuine deadlock report is written by PostgreSQL's own
/// <c>DeadLockReport</c> and a genuine <c>auto_explain</c> capture by its own <c>explain_ExecutorEnd</c> —
/// verified on a live 18 target — so a RAISE built to imitate either carries the reporting PL/pgSQL frame's own
/// function, <c>exec_stmt_raise</c>, instead. LAST member, added rather than inserted, so every existing
/// positional construction of this record stays source-compatible.</param>
/// <param name="QueryIdText">csvlog's <c>query_id</c> column as written (index 25 of 26, PostgreSQL 14 and later), or
/// null when the record has no such column: a PostgreSQL 13 record has 24 fields and stops at <c>backend_type</c>
/// (#4709). Null means ABSENT and is never a shifted value. Also null on the stderr and jsonlog transports, which
/// carry no such field here. LAST member, added rather than inserted, the way <paramref name="Location"/> was.</param>
public readonly record struct PgLogEntry(
    string TimestampText,
    string ZoneText,
    DateTime OccurredAtUtc,
    int Pid,
    string PrefixRest,
    string Severity,
    string Message,
    string? Detail,
    string? Hint,
    string? Statement,
    string? Context,
    string? UserName,
    string? DatabaseName,
    string? SqlState,
    string RawText,
    bool DetailComplete = false,
    string? Location = null,
    string? QueryIdText = null)
{
    /// <summary>
    /// PostgreSQL's severity labels ranked by SERIOUSNESS, which is the order a reader filtering on
    /// "at least WARNING" means. Deliberately NOT <c>log_min_messages</c>' order, where LOG sits ABOVE
    /// ERROR because that setting ranks by how hard a message is to suppress rather than by how bad it is
    /// — a SQL Server DBA reading "LOG outranks ERROR" would draw exactly the wrong conclusion.
    /// <see cref="PgLogEvent.SeverityRank"/> and the read's <c>min_severity</c> use this one ordering.
    /// </summary>
    public static int RankOf(string? severity) => severity switch
    {
        "PANIC" => 6,
        "FATAL" => 5,
        "ERROR" => 4,
        "WARNING" => 3,
        "NOTICE" => 2,
        "INFO" => 1,
        "LOG" => 1,
        _ => 0,
    };

    /// <summary>
    /// Reads a log stamp as UTC: the one parse every PostgreSQL log reader shares (#7222). The
    /// <c>AssumeUniversal</c> half is deliberate. The zone is judged elsewhere (see
    /// <see cref="TryParseStampAndZone"/>), so the stamp is read as written and never shifted.
    /// </summary>
    internal static bool TryParseStampUtc(string stamp, out DateTime occurredAtUtc) =>
        DateTime.TryParse(
            stamp,
            CultureInfo.InvariantCulture,
            DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal,
            out occurredAtUtc);

    /// <summary>
    /// Splits <c>YYYY-MM-DD HH:MM:SS.mmm ZONE</c> at its last space and reads the stamp (#7222). The csvlog
    /// <c>log_time</c> and the jsonlog <c>timestamp</c> share this shape with the stderr prefix. The check
    /// decides only "is this a record", a stamp that parses, never whether the zone is UTC (#4053 review H1):
    /// a non-zero-offset zone is still a record, and the zone decision belongs to the caller's foreign-zone
    /// filter, which runs after every record has been recovered. <paramref name="zoneText"/> is set whenever
    /// the text has a zone token, even when the stamp then fails to parse.
    /// </summary>
    internal static bool TryParseStampAndZone(string text, out DateTime occurredAtUtc, out string zoneText)
    {
        occurredAtUtc = default;
        zoneText = string.Empty;

        var spaceIndex = text.LastIndexOf(' ');

        if (spaceIndex < 0 || spaceIndex == text.Length - 1)
        {
            return false;
        }

        zoneText = text[(spaceIndex + 1)..];

        return TryParseStampUtc(text[..spaceIndex], out occurredAtUtc);
    }
}
