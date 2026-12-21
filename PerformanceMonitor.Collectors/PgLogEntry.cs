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
/// (<c>DETAIL</c>, <c>HINT</c>, <c>STATEMENT</c>, <c>CONTEXT</c>, <c>QUERY</c>, <c>LOCATION</c>) with tab-indented
/// continuations folded in. Every log family parser consumes this on both transports, so none re-derives the prefix.
/// <see cref="OccurredAtUtc"/> is already zone-checked (<see cref="PgDeadlockLogParser.IsZeroOffsetLogZone"/>,
/// <see cref="PgLogTimezoneUnsupportedException"/>, #2993). The text is RAW: SQL is normalized only where it is stored,
/// in <see cref="PgLogTextRedactor"/> inside <see cref="PgLogEvent.From"/>, so this type stays in-process only.
/// </summary>
/// <param name="TimestampText">The prefix's <c>%m</c> or <c>%t</c> stamp as written.</param>
/// <param name="ZoneText">The prefix's zone token as written.</param>
/// <param name="OccurredAtUtc">The stamp, read as UTC. Kind is Utc.</param>
/// <param name="Pid">The backend's <c>%p</c>.</param>
/// <param name="PrefixRest">Whatever the prefix carried besides the stamp, the zone and the pid: user@db under
/// <c>%u@%d</c>, a query id under <c>%Q</c>, a SQLSTATE under <c>%e</c>. The raw text is kept so a parser can ask for more.</param>
/// <param name="Severity">PostgreSQL's own label: LOG, INFO, NOTICE, WARNING, ERROR, FATAL, PANIC (or a
/// DEBUGn, which nothing stores).</param>
/// <param name="Message">The primary line's text after <c>SEVERITY:  </c>, continuations joined with
/// newlines and their leading tab removed.</param>
/// <param name="Detail">The <c>DETAIL:</c> companion, or null.</param>
/// <param name="Hint">The <c>HINT:</c> companion, or null.</param>
/// <param name="Statement">The <c>STATEMENT:</c> companion (the user's SQL, with literals), or null.</param>
/// <param name="Context">The <c>CONTEXT:</c> companion, or null.</param>
/// <param name="UserName">From the prefix where it carried <c>%u@%d</c>; null otherwise. A family parser
/// may override from the message (connection lines name the user themselves).</param>
/// <param name="DatabaseName">From the prefix where it carried <c>%u@%d</c>; null otherwise.</param>
/// <param name="SqlState">From the front of a verbose stderr entry's message (#12065), else from the prefix where
/// it carried <c>%e</c>; null otherwise.</param>
/// <param name="RawText">The whole entry as it appeared in the log. Hashed for identity across overlapping tail
/// reads; never stored.</param>
/// <param name="DetailComplete">Whether the DETAIL is proven whole (#3996): another companion followed it
/// in this entry and nothing cut into its lines. <see cref="PgLogTextRedactor.RedactDetail"/> trusts a deadlock
/// report's later query heads after one that does not read to its end only then.</param>
/// <param name="Location">The reporting function's name: csvlog's <c>location</c> column (index 21) or jsonlog's
/// <c>func_name</c> key, filled only under <c>log_error_verbosity = verbose</c>. On stderr it is the <c>LOCATION:</c>
/// companion line (#12065). A genuine deadlock report comes from <c>DeadLockReport</c> and a genuine
/// <c>auto_explain</c> capture from <c>explain_ExecutorEnd</c>, so a RAISE imitating either carries
/// <c>exec_stmt_raise</c> instead. LAST member so existing positional constructions stay source-compatible.</param>
/// <param name="QueryIdText">csvlog's <c>query_id</c> column as written (index 25, PostgreSQL 14 and later), or null
/// when the record has no such column: a PostgreSQL 13 record stops at <c>backend_type</c> (#4709). Null means ABSENT,
/// never a shifted value. Also null on stderr and jsonlog. LAST member, like <paramref name="Location"/>.</param>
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
    /// Severity labels ranked by SERIOUSNESS, the order "at least WARNING" means. Deliberately NOT
    /// <c>log_min_messages</c>' order, where LOG sits above ERROR. Used by <see cref="PgLogEvent.SeverityRank"/>
    /// and the read's <c>min_severity</c>.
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
    /// Reads a log stamp as UTC, shared by every PostgreSQL log reader (#7222). The zone is judged elsewhere
    /// (<see cref="TryParseStampAndZone"/>), so the stamp is read as written and never shifted.
    /// </summary>
    internal static bool TryParseStampUtc(string stamp, out DateTime occurredAtUtc) =>
        DateTime.TryParse(
            stamp,
            CultureInfo.InvariantCulture,
            DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal,
            out occurredAtUtc);

    /// <summary>
    /// Splits <c>YYYY-MM-DD HH:MM:SS.mmm ZONE</c> at its last space and reads the stamp (#7222). The check decides
    /// only "is this a record", never whether the zone is UTC (#4053): the caller's foreign-zone filter decides that.
    /// <paramref name="zoneText"/> is set whenever the text has a zone token, even when the stamp fails to parse.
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
