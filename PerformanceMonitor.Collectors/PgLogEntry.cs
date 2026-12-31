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
/// One ASSEMBLED PostgreSQL server-log entry (#3601): primary line plus companion lines, continuations folded in.
/// Every log family parser consumes it. <see cref="OccurredAtUtc"/> is already zone-checked (#2993). The text is RAW:
/// SQL is normalized only where stored (<see cref="PgLogTextRedactor"/> in <see cref="PgLogEvent.From"/>), so this
/// type stays in-process only.
/// </summary>
/// <param name="TimestampText">The prefix's <c>%m</c> or <c>%t</c> stamp as written.</param>
/// <param name="ZoneText">The prefix's zone token as written.</param>
/// <param name="OccurredAtUtc">The stamp, read as UTC. Kind is Utc.</param>
/// <param name="Pid">The backend's <c>%p</c>.</param>
/// <param name="PrefixRest">The rest of the prefix (e.g. user@db, <c>%Q</c>, <c>%e</c>), raw.</param>
/// <param name="Severity">PostgreSQL's label: LOG ... PANIC (DEBUGn is never stored).</param>
/// <param name="Message">The primary line's text after <c>SEVERITY:  </c>, continuations joined.</param>
/// <param name="Detail">The <c>DETAIL:</c> companion, or null.</param>
/// <param name="Hint">The <c>HINT:</c> companion, or null.</param>
/// <param name="Statement">The <c>STATEMENT:</c> companion (user SQL, with literals), or null.</param>
/// <param name="Context">The <c>CONTEXT:</c> companion, or null.</param>
/// <param name="UserName">From a <c>%u@%d</c> prefix, else null. A parser may override it.</param>
/// <param name="DatabaseName">From a <c>%u@%d</c> prefix, else null.</param>
/// <param name="SqlState">From a verbose stderr message (#12065), else the <c>%e</c> prefix, else null.</param>
/// <param name="RawText">The whole entry, hashed for identity across overlapping tail reads. Never stored.</param>
/// <param name="DetailComplete">DETAIL is proven whole (#3996): another companion followed and nothing cut into it.
/// <see cref="PgLogTextRedactor.RedactDetail"/> relies on this.</param>
/// <param name="Location">The reporting function: csvlog <c>location</c> (index 21), jsonlog <c>func_name</c> (verbose
/// only), stderr <c>LOCATION:</c> (#12065). A RAISE imitating a deadlock or <c>auto_explain</c> capture carries
/// <c>exec_stmt_raise</c>. Keep it among the LAST members.</param>
/// <param name="QueryIdText">csvlog <c>query_id</c> (index 25, PostgreSQL 14+), else null: absent, never shifted
/// (#4709). Null on stderr and jsonlog. Keep it among the LAST members.</param>
/// <param name="ApplicationName">csvlog and jsonlog <c>application_name</c>, or a stderr prefix's <c>%a</c> where
/// <see cref="PgLogApplicationName"/> can tell its ends, else null.</param>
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
    string? QueryIdText = null,
    string? ApplicationName = null,
    string? ClientAddress = null)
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
