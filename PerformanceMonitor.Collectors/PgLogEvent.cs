/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// One classified log event as <c>collect.pg_log_events</c> stores it (#3601). Built only through <see cref="From"/>,
/// where <see cref="PgLogTextRedactor"/> applies, so no row keeps statement text, plans or SQL-frame literals. Prose is
/// stored as written (#3944). Family numbers are nullable columns on this row (<see cref="PgLogEventMetrics"/>).
/// </summary>
/// <param name="OccurredAtUtc">When PostgreSQL wrote the line (Utc).</param>
/// <param name="Family">One of <see cref="PgLogFamilies.All"/>.</param>
/// <param name="Severity">PostgreSQL's label as written.</param>
/// <param name="SqlState">From a <c>%e</c> prefix or a verbose entry's front (#12075), or null.</param>
/// <param name="DatabaseName">From the prefix or message, or null.</param>
/// <param name="UserName">From the prefix or message, or null.</param>
/// <param name="ApplicationName">From the message, else the log record or prefix, or null.</param>
/// <param name="Pid">The backend that wrote the line.</param>
/// <param name="Message">Prose as written (#3944). An auto_explain report keeps only its duration line, and quoted SQL in
/// a syntax error is normalized (#3996).</param>
/// <param name="Detail">As written, with SQL normalized, or null.</param>
/// <param name="Context">The <c>CONTEXT:</c> companion, with a quoted statement normalized, or null.</param>
/// <param name="StatementFingerprint">Keyed hash of the REDACTED statement, or null (<see cref="PgLogHashKey.Fingerprint"/>).
/// Never returned by a read (#4004).</param>
/// <param name="RawLineHash">Keyed identity across sightings (<see cref="PgLogHashKey.RawLineHash"/>). Never returned by a
/// read (#3996, #4004).</param>
/// <param name="Metrics">The family's numbers (#3602, #3603), or <see cref="PgLogEventMetrics.None"/>.</param>
public readonly record struct PgLogEvent(
    DateTime OccurredAtUtc,
    string Family,
    string Severity,
    string? SqlState,
    string? DatabaseName,
    string? UserName,
    string? ApplicationName,
    int Pid,
    string Message,
    string? Detail,
    string? Context,
    string? StatementFingerprint,
    string RawLineHash,
    PgLogEventMetrics Metrics,
    string? ClientAddress = null)
{
    /// <summary><see cref="PgLogEntry.RankOf"/> over <see cref="Severity"/>: seriousness order, not <c>log_min_messages</c>'.</summary>
    public int SeverityRank => PgLogEntry.RankOf(Severity);

    /// <summary>
    /// The ONE constructor path: normalizes SQL in DETAIL and CONTEXT. A parser never supplies stored text of its own.
    /// <para>#4004: identities are keyed with the store secret, so the classifier stamps them
    /// (<see cref="PgLogHashKey.Stamp"/>) and the writer refuses an unstamped event.</para>
    /// </summary>
    /// <param name="entry">The assembled, unredacted entry.</param>
    /// <param name="family">The family this parser claims it for.</param>
    /// <param name="databaseName">Overrides the prefix's, where the message named one.</param>
    /// <param name="userName">Overrides the prefix's, where the message named one.</param>
    /// <param name="applicationName">From the message, where it named one.</param>
    /// <param name="metrics">The family's numbers (#3602, #3603). <see cref="PgLogEventMetrics.RelationName"/> is an
    /// identifier already in the stored message.</param>
    public static PgLogEvent From(
        in PgLogEntry entry,
        string family,
        string? databaseName = null,
        string? userName = null,
        string? applicationName = null,
        PgLogEventMetrics metrics = default)
    {
        return new PgLogEvent(
            OccurredAtUtc: entry.OccurredAtUtc,
            Family: family,
            Severity: entry.Severity,
            SqlState: entry.SqlState,
            DatabaseName: databaseName ?? entry.DatabaseName,
            UserName: userName ?? entry.UserName,
            ApplicationName: applicationName ?? entry.ApplicationName,
            Pid: entry.Pid,
            /* #3944: the message, and the prose of the detail and context, as PostgreSQL wrote them. #3920: a
               DETAIL can carry other sessions' SQL (a deadlock's `Process N: query` lines, a crash's `Failed
               process was running: query`), and a CONTEXT the statement a function was running (`SQL statement
               "UPDATE ... WHERE id = 42"`); that SQL is normalized like a stored statement, and so is the token a
               syntax error quotes, in any catalogue's words (#3996's reviews, #4006). A deadlock report's later
               queries are read past one cut inside a literal only when the entry proves its DETAIL whole. The one
               exception to the prose rule: the row values PostgreSQL's own fixed formats carry (a key's values, a
               failing row, a COPY or JSON input line, a rejected input value) are masked in their slot, and the
               entry's SQLSTATE, where the log carries one, names the class whose unread shapes are withheld. The HINT
               companion is deliberately NOT stored: it is advice text, never evidence, and nothing here claims
               otherwise. */
            Message: PgLogTextRedactor.RedactMessage(entry.Message, sqlState: entry.SqlState) ?? string.Empty,
            Detail: PgLogTextRedactor.RedactDetail(entry.Detail, entry.DetailComplete, entry.SqlState),
            Context: PgLogTextRedactor.RedactContext(entry.Context),
            /* Stamped by the classifier under the store's key (#4004); see the summary. */
            StatementFingerprint: null,
            RawLineHash: string.Empty,
            Metrics: metrics,
            ClientAddress: entry.ClientAddress ?? PgLogClientAddress.FromMessage(entry.Message));
    }
}

/// <summary>
/// The numbers a family parser lifts from its line (#3602, #3603), all nullable. Null means the line lacked the clause,
/// never zero. <c>temp_file</c> carries <see cref="Bytes"/>, <c>autovacuum</c> the run figures.
/// </summary>
/// <param name="RelationName"><c>schema.table</c> of an autovacuum or autoanalyze run. Null for a spill (a pgsql_tmp file
/// is not a relation).</param>
/// <param name="Bytes">Spill file size in bytes. Null on other families.</param>
/// <param name="DurationMs">Wall-clock time in whole milliseconds, from <c>elapsed: N.NN s</c>.</param>
/// <param name="PagesRemoved">Heap pages truncated off the end.</param>
/// <param name="PagesRemaining">Relation pages after the run.</param>
/// <param name="TuplesRemoved">Dead tuples reclaimed.</param>
/// <param name="TuplesRemaining">Estimated live tuples left.</param>
/// <param name="BufferHits"><c>buffer usage: N hits</c>.</param>
/// <param name="BufferMisses">Misses on 16 and 17. PostgreSQL 18 renamed it <c>reads</c>, and this reads either.</param>
/// <param name="BufferDirtied">Buffers dirtied.</param>
/// <param name="WalRecords"><c>WAL usage: N records</c>.</param>
/// <param name="WalBytes"><c>WAL usage: N bytes</c>.</param>
/// <param name="IsAnalyze">False for automatic vacuum (all variants), true for automatic analyze, null elsewhere.</param>
public readonly record struct PgLogEventMetrics(
    string? RelationName = null,
    long? Bytes = null,
    long? DurationMs = null,
    long? PagesRemoved = null,
    long? PagesRemaining = null,
    long? TuplesRemoved = null,
    long? TuplesRemaining = null,
    long? BufferHits = null,
    long? BufferMisses = null,
    long? BufferDirtied = null,
    long? WalRecords = null,
    long? WalBytes = null,
    bool? IsAnalyze = null)
{
    /// <summary>Every member null — the value of every family without numbers of its own.</summary>
    public static PgLogEventMetrics None => default;
}
