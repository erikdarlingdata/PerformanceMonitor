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
/// One CLASSIFIED log event, in the shape <c>collect.pg_log_events</c> stores (#3601). Built only by a family parser from
/// a <see cref="PgLogEntry"/> through <see cref="From"/>, where the SQL PostgreSQL writes into the entry meets
/// <see cref="PgLogTextRedactor"/>, so a parser cannot construct a row that keeps a statement's text, an auto_explain plan,
/// or a literal from a DETAIL or CONTEXT SQL frame. The prose is stored as written (#3944).
///
/// <para>A family's own numbers are nullable columns on this one row (<see cref="PgLogEventMetrics"/>, V130), so "everything
/// at 03:07" and "what did the 03:07 spill cost" are one query with one identity, dedupe and retention. The family column
/// says which columns can be non-null. A nullable no-default column on a compressed hypertable is catalog-only.</para>
/// </summary>
/// <param name="OccurredAtUtc">When PostgreSQL wrote the line. Kind is Utc.</param>
/// <param name="Family">One of <see cref="PgLogFamilies.All"/>.</param>
/// <param name="Severity">PostgreSQL's label as written.</param>
/// <param name="SqlState">From a <c>%e</c> prefix or the front of a verbose stderr entry (#12075), or null.</param>
/// <param name="DatabaseName">From the prefix or the message, or null.</param>
/// <param name="UserName">From the prefix or the message, or null.</param>
/// <param name="ApplicationName">From the message where it names one (connection authorized), or null.</param>
/// <param name="Pid">The backend that wrote the line.</param>
/// <param name="Message">PostgreSQL's prose, as written (#3944); an auto_explain plan report keeps only its duration
/// line, and a syntax error's quoted SQL is normalized (#3996).</param>
/// <param name="Detail">As written, with the SQL PostgreSQL writes into a DETAIL normalized; or null.</param>
/// <param name="Context">The <c>CONTEXT:</c> companion as written, with the statement an SQL frame quotes normalized; or
/// null. A lock wait's tuple and relation, or a function frame (<c>PL/pgSQL function f() line 3 at RAISE</c>).</param>
/// <param name="StatementFingerprint">Keyed hash of the REDACTED statement, or null where the entry had none. See
/// <see cref="PgLogHashKey.Fingerprint"/>. Never returned by any read surface (#4004).</param>
/// <param name="RawLineHash">Identity across sightings, keyed. See <see cref="PgLogHashKey.RawLineHash"/>. Never
/// returned by any read surface (#3996, #4004).</param>
/// <param name="Metrics">The family's lifted numbers (#3602, #3603), or <see cref="PgLogEventMetrics.None"/>.
/// Every member nullable.</param>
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
    PgLogEventMetrics Metrics)
{
    /// <summary><see cref="PgLogEntry.RankOf"/> over <see cref="Severity"/>: seriousness order, not <c>log_min_messages</c>'.</summary>
    public int SeverityRank => PgLogEntry.RankOf(Severity);

    /// <summary>
    /// The ONE constructor path. Normalizes the SQL in the entry's DETAIL and CONTEXT. A parser supplies the family and what
    /// it extracted that the prefix did not carry, never stored text of its own.
    ///
    /// <para>The two identities are not computed here (#4004): they are keyed with the store's secret, which a parser lacks.
    /// The classifier stamps both (<see cref="PgLogHashKey.Stamp"/>) and the collector's writer refuses an unstamped
    /// event.</para>
    /// </summary>
    /// <param name="entry">The assembled, unredacted entry.</param>
    /// <param name="family">The family this parser claims it for.</param>
    /// <param name="databaseName">Overrides the prefix's, where the message named one (connection lines).</param>
    /// <param name="userName">Overrides the prefix's, where the message named one.</param>
    /// <param name="applicationName">From the message, where it named one.</param>
    /// <param name="metrics">The family's lifted numbers, where it has any (#3602, #3603).
    /// <see cref="PgLogEventMetrics.RelationName"/> is an identifier PostgreSQL wrote after <c>table</c>, lifted out of
    /// the <c>message</c> that is stored as written anyway, like <paramref name="databaseName"/>.</param>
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
            ApplicationName: applicationName,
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
            Metrics: metrics);
    }
}

/// <summary>
/// The numbers a family parser lifts out of its line (#3602, #3603): the V130 columns of <c>collect.pg_log_events</c>,
/// every one nullable and null for a family that has none.
///
/// <para>A <c>temp_file</c> event carries <see cref="Bytes"/> only (the spilling statement is fingerprinted on the generic
/// row). An <c>autovacuum</c> event carries <see cref="RelationName"/>, <see cref="IsAnalyze"/>, <see cref="DurationMs"/>
/// and whichever page, tuple, buffer and WAL figures the line had. Null means the line did not carry the clause, never zero.</para>
///
/// <para>Not lifted: <c>avg read rate</c> and <c>avg write rate</c> (derivable, and printed as <c>0.000</c> under a
/// second), the CPU split, per-index lines, and the <c>removable cutoff</c> and <c>relfrozenxid</c> lines
/// (<c>pg_wraparound_stats</c> samples those).</para>
/// </summary>
/// <param name="RelationName"><c>schema.table</c> for an autovacuum / autoanalyze run; the database part
/// of PostgreSQL's <c>"db.schema.table"</c> goes to the row's <c>database_name</c>. Null for a spill: a
/// <c>log_temp_files</c> path names a pgsql_tmp file, not a relation.</param>
/// <param name="Bytes">The spilled file's size in bytes (<c>size N</c>). Null on every other family.</param>
/// <param name="DurationMs">The run's wall-clock time, from <c>elapsed: N.NN s</c>, stored as whole milliseconds.</param>
/// <param name="PagesRemoved"><c>pages: N removed</c>, heap pages truncated off the end of the relation.</param>
/// <param name="PagesRemaining"><c>pages: …, N remain</c>, the relation's size in pages after the run.</param>
/// <param name="TuplesRemoved"><c>tuples: N removed</c>, dead tuples actually reclaimed.</param>
/// <param name="TuplesRemaining"><c>tuples: …, N remain</c>, live tuples the run estimated it left.</param>
/// <param name="BufferHits"><c>buffer usage: N hits</c>.</param>
/// <param name="BufferMisses"><c>buffer usage: …, N misses</c> on 16 and 17; PostgreSQL 18 renamed the term
/// <c>reads</c> and this member reads either.</param>
/// <param name="BufferDirtied"><c>buffer usage: …, N dirtied</c>.</param>
/// <param name="WalRecords"><c>WAL usage: N records</c>.</param>
/// <param name="WalBytes"><c>WAL usage: …, N bytes</c>.</param>
/// <param name="IsAnalyze">False for <c>automatic vacuum of table</c> (including the aggressive and
/// to-prevent-wraparound variants), true for <c>automatic analyze of table</c>. Null on every other family.</param>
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
