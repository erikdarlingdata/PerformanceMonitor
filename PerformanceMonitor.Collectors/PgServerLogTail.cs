/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Globalization;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The self-hosted route's log tailer (#3601): the two CTEs every <c>pg_read_file</c> log reader opens with.
/// They find the CURRENT log file and read its last <see cref="TailBytes"/>.
/// Each consumer's <c>QueryText</c> stays a compile-time constant, which the collector base relies on.
///
/// <para><c>pg_ls_logdir()</c> finds the current file because <c>log_filename</c> is a strftime pattern.
/// <c>pg_ls_logdir()</c> returns names relative to <c>log_directory</c> and <c>pg_read_file</c> resolves a relative
/// path against the data directory, so <c>current_setting('log_directory')</c> is right for relative and absolute
/// settings. A hardcoded <c>'log/'</c> raises 58P01 elsewhere (#3410). The read offset is
/// <c>greatest(size - TailBytes, 0)</c>.</para>
///
/// <para><c>newest</c> excludes <c>.csv</c> and <c>.json</c> siblings (#3997). Those files carry the same content
/// and can share the same whole-second mtime, so <c>ORDER BY modification DESC LIMIT 1</c> alone can return
/// either, and no parser here reads them. The filter mirrors <c>StoreLogSweep.IsStderrLogFile</c>. A rotation ties
/// the same way (#4719), so <c>newest</c> orders by <c>modification DESC, name DESC</c>. Name DESC is a safe tiebreak
/// only where <c>log_filename</c> sorts chronologically (default <c>postgresql-%Y-%m-%d_%H%M%S</c>, RDS
/// <c>postgresql.log.YYYY-MM-DD-HH</c>), so keep it behind modification.</para>
///
/// <para><c>pg_current_logfile(format)</c> (PostgreSQL 10+, EXECUTE granted to <c>pg_monitor</c>) names the file the
/// logging collector is writing, and <c>newest</c> orders that name first (#12102). The mtime guess is the fallback
/// when the function answers NULL or the named file is not listed. PostgreSQL checks EXECUTE when the statement
/// starts, even inside an untaken <c>CASE</c> branch, so <see cref="WithResume"/> sends this text only when
/// <see cref="CollectorContext.PgCurrentLogFileGranted"/> is true (<see cref="PgCurrentLogFileCapability"/>) and
/// otherwise swaps each call for NULL.</para>
///
/// <para><c>newest</c> lists nothing unless <c>log_destination</c> includes <c>stderr</c> (#4019). Without it any
/// remaining <c>.log</c> file is stale. An empty <c>newest</c> sends the query to <see cref="NoStderrLogFileMarkerSql"/>'s
/// named refusal. The value is compared case-insensitively with spaces removed, since PostgreSQL accepts
/// <c>'Stderr, CSVlog'</c>.</para>
///
/// <para>The listing is gated on <c>logging_collector</c> (#3410): off means the log directory may not exist, and
/// 58P01 every cycle on a deliberate configuration is the wrong report. The predicate is pseudoconstant, so
/// <c>pg_ls_logdir()</c> never runs when it is false. <see cref="LoggingCollectorOffMarkerSql"/> is the
/// <c>UNION ALL</c> marker arm each consumer appends, and <c>ReadAsync</c> turns it into
/// <see cref="PgLoggingCollectorOffException"/>, a named non-fatal skip.</para>
///
/// <para><see cref="NoStderrLogFileMarkerSql"/> is the second marker arm (#3997), true when the collector is on and
/// <c>newest</c> is empty. It becomes <see cref="PgNoStderrLogFileException"/>. The two markers are mutually exclusive
/// because one needs the setting off and the other on.</para>
///
/// <para>A consumer that keeps a marker under <see cref="ResumeStateKey"/> passes the file and byte offset the
/// previous read reached (#4699). The read finishes that file from the offset (the last <see cref="TailBytes"/> when
/// the backlog is larger), then reads the newest file. The next offset is the first line start inside the last
/// <see cref="ResumeOverlapBytes"/>, so a cut entry is whole next time, and the identity hashes dedupe the overlap.
/// Every consumer therefore needs an identity column (<c>deadlock_hash</c>, <c>plan_hash</c>, <c>raw_line_hash</c>).
/// Skipped bytes, skipped files and a missing or recycled marker file are reported on the collection-log row
/// (<see cref="BytesSkippedMeasurement"/>, <see cref="FilesSkippedByRotationMeasurement"/>,
/// <see cref="ResumeFileMissingMeasurement"/>, <see cref="ResumeFileRecycledMeasurement"/>). With no marker the read is
/// the last <see cref="TailBytes"/> of the newest file. The csvlog and jsonlog twins use <see cref="ResumeStateKeyCsv"/>
/// and <see cref="ResumeStateKeyJson"/>. The managed route (<c>RdsLogSource</c>) keeps its own marker.</para>
/// </summary>
public static class PgServerLogTail
{
    /// <summary>
    /// How much of the log tail to read per cycle. Bounded because the file can reach hundreds of megabytes (#2565).
    /// </summary>
    public const int TailBytes = 4 * 1024 * 1024;

    /// <summary>
    /// <see cref="TailBytes"/> spelled for splicing into SQL. A const string keeps every consumer's query a
    /// compile-time constant and keeps the number in ONE place.
    /// </summary>
    public const string TailBytesLiteral = "4194304";

    /// <summary>The state key a consumer keeps its resume marker under: <c>"&lt;offset&gt;|&lt;file name&gt;"</c>.</summary>
    public const string ResumeStateKey = "log_resume";

    /// <summary>
    /// How much of what a read returned the next read covers again, line-aligned. The overlap keeps the guarantee
    /// that an entry cut at the end of one read is whole in the next; the identity hashes dedupe it at read time.
    /// </summary>
    public const int ResumeOverlapBytes = 1024 * 1024;

    /// <summary><see cref="ResumeOverlapBytes"/> spelled for splicing into SQL.</summary>
    public const string ResumeOverlapBytesLiteral = "1048576";

    /// <summary>The text every resume row starts with.</summary>
    public const string ResumeRowPrefix = "pm-log-resume|";

    /// <summary>
    /// The resume row's text: next offset, files skipped, bytes skipped, fallback reason, then the file name last so
    /// a <c>|</c> inside <c>log_filename</c> cannot break the parse.
    /// </summary>
    public const string ResumeRowSql =
        "'pm-log-resume|' || r.next_offset || '|' || r.skipped_files || '|' || r.skipped_bytes || '|' || r.fallback || '|' || r.name";

    /// <summary>The csvlog route's marker key: a target that switches <c>log_destination</c> never reads another format's file name as a missing file.</summary>
    public const string ResumeStateKeyCsv = "log_resume_csv";

    /// <summary>The jsonlog route's marker key.</summary>
    public const string ResumeStateKeyJson = "log_resume_json";

    /// <summary>The state keys a resuming consumer declares: one per log format.</summary>
    public static IReadOnlyList<string> ResumeStateKeys { get; } = new[] { ResumeStateKey, ResumeStateKeyCsv, ResumeStateKeyJson };

    /// <summary>1 when the regex arm of a stderr read returned more matches than the collector's row limit.</summary>
    public const string MatchesLimitedMeasurement = "log_matches_limited";

    /// <summary>Records <see cref="MatchesLimitedMeasurement"/> = 1 for a read whose regex arm returned more matches than the row limit.</summary>
    public static void MeasureMatchesLimited(CollectorContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        context.Measure(MatchesLimitedMeasurement, 1);
    }

    /// <summary>The sentence beside <see cref="MatchesLimitedMeasurement"/>.</summary>
    public const string LogMatchesLimitedNote =
        "More matching log entries were in this read than the collector's row limit, so the newest ones were kept and "
        + "older ones in this window were not collected (#4699)";

    /// <summary>Count of log files between the marked file and the newest that no read opened.</summary>
    public const string FilesSkippedByRotationMeasurement = "log_files_skipped_by_rotation";

    /// <summary>Bytes before the read window that no read covered.</summary>
    public const string BytesSkippedMeasurement = "log_bytes_skipped";

    /// <summary>1 when the file the marker names is gone from the log directory.</summary>
    public const string ResumeFileMissingMeasurement = "log_resume_file_missing";

    /// <summary>1 when the file the marker names is smaller than the offset already read.</summary>
    public const string ResumeFileRecycledMeasurement = "log_resume_file_recycled";

    /// <summary>The sentence beside <see cref="ResumeFileMissingMeasurement"/> and <see cref="ResumeFileRecycledMeasurement"/>.</summary>
    public const string LogResumeLostNote =
        "The log file this collector had read up to is gone from log_directory, or is now smaller than the offset "
        + "already read (recycled under the same name), so this read fell back to the newest file's last 4 MB and "
        + "whatever the old file received after the previous read was not collected (#4699)";

    /// <summary>The sentence beside <see cref="FilesSkippedByRotationMeasurement"/>.</summary>
    public const string LogFilesSkippedNote =
        "More than one log rotation happened between two reads: this read finished the file the previous read stopped "
        + "in and read the newest one, and log_files_skipped_by_rotation counts the files between them that no read "
        + "opened (#4699)";

    /// <summary>The sentence beside <see cref="BytesSkippedMeasurement"/>.</summary>
    public const string LogBytesSkippedNote =
        "The log grew by more than the 4 MB read window since the previous read, so this read took the last 4 MB and "
        + "log_bytes_skipped counts the bytes before it that no read covered (#4699)";

    /// <summary>
    /// The SQLSTATE PostgreSQL gives a <c>pg_read_file</c> slice that is not valid in the database encoding
    /// (#4735), <c>character_not_in_repertoire</c>. Recognised by this state, never by the message text.
    /// </summary>
    public const string EncodingRefusalSqlState = "22021";

    /// <summary>
    /// <see cref="TailBytes"/> spelled for splicing into SQL, so every consumer's query stays a compile-time constant.
    /// </summary>
    public const int MaxSplitCharacterShift = 3;

    /// <summary>
    /// Whether PostgreSQL refused a read for the encoding reason (#4735): <see cref="EncodingRefusalSqlState"/> on the
    /// text route. A binary-route read returns bytea, which carries no encoding check.
    /// </summary>
    public static bool IsEncodingRefusal(string? sqlState, bool binaryRoute) =>
        !binaryRoute && string.Equals(sqlState, EncodingRefusalSqlState, StringComparison.Ordinal);

    /// <summary>
    /// How far a text read's start moves forward, one byte at a time, after PostgreSQL refuses it with
    /// <see cref="EncodingRefusalSqlState"/> (#4735). The default start is <see cref="TailBytes"/> before the end and can
    /// split a multi-byte character. UTF-8 has at most three continuation bytes, so shifts of 1, 2 and 3 reach a boundary.
    /// </summary>
    public static bool ShouldRetryFromLaterStart(string? sqlState, int shift, bool binaryRoute) =>
        shift < MaxSplitCharacterShift && IsEncodingRefusal(sqlState, binaryRoute);

    /// <summary>The bound parameter the text tails add to their read start (#4735). Zero is an ordinary read.</summary>
    public const string ReadShiftParameter = "@log_read_shift";

    /// <summary>
    /// The query for a consumer of the stderr tail: the text plus the two resume parameters, bound from
    /// <see cref="CollectorContext.State"/> (NULL on first contact).
    /// </summary>
    public static CollectorQuery WithResume(string text, CollectorContext context, string stateKey = ResumeStateKey)
    {
        ArgumentNullException.ThrowIfNull(context);

        /* #12102: a login that cannot execute pg_current_logfile(text) is sent the listing-only pick, never the call. */
        if (!context.PgCurrentLogFileGranted)
        {
            text = PgCurrentLogFileCapability.WithoutCurrentFile(text);
        }

        string? file = null;
        long? offset = null;

        if (context.State.TryGetValue(stateKey, out var value) && TryParseResumeState(value, out var f, out var o))
        {
            file = f;
            offset = o;
        }

        var parameters = new List<CollectorParameter>
        {
            new CollectorParameter("@log_resume_file", file, CollectorParameterType.NVarChar260),
            new CollectorParameter("@log_resume_offset", offset, CollectorParameterType.BigInt),
        };

        /* #4735: only the text tails move their read start, and only they name the parameter. Binding it for a text
           that never uses it would hand the server a parameter it has no place for. */
        if (text.Contains(ReadShiftParameter, StringComparison.Ordinal))
        {
            parameters.Add(new CollectorParameter(ReadShiftParameter, (long)context.PgLogReadShiftBytes, CollectorParameterType.BigInt));
        }

        /* #6206: every consumer of the log tail goes through here, and the tails open with CTEs written AS MATERIALIZED,
           which PostgreSQL 11 and older reject at the keyword. */
        return new CollectorQuery(PgVersionSql.ForMajor(text, context.Target.PostgresMajorVersion), parameters);
    }

    /// <summary>Parses <c>"&lt;offset&gt;|&lt;file name&gt;"</c>; false for anything else.</summary>
    internal static bool TryParseResumeState(string? value, out string file, out long offset)
    {
        file = string.Empty;
        offset = 0;

        if (string.IsNullOrEmpty(value))
        {
            return false;
        }

        var bar = value.IndexOf('|', StringComparison.Ordinal);

        if (bar <= 0 || bar == value.Length - 1)
        {
            return false;
        }

        if (!long.TryParse(value.AsSpan(0, bar), NumberStyles.None, CultureInfo.InvariantCulture, out offset))
        {
            return false;
        }

        file = value[(bar + 1)..];
        return true;
    }

    /// <summary>
    /// True when the row is the resume row (consumed, never parsed as log). Stages the marker under <paramref name="stateKey"/> (the route's own key, the one the query's parameters were bound from) when well-formed; the runner persists <see cref="CollectorContext.PendingState"/> only after
    /// the COPY returned.
    /// </summary>
    public static bool TryConsumeResumeRow(string? text, bool fillColumnIsNull, string stateKey, CollectorContext context)
    {
        if (!TryConsumeResumeRow(text, fillColumnIsNull, context, out var next))
        {
            return false;
        }

        if (next is not null)
        {
            context.PendingState[stateKey] = next;
        }

        return true;
    }

    /// <summary>
    /// The same recognition and measurements as the four-argument overload, but the marker is returned in
    /// <paramref name="nextMarker"/> (null when the row was malformed) and the reader stages it after its loop. The marker
    /// always advances, whether or not the row limit cut the match set.
    /// </summary>
    public static bool TryConsumeResumeRow(string? text, bool fillColumnIsNull, CollectorContext context, out string? nextMarker)
    {
        ArgumentNullException.ThrowIfNull(context);
        nextMarker = null;

        if (!fillColumnIsNull || text is null || !text.StartsWith(ResumeRowPrefix, StringComparison.Ordinal))
        {
            return false;
        }

        var p = text[ResumeRowPrefix.Length..].Split('|', 5);

        if (p.Length != 5 || p[4].Length == 0
            || !long.TryParse(p[0], NumberStyles.None, CultureInfo.InvariantCulture, out var next)
            || !long.TryParse(p[1], NumberStyles.None, CultureInfo.InvariantCulture, out var files)
            || !decimal.TryParse(p[2], NumberStyles.None, CultureInfo.InvariantCulture, out var bytes))
        {
            return true;
        }

        nextMarker = next.ToString(CultureInfo.InvariantCulture) + "|" + p[4];

        if (files > 0)
        {
            context.Measure(FilesSkippedByRotationMeasurement, files);
        }

        if (bytes > 0)
        {
            context.Measure(BytesSkippedMeasurement, (long)Math.Min(bytes, long.MaxValue));
        }

        if (p[3] == "missing")
        {
            context.Measure(ResumeFileMissingMeasurement, 1);
        }

        if (p[3] == "recycled")
        {
            context.Measure(ResumeFileRecycledMeasurement, 1);
        }

        return true;
    }

    /// <summary>The C# twin of the resume CTE's <c>next_offset</c> rule, for pins.</summary>
    public static long NextResumeOffset(ReadOnlySpan<byte> body, long readFrom)
    {
        var cut = Math.Max(body.Length - ResumeOverlapBytes, 0);

        if (cut == 0)
        {
            return readFrom;
        }

        var nl = body[cut..].IndexOf((byte)'\n');
        return nl < 0 ? readFrom : readFrom + cut + nl + 1;
    }

    /// <summary>
    /// The opening CTEs (<c>params</c> through <c>resume</c>, ending in <c>tail</c> and <c>resume</c>). A consumer's query is
    /// <c>WITH</c> + this + its own <c>SELECT ... FROM tail</c>. It has no trailing comma or newline.
    /// </summary>
    public const string TailCteSql = @"
WITH params AS (
    SELECT CAST(@log_resume_file AS text) AS file,
           CAST(@log_resume_offset AS bigint) AS off
),
listing AS MATERIALIZED (
    SELECT name, size, modification
    FROM pg_catalog.pg_ls_logdir()
    WHERE pg_catalog.current_setting('logging_collector') = 'on'
      AND name !~* '\.(csv|json)$'
      AND 'stderr' = ANY (pg_catalog.string_to_array(pg_catalog.lower(pg_catalog.replace(pg_catalog.current_setting('log_destination'), ' ', '')), ','))
),
cur AS MATERIALIZED (
    SELECT pg_catalog.regexp_replace(CASE WHEN pg_catalog.current_setting('logging_collector') = 'on'
                                     THEN pg_catalog.pg_current_logfile('stderr') END, '^.*[/\\]', '') AS name
),
newest AS (
    SELECT name, size, modification
    FROM listing
    ORDER BY (name IS NOT DISTINCT FROM (SELECT c.name FROM cur AS c)) DESC, modification DESC, name DESC
    LIMIT 1
),
marked AS (
    SELECT l.name, l.size, l.modification, p.off
    FROM listing AS l
    JOIN params AS p ON l.name = p.file
),
ranges AS (
    SELECT 1 AS part, m.name,
           CASE WHEN m.size - m.off > " + TailBytesLiteral + @" THEN m.size - " + TailBytesLiteral + @" ELSE m.off END AS read_from,
           greatest(m.size - " + TailBytesLiteral + @" - m.off, 0) AS skipped_bytes
    FROM marked AS m
    JOIN newest AS nw ON m.name <> nw.name
    WHERE m.size >= m.off
    UNION ALL
    SELECT 2, nw.name,
           CASE WHEN m.name = nw.name AND nw.size >= m.off THEN greatest(m.off, nw.size - " + TailBytesLiteral + @")
                ELSE greatest(nw.size - " + TailBytesLiteral + @", 0) END,
           CASE WHEN m.name = nw.name AND nw.size >= m.off THEN greatest(nw.size - " + TailBytesLiteral + @" - m.off, 0)
                WHEN m.size >= m.off THEN greatest(nw.size - " + TailBytesLiteral + @", 0)
                ELSE 0 END
    FROM newest AS nw
    LEFT JOIN marked AS m ON true
),
tail AS (
    SELECT n.part, n.name, n.read_from + sh.shift AS read_from, n.skipped_bytes,
           pg_catalog.pg_read_file(
               pg_catalog.current_setting('log_directory') || '/' || n.name,
               n.read_from + sh.shift,
               " + TailBytesLiteral + @") AS body
    FROM ranges AS n
    CROSS JOIN (SELECT CAST(@log_read_shift AS bigint) AS shift) AS sh
),
resume AS (
    SELECT t.name,
           CASE WHEN c.cut = 0 OR s.nl = 0 THEN t.read_from ELSE t.read_from + c.cut + s.nl END AS next_offset,
           (SELECT pg_catalog.count(*) FROM listing AS l, marked AS m
             WHERE m.name <> t.name AND l.name <> m.name AND l.name <> t.name
               AND l.modification >= m.modification) AS skipped_files,
           (SELECT pg_catalog.sum(x.skipped_bytes) FROM tail AS x) AS skipped_bytes,
           CASE WHEN p.file IS NULL THEN ''
                WHEN NOT EXISTS (SELECT 1 FROM marked) THEN 'missing'
                WHEN EXISTS (SELECT 1 FROM marked AS m WHERE m.size < m.off) THEN 'recycled'
                ELSE '' END AS fallback
    FROM tail AS t
    CROSS JOIN params AS p
    CROSS JOIN LATERAL (SELECT greatest(pg_catalog.octet_length(t.body) - " + ResumeOverlapBytesLiteral + @", 0) AS cut) AS c
    CROSS JOIN LATERAL (SELECT pg_catalog.position(pg_catalog.substring(
               pg_catalog.convert_to(t.body, pg_catalog.current_setting('server_encoding')), c.cut + 1), '\x0a'::bytea) AS nl) AS s
    WHERE t.part = 2
)";

    /// <summary>
    /// The binary-route twin of <see cref="TailCteSql"/> (#4046): <c>pg_read_binary_file</c> returns <c>bytea</c>. A consumer
    /// sends it instead of <see cref="TailCteSql"/>, never both, once <see cref="PgReadBinaryFileCapability.IsGrantedAsync"/>
    /// finds the grant (see <see cref="PgReadBinaryFileCapability"/> for why a <c>CASE</c> cannot choose). It is an
    /// independent literal so a change here cannot alter the byte-for-byte pin on <see cref="TailCteSql"/>.
    /// </summary>
    public const string TailCteBinarySql = @"
WITH params AS (
    SELECT CAST(@log_resume_file AS text) AS file,
           CAST(@log_resume_offset AS bigint) AS off
),
listing AS MATERIALIZED (
    SELECT name, size, modification
    FROM pg_catalog.pg_ls_logdir()
    WHERE pg_catalog.current_setting('logging_collector') = 'on'
      AND name !~* '\.(csv|json)$'
      AND 'stderr' = ANY (pg_catalog.string_to_array(pg_catalog.lower(pg_catalog.replace(pg_catalog.current_setting('log_destination'), ' ', '')), ','))
),
cur AS MATERIALIZED (
    SELECT pg_catalog.regexp_replace(CASE WHEN pg_catalog.current_setting('logging_collector') = 'on'
                                     THEN pg_catalog.pg_current_logfile('stderr') END, '^.*[/\\]', '') AS name
),
newest AS (
    SELECT name, size, modification
    FROM listing
    ORDER BY (name IS NOT DISTINCT FROM (SELECT c.name FROM cur AS c)) DESC, modification DESC, name DESC
    LIMIT 1
),
marked AS (
    SELECT l.name, l.size, l.modification, p.off
    FROM listing AS l
    JOIN params AS p ON l.name = p.file
),
ranges AS (
    SELECT 1 AS part, m.name,
           CASE WHEN m.size - m.off > " + TailBytesLiteral + @" THEN m.size - " + TailBytesLiteral + @" ELSE m.off END AS read_from,
           greatest(m.size - " + TailBytesLiteral + @" - m.off, 0) AS skipped_bytes
    FROM marked AS m
    JOIN newest AS nw ON m.name <> nw.name
    WHERE m.size >= m.off
    UNION ALL
    SELECT 2, nw.name,
           CASE WHEN m.name = nw.name AND nw.size >= m.off THEN greatest(m.off, nw.size - " + TailBytesLiteral + @")
                ELSE greatest(nw.size - " + TailBytesLiteral + @", 0) END,
           CASE WHEN m.name = nw.name AND nw.size >= m.off THEN greatest(nw.size - " + TailBytesLiteral + @" - m.off, 0)
                WHEN m.size >= m.off THEN greatest(nw.size - " + TailBytesLiteral + @", 0)
                ELSE 0 END
    FROM newest AS nw
    LEFT JOIN marked AS m ON true
),
tail AS (
    SELECT n.part, n.name, n.read_from, n.skipped_bytes,
           pg_catalog.pg_read_binary_file(
               pg_catalog.current_setting('log_directory') || '/' || n.name,
               n.read_from,
               " + TailBytesLiteral + @") AS body
    FROM ranges AS n
),
resume AS (
    SELECT t.name,
           CASE WHEN c.cut = 0 OR s.nl = 0 THEN t.read_from ELSE t.read_from + c.cut + s.nl END AS next_offset,
           (SELECT pg_catalog.count(*) FROM listing AS l, marked AS m
             WHERE m.name <> t.name AND l.name <> m.name AND l.name <> t.name
               AND l.modification >= m.modification) AS skipped_files,
           (SELECT pg_catalog.sum(x.skipped_bytes) FROM tail AS x) AS skipped_bytes,
           CASE WHEN p.file IS NULL THEN ''
                WHEN NOT EXISTS (SELECT 1 FROM marked) THEN 'missing'
                WHEN EXISTS (SELECT 1 FROM marked AS m WHERE m.size < m.off) THEN 'recycled'
                ELSE '' END AS fallback
    FROM tail AS t
    CROSS JOIN params AS p
    CROSS JOIN LATERAL (SELECT greatest(pg_catalog.octet_length(t.body) - " + ResumeOverlapBytesLiteral + @", 0) AS cut) AS c
    CROSS JOIN LATERAL (SELECT pg_catalog.position(pg_catalog.substring(t.body, c.cut + 1), '\x0a'::bytea) AS nl) AS s
    WHERE t.part = 2
)";

    /// <summary>
    /// The csvlog twin of <see cref="TailCteSql"/> (#4053): <c>newest</c> requires <c>'csvlog' = ANY(...)</c> in
    /// <c>log_destination</c> and selects the newest <c>name ~* '\.csv$'</c> file. Only <see cref="PgLogEventsCollector"/>
    /// sends it, once <see cref="CollectorContext.PgLogUsesCsvlog"/> is set. It is an independent literal so a change here
    /// cannot alter the byte-for-byte pin on the stderr twins.
    /// </summary>
    public const string TailCsvCteSql = @"
WITH params AS (
    SELECT CAST(@log_resume_file AS text) AS file,
           CAST(@log_resume_offset AS bigint) AS off
),
listing AS MATERIALIZED (
    SELECT name, size, modification
    FROM pg_catalog.pg_ls_logdir()
    WHERE pg_catalog.current_setting('logging_collector') = 'on'
      AND name ~* '\.csv$'
      AND 'csvlog' = ANY (pg_catalog.string_to_array(pg_catalog.lower(pg_catalog.replace(pg_catalog.current_setting('log_destination'), ' ', '')), ','))
),
cur AS MATERIALIZED (
    SELECT pg_catalog.regexp_replace(CASE WHEN pg_catalog.current_setting('logging_collector') = 'on'
                                     THEN pg_catalog.pg_current_logfile('csvlog') END, '^.*[/\\]', '') AS name
),
newest AS (
    SELECT name, size, modification
    FROM listing
    ORDER BY (name IS NOT DISTINCT FROM (SELECT c.name FROM cur AS c)) DESC, modification DESC, name DESC
    LIMIT 1
),
marked AS (
    SELECT l.name, l.size, l.modification, p.off
    FROM listing AS l
    JOIN params AS p ON l.name = p.file
),
ranges AS (
    SELECT 1 AS part, m.name,
           CASE WHEN m.size - m.off > " + TailBytesLiteral + @" THEN m.size - " + TailBytesLiteral + @" ELSE m.off END AS read_from,
           greatest(m.size - " + TailBytesLiteral + @" - m.off, 0) AS skipped_bytes
    FROM marked AS m
    JOIN newest AS nw ON m.name <> nw.name
    WHERE m.size >= m.off
    UNION ALL
    SELECT 2, nw.name,
           CASE WHEN m.name = nw.name AND nw.size >= m.off THEN greatest(m.off, nw.size - " + TailBytesLiteral + @")
                ELSE greatest(nw.size - " + TailBytesLiteral + @", 0) END,
           CASE WHEN m.name = nw.name AND nw.size >= m.off THEN greatest(nw.size - " + TailBytesLiteral + @" - m.off, 0)
                WHEN m.size >= m.off THEN greatest(nw.size - " + TailBytesLiteral + @", 0)
                ELSE 0 END
    FROM newest AS nw
    LEFT JOIN marked AS m ON true
),
tail AS (
    SELECT n.part, n.name, n.read_from + sh.shift AS read_from, n.skipped_bytes,
           pg_catalog.pg_read_file(
               pg_catalog.current_setting('log_directory') || '/' || n.name,
               n.read_from + sh.shift,
               " + TailBytesLiteral + @") AS body
    FROM ranges AS n
    CROSS JOIN (SELECT CAST(@log_read_shift AS bigint) AS shift) AS sh
),
resume AS (
    SELECT t.name,
           CASE WHEN c.cut = 0 OR s.nl = 0 THEN t.read_from ELSE t.read_from + c.cut + s.nl END AS next_offset,
           (SELECT pg_catalog.count(*) FROM listing AS l, marked AS m
             WHERE m.name <> t.name AND l.name <> m.name AND l.name <> t.name
               AND l.modification >= m.modification) AS skipped_files,
           (SELECT pg_catalog.sum(x.skipped_bytes) FROM tail AS x) AS skipped_bytes,
           CASE WHEN p.file IS NULL THEN ''
                WHEN NOT EXISTS (SELECT 1 FROM marked) THEN 'missing'
                WHEN EXISTS (SELECT 1 FROM marked AS m WHERE m.size < m.off) THEN 'recycled'
                ELSE '' END AS fallback
    FROM tail AS t
    CROSS JOIN params AS p
    CROSS JOIN LATERAL (SELECT greatest(pg_catalog.octet_length(t.body) - " + ResumeOverlapBytesLiteral + @", 0) AS cut) AS c
    CROSS JOIN LATERAL (SELECT pg_catalog.position(pg_catalog.substring(
               pg_catalog.convert_to(t.body, pg_catalog.current_setting('server_encoding')), c.cut + 1), '\x0a'::bytea) AS nl) AS s
    WHERE t.part = 2
)";

    /// <summary>
    /// The binary-route twin of <see cref="TailCsvCteSql"/> (#4053), sent only once
    /// <see cref="PgReadBinaryFileCapability.IsGrantedAsync"/> finds the grant.
    /// </summary>
    public const string TailCsvCteBinarySql = @"
WITH params AS (
    SELECT CAST(@log_resume_file AS text) AS file,
           CAST(@log_resume_offset AS bigint) AS off
),
listing AS MATERIALIZED (
    SELECT name, size, modification
    FROM pg_catalog.pg_ls_logdir()
    WHERE pg_catalog.current_setting('logging_collector') = 'on'
      AND name ~* '\.csv$'
      AND 'csvlog' = ANY (pg_catalog.string_to_array(pg_catalog.lower(pg_catalog.replace(pg_catalog.current_setting('log_destination'), ' ', '')), ','))
),
cur AS MATERIALIZED (
    SELECT pg_catalog.regexp_replace(CASE WHEN pg_catalog.current_setting('logging_collector') = 'on'
                                     THEN pg_catalog.pg_current_logfile('csvlog') END, '^.*[/\\]', '') AS name
),
newest AS (
    SELECT name, size, modification
    FROM listing
    ORDER BY (name IS NOT DISTINCT FROM (SELECT c.name FROM cur AS c)) DESC, modification DESC, name DESC
    LIMIT 1
),
marked AS (
    SELECT l.name, l.size, l.modification, p.off
    FROM listing AS l
    JOIN params AS p ON l.name = p.file
),
ranges AS (
    SELECT 1 AS part, m.name,
           CASE WHEN m.size - m.off > " + TailBytesLiteral + @" THEN m.size - " + TailBytesLiteral + @" ELSE m.off END AS read_from,
           greatest(m.size - " + TailBytesLiteral + @" - m.off, 0) AS skipped_bytes
    FROM marked AS m
    JOIN newest AS nw ON m.name <> nw.name
    WHERE m.size >= m.off
    UNION ALL
    SELECT 2, nw.name,
           CASE WHEN m.name = nw.name AND nw.size >= m.off THEN greatest(m.off, nw.size - " + TailBytesLiteral + @")
                ELSE greatest(nw.size - " + TailBytesLiteral + @", 0) END,
           CASE WHEN m.name = nw.name AND nw.size >= m.off THEN greatest(nw.size - " + TailBytesLiteral + @" - m.off, 0)
                WHEN m.size >= m.off THEN greatest(nw.size - " + TailBytesLiteral + @", 0)
                ELSE 0 END
    FROM newest AS nw
    LEFT JOIN marked AS m ON true
),
tail AS (
    SELECT n.part, n.name, n.read_from, n.skipped_bytes,
           pg_catalog.pg_read_binary_file(
               pg_catalog.current_setting('log_directory') || '/' || n.name,
               n.read_from,
               " + TailBytesLiteral + @") AS body
    FROM ranges AS n
),
resume AS (
    SELECT t.name,
           CASE WHEN c.cut = 0 OR s.nl = 0 THEN t.read_from ELSE t.read_from + c.cut + s.nl END AS next_offset,
           (SELECT pg_catalog.count(*) FROM listing AS l, marked AS m
             WHERE m.name <> t.name AND l.name <> m.name AND l.name <> t.name
               AND l.modification >= m.modification) AS skipped_files,
           (SELECT pg_catalog.sum(x.skipped_bytes) FROM tail AS x) AS skipped_bytes,
           CASE WHEN p.file IS NULL THEN ''
                WHEN NOT EXISTS (SELECT 1 FROM marked) THEN 'missing'
                WHEN EXISTS (SELECT 1 FROM marked AS m WHERE m.size < m.off) THEN 'recycled'
                ELSE '' END AS fallback
    FROM tail AS t
    CROSS JOIN params AS p
    CROSS JOIN LATERAL (SELECT greatest(pg_catalog.octet_length(t.body) - " + ResumeOverlapBytesLiteral + @", 0) AS cut) AS c
    CROSS JOIN LATERAL (SELECT pg_catalog.position(pg_catalog.substring(t.body, c.cut + 1), '\x0a'::bytea) AS nl) AS s
    WHERE t.part = 2
)";

    /// <summary>
    /// The jsonlog twin of <see cref="TailCteSql"/> (#4053): <c>newest</c> requires <c>'jsonlog' = ANY(...)</c> in
    /// <c>log_destination</c> and selects the newest <c>name ~* '\.json$'</c> file. Only <see cref="PgLogEventsCollector"/>
    /// sends it, once <see cref="CollectorContext.PgLogUsesJsonlog"/> is set. jsonlog wins over csvlog when both are
    /// configured (see <see cref="PgLogFormatCapability"/>). It is an independent literal so a change here cannot alter
    /// the byte-for-byte pin on the other twins.
    /// </summary>
    public const string TailJsonCteSql = @"
WITH params AS (
    SELECT CAST(@log_resume_file AS text) AS file,
           CAST(@log_resume_offset AS bigint) AS off
),
listing AS MATERIALIZED (
    SELECT name, size, modification
    FROM pg_catalog.pg_ls_logdir()
    WHERE pg_catalog.current_setting('logging_collector') = 'on'
      AND name ~* '\.json$'
      AND 'jsonlog' = ANY (pg_catalog.string_to_array(pg_catalog.lower(pg_catalog.replace(pg_catalog.current_setting('log_destination'), ' ', '')), ','))
),
cur AS MATERIALIZED (
    SELECT pg_catalog.regexp_replace(CASE WHEN pg_catalog.current_setting('logging_collector') = 'on'
                                     THEN pg_catalog.pg_current_logfile('jsonlog') END, '^.*[/\\]', '') AS name
),
newest AS (
    SELECT name, size, modification
    FROM listing
    ORDER BY (name IS NOT DISTINCT FROM (SELECT c.name FROM cur AS c)) DESC, modification DESC, name DESC
    LIMIT 1
),
marked AS (
    SELECT l.name, l.size, l.modification, p.off
    FROM listing AS l
    JOIN params AS p ON l.name = p.file
),
ranges AS (
    SELECT 1 AS part, m.name,
           CASE WHEN m.size - m.off > " + TailBytesLiteral + @" THEN m.size - " + TailBytesLiteral + @" ELSE m.off END AS read_from,
           greatest(m.size - " + TailBytesLiteral + @" - m.off, 0) AS skipped_bytes
    FROM marked AS m
    JOIN newest AS nw ON m.name <> nw.name
    WHERE m.size >= m.off
    UNION ALL
    SELECT 2, nw.name,
           CASE WHEN m.name = nw.name AND nw.size >= m.off THEN greatest(m.off, nw.size - " + TailBytesLiteral + @")
                ELSE greatest(nw.size - " + TailBytesLiteral + @", 0) END,
           CASE WHEN m.name = nw.name AND nw.size >= m.off THEN greatest(nw.size - " + TailBytesLiteral + @" - m.off, 0)
                WHEN m.size >= m.off THEN greatest(nw.size - " + TailBytesLiteral + @", 0)
                ELSE 0 END
    FROM newest AS nw
    LEFT JOIN marked AS m ON true
),
tail AS (
    SELECT n.part, n.name, n.read_from + sh.shift AS read_from, n.skipped_bytes,
           pg_catalog.pg_read_file(
               pg_catalog.current_setting('log_directory') || '/' || n.name,
               n.read_from + sh.shift,
               " + TailBytesLiteral + @") AS body
    FROM ranges AS n
    CROSS JOIN (SELECT CAST(@log_read_shift AS bigint) AS shift) AS sh
),
resume AS (
    SELECT t.name,
           CASE WHEN c.cut = 0 OR s.nl = 0 THEN t.read_from ELSE t.read_from + c.cut + s.nl END AS next_offset,
           (SELECT pg_catalog.count(*) FROM listing AS l, marked AS m
             WHERE m.name <> t.name AND l.name <> m.name AND l.name <> t.name
               AND l.modification >= m.modification) AS skipped_files,
           (SELECT pg_catalog.sum(x.skipped_bytes) FROM tail AS x) AS skipped_bytes,
           CASE WHEN p.file IS NULL THEN ''
                WHEN NOT EXISTS (SELECT 1 FROM marked) THEN 'missing'
                WHEN EXISTS (SELECT 1 FROM marked AS m WHERE m.size < m.off) THEN 'recycled'
                ELSE '' END AS fallback
    FROM tail AS t
    CROSS JOIN params AS p
    CROSS JOIN LATERAL (SELECT greatest(pg_catalog.octet_length(t.body) - " + ResumeOverlapBytesLiteral + @", 0) AS cut) AS c
    CROSS JOIN LATERAL (SELECT pg_catalog.position(pg_catalog.substring(
               pg_catalog.convert_to(t.body, pg_catalog.current_setting('server_encoding')), c.cut + 1), '\x0a'::bytea) AS nl) AS s
    WHERE t.part = 2
)";

    /// <summary>
    /// The binary-route twin of <see cref="TailJsonCteSql"/> (#4053), sent only once
    /// <see cref="PgReadBinaryFileCapability.IsGrantedAsync"/> finds the grant.
    /// </summary>
    public const string TailJsonCteBinarySql = @"
WITH params AS (
    SELECT CAST(@log_resume_file AS text) AS file,
           CAST(@log_resume_offset AS bigint) AS off
),
listing AS MATERIALIZED (
    SELECT name, size, modification
    FROM pg_catalog.pg_ls_logdir()
    WHERE pg_catalog.current_setting('logging_collector') = 'on'
      AND name ~* '\.json$'
      AND 'jsonlog' = ANY (pg_catalog.string_to_array(pg_catalog.lower(pg_catalog.replace(pg_catalog.current_setting('log_destination'), ' ', '')), ','))
),
cur AS MATERIALIZED (
    SELECT pg_catalog.regexp_replace(CASE WHEN pg_catalog.current_setting('logging_collector') = 'on'
                                     THEN pg_catalog.pg_current_logfile('jsonlog') END, '^.*[/\\]', '') AS name
),
newest AS (
    SELECT name, size, modification
    FROM listing
    ORDER BY (name IS NOT DISTINCT FROM (SELECT c.name FROM cur AS c)) DESC, modification DESC, name DESC
    LIMIT 1
),
marked AS (
    SELECT l.name, l.size, l.modification, p.off
    FROM listing AS l
    JOIN params AS p ON l.name = p.file
),
ranges AS (
    SELECT 1 AS part, m.name,
           CASE WHEN m.size - m.off > " + TailBytesLiteral + @" THEN m.size - " + TailBytesLiteral + @" ELSE m.off END AS read_from,
           greatest(m.size - " + TailBytesLiteral + @" - m.off, 0) AS skipped_bytes
    FROM marked AS m
    JOIN newest AS nw ON m.name <> nw.name
    WHERE m.size >= m.off
    UNION ALL
    SELECT 2, nw.name,
           CASE WHEN m.name = nw.name AND nw.size >= m.off THEN greatest(m.off, nw.size - " + TailBytesLiteral + @")
                ELSE greatest(nw.size - " + TailBytesLiteral + @", 0) END,
           CASE WHEN m.name = nw.name AND nw.size >= m.off THEN greatest(nw.size - " + TailBytesLiteral + @" - m.off, 0)
                WHEN m.size >= m.off THEN greatest(nw.size - " + TailBytesLiteral + @", 0)
                ELSE 0 END
    FROM newest AS nw
    LEFT JOIN marked AS m ON true
),
tail AS (
    SELECT n.part, n.name, n.read_from, n.skipped_bytes,
           pg_catalog.pg_read_binary_file(
               pg_catalog.current_setting('log_directory') || '/' || n.name,
               n.read_from,
               " + TailBytesLiteral + @") AS body
    FROM ranges AS n
),
resume AS (
    SELECT t.name,
           CASE WHEN c.cut = 0 OR s.nl = 0 THEN t.read_from ELSE t.read_from + c.cut + s.nl END AS next_offset,
           (SELECT pg_catalog.count(*) FROM listing AS l, marked AS m
             WHERE m.name <> t.name AND l.name <> m.name AND l.name <> t.name
               AND l.modification >= m.modification) AS skipped_files,
           (SELECT pg_catalog.sum(x.skipped_bytes) FROM tail AS x) AS skipped_bytes,
           CASE WHEN p.file IS NULL THEN ''
                WHEN NOT EXISTS (SELECT 1 FROM marked) THEN 'missing'
                WHEN EXISTS (SELECT 1 FROM marked AS m WHERE m.size < m.off) THEN 'recycled'
                ELSE '' END AS fallback
    FROM tail AS t
    CROSS JOIN params AS p
    CROSS JOIN LATERAL (SELECT greatest(pg_catalog.octet_length(t.body) - " + ResumeOverlapBytesLiteral + @", 0) AS cut) AS c
    CROSS JOIN LATERAL (SELECT pg_catalog.position(pg_catalog.substring(t.body, c.cut + 1), '\x0a'::bytea) AS nl) AS s
    WHERE t.part = 2
)";

    /// <summary>
    /// The predicate the marker arm carries: true when the gate above refused to list. Each consumer appends
    /// <c>UNION ALL SELECT &lt;marker in its own columns&gt; WHERE</c> + this, because the marker row must match the
    /// consumer's column list.
    /// </summary>
    public const string LoggingCollectorOffMarkerSql =
        "pg_catalog.current_setting('logging_collector') <> 'on'";

    /// <summary>
    /// The predicate the second marker arm carries (#3997): <c>logging_collector</c> is on (so
    /// <see cref="LoggingCollectorOffMarkerSql"/> is false) and <c>newest</c> came back empty.
    /// <para>The setting decides, not the directory (#4019). <c>newest</c> is empty whenever <c>log_destination</c> lacks
    /// <c>stderr</c>, because <see cref="TailCteSql"/> checks the setting first. A directory cannot answer it: the
    /// syslogger writes one small "ending log output to stderr" file when stderr is not a destination, and a target that
    /// once had stderr keeps its old <c>.log</c> files. The file text is also translated under a non-English
    /// <c>lc_messages</c>.</para>
    /// <para>It references <c>newest</c> instead of listing the directory again, so an expensive <c>pg_ls_logdir()</c> runs
    /// once and both markers read the same listing. Each consumer appends it as for the marker above.</para>
    /// </summary>
    public const string NoStderrLogFileMarkerSql =
        "pg_catalog.current_setting('logging_collector') = 'on' AND NOT EXISTS (SELECT 1 FROM newest)";

    /// <summary>
    /// The target's own <c>log_timezone</c>, selected beside the text (#4046) so the setting and the tail are one read.
    /// When it renders UTC (<see cref="PgDeadlockLogParser.IsUtcLogTimezoneSetting"/>), a line stamped in another zone is
    /// not the server's own, and the reader skips and counts it instead of refusing the target. The marker arms carry NULL,
    /// which keeps the refusal. Plan capture reads no zone and does not select it.
    /// </summary>
    public const string LogTimezoneSql = "pg_catalog.current_setting('log_timezone')";

    /// <summary>
    /// Whether the current row's <see cref="LogTimezoneSql"/> column, at <paramref name="ordinal"/>, renders UTC
    /// (#4046). False for a NULL (a marker row) and for a reader without the column, which keeps today's refusal.
    /// </summary>
    public static bool LogTimezoneIsUtc(DbDataReader reader, int ordinal)
    {
        ArgumentNullException.ThrowIfNull(reader);
        return reader.FieldCount > ordinal
            && !reader.IsDBNull(ordinal)
            && PgDeadlockLogParser.IsUtcLogTimezoneSetting(reader.GetString(ordinal));
    }

    /// <summary>
    /// The current row's <see cref="LogTimezoneSql"/> column at <paramref name="ordinal"/> as written, or null for a
    /// marker row, a NULL, or a reader without the column (#6866).
    /// </summary>
    public static string? LogTimezoneSetting(DbDataReader reader, int ordinal)
    {
        ArgumentNullException.ThrowIfNull(reader);
        return reader.FieldCount > ordinal && !reader.IsDBNull(ordinal) ? reader.GetString(ordinal) : null;
    }

    /// <summary>
    /// The target's own <c>log_line_prefix</c>, selected beside the tail body (#4501). A consumer passes it to
    /// <see cref="PgLogEntryAssembler.ForgeryCheckFor"/> so the forgery rule uses the prefix's own separator. The
    /// <c>true</c> argument to <c>current_setting</c> makes a missing setting return NULL instead of raising.
    /// </summary>
    public const string LogLinePrefixSql = "pg_catalog.current_setting('log_line_prefix', true)";

    /// <summary>
    /// The current row's <see cref="LogLinePrefixSql"/> column at <paramref name="ordinal"/>, or null for a marker row,
    /// an unset setting, or a reader without the column. <see cref="PgLogEntryAssembler.ForgeryCheckFor"/> treats null as
    /// "not collected" and falls back to the rule with no separator check.
    /// </summary>
    public static string? LogLinePrefix(DbDataReader reader, int ordinal)
    {
        ArgumentNullException.ThrowIfNull(reader);
        return reader.FieldCount > ordinal && !reader.IsDBNull(ordinal)
            ? reader.GetString(ordinal)
            : null;
    }

    /// <summary>
    /// The count a consumer records on its collection-log row when a read skipped lines as not the server's own
    /// (#4046, <see cref="PgLogEntryAssembler.Assemble(string?, bool, out int)"/>).
    /// </summary>
    public const string ForeignZoneLinesMeasurement = "foreign_zone_lines_skipped";

    /// <summary>
    /// The sentence the Darling runner puts beside <see cref="ForeignZoneLinesMeasurement"/> on the row (#4046): a
    /// count label cannot name the setting or the issue, and an operator who finds the count needs both.
    /// </summary>
    public const string ForeignZoneLinesNote =
        "Skipped log lines whose time this target's log_timezone did not write. With a UTC setting that is a line "
        + "stamped in another zone. With a named local zone it is a line whose text no instant in that zone renders "
        + "back as, or two instants do. A client can forge one with a failed login, since %u and %d in "
        + "log_line_prefix echo its role and database names unescaped, and lines from before a log_timezone change "
        + "look the same. The read went on without them (#4046, #6866)";

    /// <summary>
    /// Records the lines a read skipped as not the server's own (#4046) on this run's collection-log row. Nothing
    /// for zero, so an ordinary run's row stays as it was.
    /// </summary>
    public static void MeasureForeignZoneLines(CollectorContext context, int foreignZoneLines)
    {
        ArgumentNullException.ThrowIfNull(context);

        if (foreignZoneLines > 0)
        {
            context.Measure(ForeignZoneLinesMeasurement, foreignZoneLines);
        }
    }
}
