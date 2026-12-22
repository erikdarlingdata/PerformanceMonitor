/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Parses <c>csvlog</c>-format PostgreSQL server log text into <see cref="PgLogEntry"/> records (#4053).
///
/// <para>Under <c>stderr</c> format a failed login's role or database name lands in the log unescaped
/// (<see cref="PgLogEntryAssembler"/> reads it off a regex prefix), so a planted newline forges a whole extra log line.
/// Under <c>csvlog</c> every field is RFC 4180 quoted, so a planted newline stays inside its field. This is the csvlog
/// twin of <see cref="PgLogEntryAssembler.Assemble(string?)"/>, with the same target shape and
/// <see cref="PgLogEntry.OccurredAtUtc"/> rule.</para>
///
/// <para>PostgreSQL 14 through 18 write 26 columns per record, and PostgreSQL 13 writes the first 24, since
/// <c>leader_pid</c> and <c>query_id</c> arrived in 14 (#4709). A record with 24 or 26 fields is admitted and any other
/// count is rejected and counted in <see cref="Parse"/>'s <c>recordsDiscarded</c>. The two missing fields are absent on
/// a 24-field record, never shifted: the highest index an entry reads is 21 (<c>location</c>), and
/// <see cref="PgLogEntry.QueryIdText"/> (index 25) is null there.</para>
///
/// <para>The tail starts mid-file, so record boundaries are found from the end. A window that starts inside a quoted
/// field inverts every quote after it, so forward reading cannot recover parity. The body's end is a record boundary (the
/// syslogger writes whole records), so parity is anchored there and walked backward. A newline outside quotes is a true
/// boundary and no text inside a quoted field can fake one. When the walk reaches offset 0 outside quotes, offset 0 is a
/// boundary too (a file under the tail size is read from its first byte) and the first segment is shape-checked. Inside
/// quotes, the head is a fragment and is excluded.</para>
///
/// <para>When the caller cannot state <see cref="CsvBodyEdges.EndsOnRecordBoundary"/>, the text after the last newline is
/// a partial record of unknown quote state. A single backward pass tags every newline by the parity of the quote count
/// after it, giving H_even (the body ends outside quotes) and H_odd (inside one). Each is scored once by the text its
/// parseable records cover, the higher score wins, and a tie goes to the later last mark (#4053). A single statement
/// bigger than the tail can still straddle an edge and let inverted parity out-score the true one, so a caller that knows
/// an edge should state it through <see cref="CsvBodyEdges"/>. The partial is not emitted. Every complete record is
/// shape-checked: 24 or 26 fields, a parseable <c>log_time</c>, a numeric <c>process_id</c>, and a <c>session_id</c>
/// shaped <c>hex.hex</c>.</para>
/// </summary>
public static class PgServerLogCsvParser
{
    /// <summary>
    /// What the caller already knows about <c>body</c>'s two ends. A tail reader starts each read at the previous call's
    /// <c>consumedLength</c>, a true record boundary by construction, so every read after the first can state
    /// <see cref="StartsOnRecordBoundary"/>. Whether the read reached the file's current end
    /// (<see cref="EndsOnRecordBoundary"/>) is the caller's bookkeeping, since a body ending in <c>\n</c> might be raced a
    /// byte short by the syslogger's next write.
    /// </summary>
    [Flags]
    public enum CsvBodyEdges
    {
        /// <summary>Neither end is known to be a record boundary.</summary>
        None = 0,

        /// <summary>Offset 0 is a true record boundary — parity is exact from the first byte, so a forward
        /// walk never needs to score a candidate.</summary>
        StartsOnRecordBoundary = 1,

        /// <summary>The last byte of <c>body</c> is a true record boundary — the syslogger writes whole
        /// records, so the caller's own read-size bookkeeping already knows this when it read up to the
        /// file's current end.</summary>
        EndsOnRecordBoundary = 2,
    }

    /// <summary>The number of columns PostgreSQL 14 through 18 write per csvlog record, verified against
    /// live 14 and 18 containers for #4053. See the type header for the full column list.</summary>
    private const int FullColumnCount = 26;

    /// <summary>The number of columns PostgreSQL 13 writes per csvlog record (#4709): the first 24 of the
    /// full list, through <c>backend_type</c>. <c>leader_pid</c> and <c>query_id</c> arrived in 14.</summary>
    private const int Pg13ColumnCount = 24;

    /// <summary>0-based index of the <c>query_id</c> column, present only in a <see cref="FullColumnCount"/>-field
    /// record.</summary>
    private const int QueryIdIndex = 25;

    private static readonly Regex s_sessionId = new(
        @"^[0-9a-fA-F]+\.[0-9a-fA-F]+$",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>
    /// Every complete, resynced record in <paramref name="body"/>, in log order. Infers the edges:
    /// <see cref="CsvBodyEdges.EndsOnRecordBoundary"/> when <c>body</c> ends in <c>\n</c>, otherwise
    /// <see cref="CsvBodyEdges.None"/>.
    /// </summary>
    /// <param name="body">A slab of csvlog text from the tail of a <c>.csv</c> log file. May start and end mid-record.</param>
    /// <param name="recordsDiscarded">Every record dropped during resync or for a bad shape: the cut head's records up to
    /// and including the first complete one, plus any later record whose column count is neither 24 nor 26. A trailing
    /// partial record is not counted, since it was never complete enough to judge.</param>
    public static List<PgLogEntry> Parse(string body, out int recordsDiscarded)
    {
        var edges = !string.IsNullOrEmpty(body) && body[^1] == '\n'
            ? CsvBodyEdges.EndsOnRecordBoundary
            : CsvBodyEdges.None;
        return Parse(body, edges, out recordsDiscarded, out _);
    }

    /// <summary>
    /// Every complete, resynced record in <paramref name="body"/>, in log order. The caller states the edges it knows.
    /// </summary>
    /// <param name="body">A slab of csvlog text from the tail of a <c>.csv</c> log file. May start and end mid-record.</param>
    /// <param name="edges">What the caller already knows about <c>body</c>'s two ends. See <see cref="CsvBodyEdges"/>.</param>
    /// <param name="recordsDiscarded">Every record dropped during resync or for a bad shape: the cut head's records up to
    /// and including the first complete one, plus any later record whose column count is neither 24 nor 26. A trailing
    /// partial record is not counted, since it was never complete enough to judge.</param>
    /// <param name="consumedLength">The index just past the last true record boundary found. A tail reader carries
    /// <c>body[consumedLength..]</c> into its next read with <see cref="CsvBodyEdges.StartsOnRecordBoundary"/>. That is sound
    /// only when this call stated an edge (a forward walk or the fast path). Under <see cref="CsvBodyEdges.None"/> it is
    /// the winning hypothesis's last boundary, a guess, and a wrong start inverts parity for every later forward walk. Zero
    /// when no boundary was found.</param>
    public static List<PgLogEntry> Parse(string body, CsvBodyEdges edges, out int recordsDiscarded, out int consumedLength)
    {
        var entries = ParseCounted(body, edges, out var discards, out consumedLength);
        recordsDiscarded = discards.Total;
        return entries;
    }

    /// <summary>
    /// <see cref="Parse(string, CsvBodyEdges, out int, out int)"/> with the discards split by cause (#12603): a record that fails the
    /// shape check, and the head of a read that starts inside a record. The unverified branch counts every unusable segment as a shape
    /// reject. The carry-bound, truncation-notice and rotation counts are the carry's, not the parser's.
    /// </summary>
    public static List<PgLogEntry> ParseCounted(string body, CsvBodyEdges edges, out CsvDiscardCounts discards, out int consumedLength)
    {
        var entries = new List<PgLogEntry>();
        var shapeRejected = 0;
        var headFragment = 0;
        discards = default;
        consumedLength = 0;
        if (string.IsNullOrEmpty(body))
        {
            return entries;
        }

        List<int> marks;
        var verified = true;

        if (edges.HasFlag(CsvBodyEdges.StartsOnRecordBoundary))
        {
            /* The caller already knows offset 0 is a true record boundary, so parity is exact from the
               first byte: a FORWARD walk needs no scoring, because unlike an arbitrary mid-file offset
               there is nothing to invert. Every newline seen outside quotes is a true boundary; the text
               after the LAST one found is the carried partial (unknown quote state, not emitted, not
               counted) whether or not EndsOnRecordBoundary is also set — if the caller was wrong about the
               true end also being a boundary, the walk simply finds no newline there and the tail is
               treated as a partial anyway, exactly as the brief calls for. */
            marks = ComputeMarksForward(body);
        }
        else if (edges.HasFlag(CsvBodyEdges.EndsOnRecordBoundary))
        {
            /* Today's fast path: the caller says the last byte is a true record boundary (the syslogger
               writes whole records), so parity is anchored there and walked BACKWARD — a newline outside
               quotes is a true boundary, and no text inside a quoted field, planted or not, can fake one.
               No candidate scoring is needed: the end is a boundary only because the CALLER says so, not
               because this parser inferred it from the trailing byte.

               Residual risk (Low, a race): the syslogger can split one record across more than one write
               when the record is larger than stdio's buffer. A read that lands between two such writes can
               end at a newline that is actually inside a still-open quoted field — the caller's own
               bookkeeping said "end of file as of this read", which is not the same fact as "this byte
               ends a record". Nothing in this parser can detect that case from the text alone; it is named
               here because a caller for whom this matters needs to know the flag is a stated fact, not a
               guarantee this parser re-derives. */
            marks = ComputeMarks(body, body.Length - 1);
            verified = HasParseableRecord(body, marks);
        }
        else
        {
            /* Neither edge is known (#4053 review M1/M2): two-hypothesis scoring. One backward pass over
               the whole body tags every newline by the parity of the quote count strictly after it — H_even
               takes the newlines seen with an even count (the body's true end is outside quotes) and H_odd
               takes those seen with an odd count (the body's true end is inside a quoted field). Each
               hypothesis is scored ONCE by the text its parseable records cover; the higher wins, and a tie
               goes to the hypothesis whose last mark is later. This costs exactly two parses, not up to
               MaxAnchorCandidates-worth of retries, and it closes the old cap's hole: a trailing partial
               with 8 or more embedded newlines used to make every one of the old 8 trial anchors an
               inverted-parity trial, so the true parity was never even tried.

               Residual risk (#4053 review Q2): a single statement bigger than the read's own tail can
               straddle the read's start or end, and an inverted-parity hypothesis can then out-score the true one
               by sheer bulk. Scoring cannot fix that without knowing an edge — which is exactly why a
               caller that knows one should state it via <see cref="CsvBodyEdges"/> instead of leaving this
               parser to guess. */
            marks = FindBoundariesByScoring(body, out verified);
        }

        if (!verified)
        {
            /* Nothing is emitted: no record parsed under this parity, and emitting from an unconfirmed parity is how
               a planted look-alike would get out. The segments the best boundary guess found are still records this
               parse looked at and could not use, so they are counted (#4709). Before, the whole body counted as ONE
               discard however many records it held, and a server whose every record was rejected read as nearly
               quiet. At least one is still reported, because the body was not empty. */
            discards = new CsvDiscardCounts(ShapeRejected: Math.Max(1, marks.Count - 1 - CountParseableRecords(body, marks)));
            return entries;
        }

        /* The first segment of a read whose start is not stated is where the read began, so a read that began inside a record
           leaves its cut end there. A forward walk from a stated start has no such segment. */
        var headMayBeCut = !edges.HasFlag(CsvBodyEdges.StartsOnRecordBoundary);

        for (var r = 0; r + 1 < marks.Count; r++)
        {
            var start = marks[r] + 1;
            var text = body.Substring(start, marks[r + 1] - start);
            if (text.EndsWith('\r'))
            {
                text = text[..^1];
            }

            if (TryParseRecord(text, out var entry))
            {
                entries.Add(entry);
            }
            else if (r == 0 && headMayBeCut && marks[0] == -1)
            {
                headFragment++;
            }
            else
            {
                shapeRejected++;
            }
        }

        discards = new CsvDiscardCounts(ShapeRejected: shapeRejected, HeadFragment: headFragment);
        consumedLength = marks.Count > 0 ? marks[^1] + 1 : 0;
        return entries;
    }

    /// <summary>
    /// Forward walk from offset 0, used only when the caller states <see cref="CsvBodyEdges.StartsOnRecordBoundary"/>.
    /// Parity is exact, so every newline outside quotes is a true boundary and no scoring is needed. Never null: a body with
    /// no boundary yields the head sentinel alone.
    /// </summary>
    private static List<int> ComputeMarksForward(string body)
    {
        var marks = new List<int> { -1 };
        var inQuotes = false;

        for (var i = 0; i < body.Length; i++)
        {
            var c = body[i];
            if (c == '"')
            {
                inQuotes = !inQuotes;
            }
            else if (c == '\n' && !inQuotes)
            {
                marks.Add(i);
            }
        }

        return marks;
    }

    /// <summary>
    /// Two-hypothesis scoring: a single backward pass tags every newline by the parity of the quote count after it, giving
    /// H_even (the body's end is outside quotes) and H_odd (inside one). Each is scored once with
    /// <see cref="CoveredByParseableRecords"/>, the length of text its parseable records cover (#12344), and the higher
    /// wins, ties going to the later last mark. When neither scores above zero, <paramref name="verified"/> is false and the
    /// marks are good for counting what was seen, never for emitting it (#4709).
    /// </summary>
    private static List<int> FindBoundariesByScoring(string body, out bool verified)
    {
        var evenMarks = new List<int>();
        var oddMarks = new List<int>();
        var inQuotes = false;

        for (var i = body.Length - 1; i >= 0; i--)
        {
            var c = body[i];
            if (c == '"')
            {
                inQuotes = !inQuotes;
            }
            else if (c == '\n')
            {
                if (inQuotes)
                {
                    oddMarks.Add(i);
                }
                else
                {
                    evenMarks.Add(i);
                }
            }
        }

        /* Parity at offset 0 is now known exactly under H_even's own convention (the pass started with
           inQuotes = false, i.e. "the body's true end is outside quotes"). Under H_odd the two states are
           simply swapped, so exactly one hypothesis gets the -1 head mark — the same -1-at-offset-0 rule
           ComputeMarks applies for a single anchor, applied here to each hypothesis in turn. */
        if (!inQuotes)
        {
            evenMarks.Add(-1);
        }
        else
        {
            oddMarks.Add(-1);
        }

        evenMarks.Reverse();
        oddMarks.Reverse();

        var evenScore = CoveredByParseableRecords(body, evenMarks);
        var oddScore = CoveredByParseableRecords(body, oddMarks);

        verified = evenScore != 0 || oddScore != 0;

        if (evenScore != oddScore)
        {
            return evenScore > oddScore ? evenMarks : oddMarks;
        }

        var evenLast = evenMarks.Count > 0 ? evenMarks[^1] : -1;
        var oddLast = oddMarks.Count > 0 ? oddMarks[^1] : -1;
        return evenLast >= oddLast ? evenMarks : oddMarks;
    }

    /// <summary>
    /// Walks backward from <paramref name="anchor"/> (a newline assumed outside quotes) to recover every earlier boundary:
    /// a newline outside quotes is a true boundary, and no text inside a quoted field can fake one.
    /// </summary>
    private static List<int> ComputeMarks(string body, int anchor)
    {
        var marks = new List<int> { anchor };
        var inQuotes = false;
        for (var i = anchor - 1; i >= 0; i--)
        {
            var c = body[i];
            if (c == '"')
            {
                inQuotes = !inQuotes;
            }
            else if (c == '\n' && !inQuotes)
            {
                marks.Add(i);
            }
        }

        /* Parity at offset 0 is now known exactly. Outside quotes, offset 0 may be a real record start (a
           file under the tail size is read from its first byte), so it is offered as a boundary and the
           first segment is shape-checked like any other: a cut fragment fails it and is discarded. Inside
           quotes, the head is certainly a fragment and is excluded. */
        if (!inQuotes)
        {
            marks.Add(-1);
        }

        marks.Reverse();
        return marks;
    }

    /// <summary>Whether the record ending at the last mark — the one just before the anchor — parses. Used
    /// only for the already-terminated-body path, where a single anchor is the only candidate.</summary>
    private static bool HasParseableRecord(string body, List<int> marks)
    {
        if (marks.Count < 2)
        {
            return false;
        }

        var start = marks[^2] + 1;
        var last = body.Substring(start, marks[^1] - start).TrimEnd('\r');
        return TryParseRecord(last, out _);
    }

    /// <summary>How many of the records bounded by <paramref name="marks"/> parse (#4053 review M1): what <c>Parse</c>'s
    /// unverified branch subtracts from the segment count to report its discards.</summary>
    private static int CountParseableRecords(string body, List<int> marks)
    {
        var count = 0;

        for (var r = 0; r + 1 < marks.Count; r++)
        {
            var start = marks[r] + 1;
            var text = body.Substring(start, marks[r + 1] - start).TrimEnd('\r');
            if (TryParseRecord(text, out _))
            {
                count++;
            }
        }

        return count;
    }

    /// <summary>The length of text the records bounded by <paramref name="marks"/> that parse cover (#12344), each
    /// counted as its text and its closing newline, so the sum never exceeds the body's length.</summary>
    private static int CoveredByParseableRecords(string body, List<int> marks)
    {
        var covered = 0;

        for (var r = 0; r + 1 < marks.Count; r++)
        {
            var start = marks[r] + 1;
            var text = body.Substring(start, marks[r + 1] - start).TrimEnd('\r');
            if (TryParseRecord(text, out _))
            {
                covered += marks[r + 1] - marks[r];
            }
        }

        return covered;
    }


    /// <summary>
    /// Parses one raw record into fields and builds a <see cref="PgLogEntry"/> if the shape checks pass: 24 or 26 fields, a
    /// parseable <c>log_time</c>, a numeric <c>process_id</c>, and a <c>session_id</c> shaped <c>hex.hex</c>.
    /// </summary>
    private static bool TryParseRecord(string recordText, out PgLogEntry entry)
    {
        entry = default;

        var fields = SplitFields(recordText);

        if (fields.Count != FullColumnCount && fields.Count != Pg13ColumnCount)
        {
            return false;
        }

        var logTime = fields[0];

        if (!PgLogEntry.TryParseStampAndZone(logTime, out var occurredAtUtc, out var zoneText))
        {
            return false;
        }

        var pidText = fields[3];

        if (!int.TryParse(pidText, NumberStyles.Integer, CultureInfo.InvariantCulture, out var pid))
        {
            return false;
        }

        var sessionId = fields[5];

        if (!s_sessionId.IsMatch(sessionId))
        {
            return false;
        }

        var severity = fields[11];
        var sqlState = NullIfEmpty(fields[12]);
        var message = fields[13];
        var detail = NullIfEmpty(fields[14]);
        var hint = NullIfEmpty(fields[15]);
        var context = NullIfEmpty(fields[18]);
        var statement = NullIfEmpty(fields[19]);
        var userName = NullIfEmpty(fields[1]);
        var databaseName = NullIfEmpty(fields[2]);
        /* Index 21 of the 24 or 26 columns (#4058 item 2): the reporting function's own name, filled only
           under log_error_verbosity = verbose. Empty on every other verbosity, mapped to null the same
           way every other optional companion here is. */
        var location = NullIfEmpty(fields[21]);
        /* #4709: query_id is the only column read past index 23, and a PostgreSQL 13 record does not have it. Absent
           is null, so the last field of a 24-field record (backend_type) is never mistaken for it. Kept as written,
           not mapped to null when empty: a present-but-empty id is malformed, and the plan capture reader counts it. */
        var queryIdText = fields.Count > QueryIdIndex ? fields[QueryIdIndex] : null;

        entry = new PgLogEntry(
            TimestampText: logTime,
            ZoneText: zoneText,
            OccurredAtUtc: occurredAtUtc,
            Pid: pid,
            PrefixRest: string.Empty,
            Severity: severity,
            Message: message,
            Detail: detail,
            Hint: hint,
            Statement: statement,
            Context: context,
            UserName: userName,
            DatabaseName: databaseName,
            SqlState: sqlState,
            RawText: recordText,
            DetailComplete: true,
            Location: location,
            QueryIdText: queryIdText);

        return true;
    }

    private static string? NullIfEmpty(string value) => value.Length == 0 ? null : value;

    /// <summary>
    /// Splits one CSV record's text (already isolated, so no unescaped newline) into fields per RFC 4180 as PostgreSQL
    /// writes it: <c>""</c> inside a quoted field unescapes to <c>"</c>. PostgreSQL leaves a field unquoted only when it is
    /// empty or bare (a numeric pid), so an unquoted field is taken verbatim.
    /// </summary>
    private static List<string> SplitFields(string recordText)
    {
        var fields = new List<string>();
        var current = new StringBuilder();
        var length = recordText.Length;
        var i = 0;

        while (i <= length)
        {
            if (i < length && recordText[i] == '"')
            {
                /* A quoted field: PostgreSQL always quotes from the very first character of a
                   non-empty text field, so seeing a quote here starts one. */
                i++;
                current.Clear();

                while (i < length)
                {
                    var c = recordText[i];

                    if (c == '"')
                    {
                        if (i + 1 < length && recordText[i + 1] == '"')
                        {
                            current.Append('"');
                            i += 2;
                            continue;
                        }

                        i++;
                        break;
                    }

                    current.Append(c);
                    i++;
                }

                fields.Add(current.ToString());
                current.Clear();

                /* Skip to the next comma (or end); anything between a closing quote and the comma would
                   not be well-formed csvlog output, but skip it rather than losing the field boundary. */
                while (i < length && recordText[i] != ',')
                {
                    i++;
                }

                if (i < length)
                {
                    i++;
                    continue;
                }

                break;
            }

            var commaIndex = recordText.IndexOf(',', i);

            if (commaIndex < 0)
            {
                fields.Add(recordText[i..]);
                break;
            }

            fields.Add(recordText[i..commaIndex]);
            i = commaIndex + 1;
        }

        return fields;
    }
}
