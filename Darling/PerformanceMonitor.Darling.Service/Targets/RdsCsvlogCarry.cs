/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// The RDS/Aurora csvlog partial-record carry (#4053 part c1), extracted from <see cref="RdsLogEventIngestor"/> so
/// <see cref="RdsDeadlockIngestor"/> reads the same <c>.csv</c> file through it (#4053 part c2). The rules (forward-only parity from offset 0,
/// trusting a file's end only at a final end, the 1 MiB bound, the RDS truncation-notice downgrade) face untrusted field content. A read that follows the
/// file-start read starts with an unknown record start (#12335).
/// </summary>
internal static class RdsCsvlogCarry
{
    /// <summary>
    /// The bound on a carried partial record (#4053): a record straddling more chars than this across a portion boundary is dropped, so one
    /// oversized record cannot grow memory without limit if the file never closes it.
    /// </summary>
    internal const int MaxCarryLength = 1_048_576;

    /// <summary>
    /// The notice AWS's <c>DownloadDBLogFilePortion</c> appends when its 1 MB portion cap cuts a line mid-write (aws/aws-sdk#20,
    /// aws/aws-cli#2268). Bytes are missing after it, so forward mode's byte-for-byte parity does not hold for the rest of the portion.
    /// </summary>
    internal const string RdsTruncationNotice = "[Your log message was truncated]";

    /// <summary>A carried partial csvlog record and what's known about resuming it (#4053 part c1, review round 1).
    /// <see cref="StartKnown"/> is true ONLY for the portion of a read requested from offset 0 of a file — never
    /// inferred from a file's end, which the multi-write race can lie about, and never for a marker read (#12335).</summary>
    internal readonly record struct CsvCarry(string Partial, bool StartKnown, string? FileName = null)
    {
        public static CsvCarry Empty => new(string.Empty, false);
    }

    /// <summary>What one csvlog portion parses to, and the carry for the next portion (#4053 part c1).</summary>
    internal readonly record struct CsvPortion(List<PgLogEntry> Entries, int RecordsDiscarded, CsvCarry Next);

    /// <summary>
    /// One csvlog portion through the parser, with the carry (#4053 part c1). A pure step, so the carry rules are testable without a store.
    /// <para>The only known start is offset 0 of a file, and a file's end is never trusted while the file can still grow. The syslogger can write one record across several
    /// writes, so a read can land at a newline still inside an open quoted field. Trusting that as a boundary inverts the parity of every later
    /// forward walk, and a resync check (kept &lt; discarded) can be gamed by a client planting look-alike lines in a quoted field. So this step
    /// treats a file's end as a record boundary only at a final end (below), and only for the leftover tail, and has no resync trigger to game.</para>
    /// <para>Forward mode (<see cref="CsvCarry.StartKnown"/>): the portion from offset 0 is parsed with
    /// <see cref="PgServerLogCsvParser.CsvBodyEdges.StartsOnRecordBoundary"/> only, whether or not more data is pending. The text after the last
    /// true boundary is carried, except at a final end (below), so a half-written record waits for its completion. The next carry's start is unknown, because a marker
    /// read does not start where the previous read ended (#12335).</para>
    /// <para>Unknown-start mode (first contact via the tail read, and every marker read): parsed with
    /// <see cref="PgServerLogCsvParser.CsvBodyEdges.None"/>, or <c>EndsOnRecordBoundary</c> when no more data is pending and the body ends in
    /// <c>'\n'</c>, and at a final end for the leftover tail only (below). The next carry's start stays unknown until the next file (see
    /// <see cref="RdsLogSource.LogChunk.StartsAtFileStart"/>).</para>
    /// <para>A read that reaches the end of a file the server has rotated away from (<paramref name="fileEndIsFinal"/>, nothing more pending)
    /// has a final end, because nothing is written to that file again. The text is parsed as it is mid-file first. Only the leftover tail is then tried with a
    /// terminator added (#12520), and it is read as finished when it is one whole record. Otherwise it is carried as read, and the next file's first read drops and counts it.</para>
    /// <para>In either mode a carry over <see cref="MaxCarryLength"/> is dropped, counts one discard, and <see cref="CsvCarry.Empty"/> is handed on.</para>
    /// <para>An RDS truncation notice is checked only at this text's own end, after trimming trailing '\r'/'\n', never in the middle, where a
    /// client's field content could plant the notice to force a downgrade. When found, the portion is parsed as usual first (parity is exact
    /// up to the cut), then the carry is dropped, because the missing bytes mean the next start is unknown in either mode.
    /// <see cref="CsvCarry.Empty"/> is handed on and the drop counts one discard.</para>
    /// </summary>
    internal static CsvPortion ParseCsvPortion(CsvCarry carry, string? text, bool additionalDataPending, bool fileEndIsFinal = false)
    {
        if (IsTruncatedByRds(text))
        {
            var parsed = carry.StartKnown
                ? StepForward(carry.Partial, text, endIsFinal: false)
                : StepUnknownStart(carry.Partial, text, additionalDataPending, endIsFinal: false);

            return new CsvPortion(parsed.Entries, parsed.RecordsDiscarded + 1, CsvCarry.Empty);
        }

        /* #12520: nothing is written to a file the server has rotated away from, so its end is final and a record held
           at that end can be read as finished. */
        var endIsFinal = fileEndIsFinal && !additionalDataPending;

        if (carry.StartKnown)
        {
            /* additionalDataPending is deliberately never read here: EndsOnRecordBoundary is never stated in
               forward mode, whether or not more data is pending, which is exactly what makes this immune to
               the multi-write race the round-1 review found. */
            return StepForward(carry.Partial, text, endIsFinal);
        }

        return StepUnknownStart(carry.Partial, text, additionalDataPending, endIsFinal);
    }

    /// <summary>Forward mode: parity is exact from offset 0, so only <c>StartsOnRecordBoundary</c> is ever
    /// stated — never <c>EndsOnRecordBoundary</c>. The next carry's start is unknown (#12335). At a final end
    /// (<paramref name="endIsFinal"/>) the text after the last boundary is returned as a record when it parses with a
    /// terminator added (#12520). Otherwise it is carried as read.</summary>
    private static CsvPortion StepForward(string? carriedPartial, string? text, bool endIsFinal)
    {
        var body = (carriedPartial ?? string.Empty) + (text ?? string.Empty);
        if (body.Length == 0)
        {
            return new CsvPortion(new List<PgLogEntry>(), 0, CsvCarry.Empty);
        }

        var entries = PgServerLogCsvParser.Parse(
            body, PgServerLogCsvParser.CsvBodyEdges.StartsOnRecordBoundary, out var discarded, out var consumedLength);

        var partial = body[consumedLength..];

        if (endIsFinal && partial.Length > 0 && partial.Length <= MaxCarryLength)
        {
            var finished = PgServerLogCsvParser.Parse(
                WithTerminator(partial), PgServerLogCsvParser.CsvBodyEdges.StartsOnRecordBoundary, out _, out _);

            if (finished.Count > 0)
            {
                entries.AddRange(finished);
                partial = string.Empty;
            }
        }

        if (partial.Length > MaxCarryLength)
        {
            return new CsvPortion(entries, discarded + 1, CsvCarry.Empty);
        }

        return new CsvPortion(entries, discarded, new CsvCarry(partial, false));
    }

    /// <summary>Unknown-start mode (first contact via the tail read, or any marker read): scoring decides the boundaries, and the next carry's
    /// start stays unknown until the next file gives a true offset-0 start (#4053). <c>EndsOnRecordBoundary</c> is stated only when the body ends in
    /// <c>'\n'</c>, never merely because no more data is pending. At a final end the leftover tail is read as finished when a terminator makes it one whole record (#12520).</summary>
    private static CsvPortion StepUnknownStart(string? carriedPartial, string? text, bool additionalDataPending, bool endIsFinal)
    {
        var body = (carriedPartial ?? string.Empty) + (text ?? string.Empty);
        if (body.Length == 0)
        {
            return new CsvPortion(new List<PgLogEntry>(), 0, CsvCarry.Empty);
        }

        var endsInNewline = body.Length > 0 && body[^1] == '\n';
        var edges = (!additionalDataPending && endsInNewline)
            ? PgServerLogCsvParser.CsvBodyEdges.EndsOnRecordBoundary
            : PgServerLogCsvParser.CsvBodyEdges.None;

        var entries = PgServerLogCsvParser.Parse(body, edges, out var discarded, out var consumedLength);

        if (!additionalDataPending)
        {
            /* The file's read ended here, but the start is still unknown — the carry (if any) is whatever
               follows the winning hypothesis's last mark, still guessed, still not a known start. */
            if (consumedLength == 0)
            {
                discarded = 0;
            }

            var tail = body[consumedLength..];

            /* #12520: at a final end only the leftover tail gets a terminator, and it is read as finished when it is exactly one whole record. */
            if (endIsFinal && tail.Length > 0 && tail.Length <= MaxCarryLength)
            {
                var terminated = WithTerminator(tail);
                var finished = PgServerLogCsvParser.Parse(
                    terminated, PgServerLogCsvParser.CsvBodyEdges.StartsOnRecordBoundary, out var finishedDiscarded, out var finishedLength);

                if (finished.Count == 1 && finishedDiscarded == 0 && finishedLength == terminated.Length)
                {
                    entries.AddRange(finished);
                    tail = string.Empty;
                }
            }

            if (tail.Length > MaxCarryLength)
            {
                return new CsvPortion(entries, discarded + 1, CsvCarry.Empty);
            }

            return new CsvPortion(entries, discarded, new CsvCarry(tail, false));
        }

        if (consumedLength == 0)
        {
            discarded = 0;
        }

        var partial = body[consumedLength..];
        if (partial.Length > MaxCarryLength)
        {
            return new CsvPortion(entries, discarded + 1, CsvCarry.Empty);
        }

        return new CsvPortion(entries, discarded, new CsvCarry(partial, false));
    }

    /// <summary><paramref name="body"/> with a newline after it when it has none, for a file whose end is final (#12520).</summary>
    private static string WithTerminator(string body) => body[^1] == '\n' ? body : body + "\n";

    /// <summary>Whether <paramref name="text"/> ends with the RDS truncation notice (#4053 review round 2,
    /// item 1), trailing '\r'/'\n' trimmed first. Checked only at the end — a client's own field content
    /// planting this text in the middle of a portion must not be able to force the downgrade.</summary>
    private static bool IsTruncatedByRds(string? text)
    {
        if (string.IsNullOrEmpty(text))
        {
            return false;
        }

        return text.AsSpan().TrimEnd("\r\n".AsSpan()).EndsWith(RdsTruncationNotice, StringComparison.Ordinal);
    }
}

/// <summary>
/// The per-instance csvlog carry bookkeeping every RDS csvlog reader shares (#4053 part c2), extracted from
/// <see cref="RdsLogEventIngestor.IngestAsync"/>: keyed by instance alone with the file name carried inside (a rotation to a new file name
/// resets the carry and counts one discard on commit), a read at a known file start
/// (<see cref="RdsLogSource.LogChunk.StartsAtFileStart"/>) seeds a known-start carry with nothing carried, and the carry advances only
/// alongside a genuinely advanced resume marker or a position moved to the next file, never on a replay.
/// <para>One book per ingestor, never shared, for the reason <see cref="RdsLogSource"/> is not shared between the plan, deadlock and
/// log-event ingestors: each keeps its own in-memory resume marker, consumed once per read, so a shared book would starve whichever runs second
/// in a cycle.</para>
/// </summary>
internal sealed class RdsCsvlogCarryBook
{
    /// <summary>
    /// The csvlog partial-record carry (#4053), keyed like <see cref="RdsLogSource.ResumeMarker.Key"/>'s instance half so a rotation to a new
    /// file starts fresh rather than resuming a new file's bytes as a continuation of the old tail. In memory like the resume marker:
    /// <c>DownloadDBLogFilePortion</c> is consume-once, so the carry can only be updated alongside the marker's own commit.
    /// </summary>
    private readonly Dictionary<string, RdsCsvlogCarry.CsvCarry> _carry = new(StringComparer.Ordinal);

    /// <summary>#5003: the ingestor, and so this book, is shared by every RDS target of a collector, and the targets'
    /// runs overlap. Each access to <see cref="_carry"/> takes this lock; none of them awaits while it is held.</summary>
    private readonly object _lock = new();

    private bool TryGetHeld(string key, out RdsCsvlogCarry.CsvCarry held)
    {
        lock (_lock)
        {
            return _carry.TryGetValue(key, out held);
        }
    }

    /// <summary>
    /// The carry to parse this chunk with, and the bookkeeping the commit needs: the carry key (instance half of <paramref name="resumeKey"/>,
    /// or null when it is null or empty, as for a non-RDS host or a first-ever read), whether this rotation drops an old file's carry (counted as
    /// a discard only once the commit fires), and the current file name for the carry the commit writes back.
    /// </summary>
    /// <param name="resumeKey">The chunk's <c>ResumeMarker.Key</c> ("instance|file").</param>
    /// <param name="startsAtFileStart">True when this read was requested from offset 0, the only source of a known start this route has (#12335).</param>
    public (RdsCsvlogCarry.CsvCarry Carry, string? CarryKey, int DroppedByRotation, string? CurrentFileName) CarryFor(
        string? resumeKey, bool startsAtFileStart)
    {
        var currentFileName = ResumeFileName(resumeKey);
        var carryKey = InstanceKey(resumeKey);
        var carry = RdsCsvlogCarry.CsvCarry.Empty;
        var droppedByRotation = 0;

        if (!string.IsNullOrEmpty(carryKey) && TryGetHeld(carryKey, out var held))
        {
            if (string.Equals(held.FileName, currentFileName, StringComparison.Ordinal))
            {
                /* #12335: a marker read does not start where the held read ended, so the held partial is
                   joined to it with an unknown start. */
                carry = held with { StartKnown = false };
            }
            else if (!string.IsNullOrEmpty(held.Partial))
            {
                /* #4053 review round 2 (item 4): a rotation drops the old file's unfinished record, a
                   carried partial. Count it as the one discard it is, and only once the carry update
                   below commits. */
                droppedByRotation = 1;
            }
        }

        if (startsAtFileStart)
        {
            /* #4053 review round 1 (item 2's tail): a rotation's first read of the NEW file starts at
               offset 0, so the carry gets a known start with nothing carried — the only source of a known
               start this route has. */
            carry = new RdsCsvlogCarry.CsvCarry(string.Empty, true, FileName: currentFileName);
        }

        return (carry, carryKey, droppedByRotation, currentFileName);
    }

    /// <summary>
    /// The carry update after <see cref="RdsLogSource.CommitResume"/>, called exactly once at the marker's commit and only when the marker
    /// advanced or the position moved to the next file (#12520). <c>CommitResume</c> is a no-op on an empty or null marker (a replay), and gluing
    /// this portion's carry onto itself then would apply the same bytes' tail twice, so the caller must not call this on a replay.
    /// </summary>
    /// <param name="carryKey">The key <see cref="CarryFor"/> returned for this chunk.</param>
    /// <param name="currentFileName">The file name <see cref="CarryFor"/> returned for this chunk.</param>
    /// <param name="nextCarry">The carry <see cref="RdsCsvlogCarry.ParseCsvPortion"/> handed back.</param>
    /// <param name="droppedByRotation">The rotation discard <see cref="CarryFor"/> returned for this chunk.</param>
    /// <returns>The total csvlog records discarded this cycle: the parser's own count plus the rotation discard.</returns>
    public int Commit(string? carryKey, string? currentFileName, RdsCsvlogCarry.CsvCarry nextCarry, int droppedByRotation)
    {
        if (carryKey is null)
        {
            return 0;
        }

        var nextCarryWithFile = nextCarry with { FileName = currentFileName };

        lock (_lock)
        {
            if (nextCarryWithFile.Partial.Length == 0 && !nextCarryWithFile.StartKnown)
            {
                _carry.Remove(carryKey);
            }
            else
            {
                _carry[carryKey] = nextCarryWithFile;
            }
        }

        return droppedByRotation;
    }

    /// <summary>The instance half of a <c>ResumeMarker.Key</c> ("instance|file"), or null when the key itself
    /// is null/empty — #4053 review round 1's carry key.</summary>
    internal static string? InstanceKey(string? resumeKey)
    {
        if (string.IsNullOrEmpty(resumeKey))
        {
            return null;
        }

        var separator = resumeKey.IndexOf('|');
        return separator < 0 ? resumeKey : resumeKey[..separator];
    }

    /// <summary>The file half of a <c>ResumeMarker.Key</c>, or null when the key itself is null/empty.</summary>
    internal static string? ResumeFileName(string? resumeKey)
    {
        if (string.IsNullOrEmpty(resumeKey))
        {
            return null;
        }

        var separator = resumeKey.IndexOf('|');
        return separator < 0 ? null : resumeKey[(separator + 1)..];
    }
}
