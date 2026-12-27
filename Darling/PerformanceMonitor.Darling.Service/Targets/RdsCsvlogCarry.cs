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
/// never trusting a file's end, the 1 MiB bound, the RDS truncation-notice downgrade) face untrusted field content. A read that follows the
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
    /// <see cref="StartKnown"/> is true ONLY for a read from offset 0 of a file, never inferred from a file's end or a marker read (#12335).
    /// <see cref="BeginsAtCutStart"/>: no record found since a read with an unknown start. It only picks a rotation's cause (#12520).</summary>
    internal readonly record struct CsvCarry(string Partial, bool StartKnown, string? FileName = null, bool BeginsAtCutStart = false)
    {
        public static CsvCarry Empty => new(string.Empty, false);
    }

    /// <summary>What one csvlog portion parses to, and the carry for the next portion (#4053 part c1). <see cref="Discards"/> counts what
    /// the portion dropped by cause (#12603), and <see cref="RecordsDiscarded"/> is their total.</summary>
    internal readonly record struct CsvPortion(List<PgLogEntry> Entries, CsvDiscardCounts Discards, CsvCarry Next)
    {
        public int RecordsDiscarded => Discards.Total;
    }

    /// <summary>
    /// One csvlog portion through the parser, with the carry (#4053). Pure.
    /// <para>The only known record start is offset 0 of a file and a file's end is never trusted: one record can span
    /// several writes, and a newline inside an open quoted field would invert quote parity. There is no resync trigger,
    /// because a client could game it with look-alike lines in a quoted field.</para>
    /// <para>With <see cref="CsvCarry.StartKnown"/>, text after the last true boundary is always carried. Otherwise the
    /// body is parsed with no edges, or an end edge only when no data is pending and it ends in <c>'\n'</c> (#12335).</para>
    /// <para>A carry over <see cref="MaxCarryLength"/> is dropped and counts one discard.</para>
    /// <para>An RDS truncation notice counts only at this text's end, never mid-text where client content could plant it.
    /// The portion is parsed first, then the carry is dropped and counted: the next start is unknown.</para>
    /// </summary>
    internal static CsvPortion ParseCsvPortion(CsvCarry carry, string? text, bool additionalDataPending)
    {
        if (IsTruncatedByRds(text))
        {
            var parsed = carry.StartKnown
                ? StepForward(carry.Partial, text)
                : StepUnknownStart(carry, text, additionalDataPending);

            return new CsvPortion(
                parsed.Entries, parsed.Discards with { TruncationNotice = parsed.Discards.TruncationNotice + 1 }, CsvCarry.Empty);
        }

        if (carry.StartKnown)
        {
            /* additionalDataPending is deliberately never read here: EndsOnRecordBoundary is never stated in
               forward mode, whether or not more data is pending, which is exactly what makes this immune to
               the multi-write race the round-1 review found. */
            return StepForward(carry.Partial, text);
        }

        return StepUnknownStart(carry, text, additionalDataPending);
    }

    /// <summary>Forward mode: parity is exact from offset 0, so only <c>StartsOnRecordBoundary</c> is ever
    /// stated — never <c>EndsOnRecordBoundary</c>. The next carry's start is unknown (#12335).</summary>
    private static CsvPortion StepForward(string? carriedPartial, string? text)
    {
        var body = (carriedPartial ?? string.Empty) + (text ?? string.Empty);
        if (body.Length == 0)
        {
            return new CsvPortion(new List<PgLogEntry>(), default, CsvCarry.Empty);
        }

        var entries = PgServerLogCsvParser.ParseCounted(
            body, PgServerLogCsvParser.CsvBodyEdges.StartsOnRecordBoundary, out var discarded, out var consumedLength);

        var partial = body[consumedLength..];

        if (partial.Length > MaxCarryLength)
        {
            return new CsvPortion(entries, discarded with { CarryOverBound = 1 }, CsvCarry.Empty);
        }

        return new CsvPortion(entries, discarded, new CsvCarry(partial, false));
    }

    /// <summary>Unknown-start mode (first contact via the tail read, or any marker read): scoring
    /// decides the boundaries, and the next carry's start is NEVER known — it stays this way until the next
    /// file gives a true offset-0 start (#4053 review round 1). <c>EndsOnRecordBoundary</c> is stated only
    /// when the body actually ends in <c>'\n'</c>, never merely because no more data is pending.</summary>
    private static CsvPortion StepUnknownStart(CsvCarry carry, string? text, bool additionalDataPending)
    {
        var body = (carry.Partial ?? string.Empty) + (text ?? string.Empty);
        if (body.Length == 0)
        {
            return new CsvPortion(new List<PgLogEntry>(), default, CsvCarry.Empty);
        }

        var endsInNewline = body.Length > 0 && body[^1] == '\n';
        var edges = (!additionalDataPending && endsInNewline)
            ? PgServerLogCsvParser.CsvBodyEdges.EndsOnRecordBoundary
            : PgServerLogCsvParser.CsvBodyEdges.None;

        var entries = PgServerLogCsvParser.ParseCounted(body, edges, out var discarded, out var consumedLength);

        /* #12520: with no record found, the held text still begins where this read, or an earlier one it grew from, began. */
        var beginsAtCutStart = consumedLength == 0 && (string.IsNullOrEmpty(carry.Partial) || carry.BeginsAtCutStart);

        if (!additionalDataPending)
        {
            /* The file's read ended here, but the start is still unknown — the carry (if any) is whatever
               follows the winning hypothesis's last mark, still guessed, still not a known start. */
            if (consumedLength == 0)
            {
                discarded = default;
            }

            var tail = body[consumedLength..];
            if (tail.Length > MaxCarryLength)
            {
                return new CsvPortion(entries, discarded with { CarryOverBound = 1 }, CsvCarry.Empty);
            }

            return new CsvPortion(entries, discarded, new CsvCarry(tail, false, BeginsAtCutStart: beginsAtCutStart));
        }

        if (consumedLength == 0)
        {
            discarded = default;
        }

        var partial = body[consumedLength..];
        if (partial.Length > MaxCarryLength)
        {
            return new CsvPortion(entries, discarded with { CarryOverBound = 1 }, CsvCarry.Empty);
        }

        return new CsvPortion(entries, discarded, new CsvCarry(partial, false, BeginsAtCutStart: beginsAtCutStart));
    }

    /// <summary>Whether <paramref name="held"/> is the end of a record that a read began inside (#12520): it begins where a read
    /// began, ends a line, and does not open with the <c>log_time</c> every record opens with.</summary>
    internal static bool IsCutRecordEnd(CsvCarry held)
    {
        if (!held.BeginsAtCutStart || held.Partial.Length == 0 || held.Partial[^1] != '\n')
        {
            return false;
        }

        var comma = held.Partial.IndexOf(',');
        return comma < 0 || !PgLogEntry.TryParseStampAndZone(held.Partial[..comma], out _, out _);
    }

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
/// The csvlog carry every RDS csvlog reader shares (#4053). Keyed by monitored server and instance, with the file name inside:
/// a new file resets the carry and counts one discard. The carry advances only when the resume marker or file position
/// does, never on a replay.
/// <para>One book per ingestor, never shared: each consumes its own resume marker once per read, so a shared book
/// would starve whichever runs second.</para>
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
    /// The carry to parse this chunk with, and what <see cref="Commit"/> needs. The key is null for a null or empty
    /// <paramref name="resumeKey"/> (non-RDS host, first read). A rotation's discard counts only when the commit fires.
    /// </summary>
    /// <param name="resumeKey">The chunk's <c>ResumeMarker.Key</c> (<see cref="RdsLogSource.PositionKey"/>).</param>
    /// <param name="startsAtFileStart">True when the read started at offset 0, the only known start (#12335).</param>
    public (RdsCsvlogCarry.CsvCarry Carry, string? CarryKey, CsvDiscardCounts DroppedByRotation, string? CurrentFileName) CarryFor(
        string? resumeKey, bool startsAtFileStart)
    {
        var currentFileName = ResumeFileName(resumeKey);
        var carryKey = InstanceKey(resumeKey);
        var carry = RdsCsvlogCarry.CsvCarry.Empty;
        var droppedByRotation = default(CsvDiscardCounts);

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
                /* #4053 review round 2 (item 4): a rotation drops the old file's held text, one discard, counted only once
                   the carry update commits. #12520: the next file is read from its first byte only after the old file was
                   read to its end, so only then is a held cut end known to be whole. */
                droppedByRotation = startsAtFileStart && RdsCsvlogCarry.IsCutRecordEnd(held)
                    ? new CsvDiscardCounts(HeadFragment: 1)
                    : new CsvDiscardCounts(RotationDrop: 1);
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
    /// Call once after <see cref="RdsLogSource.CommitResume"/>, only when the marker advanced or moved to the next file
    /// (#12520), never on a replay: that would apply the same tail twice.
    /// </summary>
    /// <param name="carryKey">The key <see cref="CarryFor"/> returned for this chunk.</param>
    /// <param name="currentFileName">The file name <see cref="CarryFor"/> returned for this chunk.</param>
    /// <param name="nextCarry">The carry <see cref="RdsCsvlogCarry.ParseCsvPortion"/> handed back.</param>
    /// <param name="droppedByRotation">The rotation discard <see cref="CarryFor"/> returned for this chunk.</param>
    /// <returns>The rotation discard to count with the portion's own, only when this commit runs (#12603).</returns>
    public CsvDiscardCounts Commit(string? carryKey, string? currentFileName, RdsCsvlogCarry.CsvCarry nextCarry, CsvDiscardCounts droppedByRotation)
    {
        if (carryKey is null)
        {
            return default;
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

    /// <summary>The instance half of a <c>ResumeMarker.Key</c> (server id and instance, before the bar), or null when the key itself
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
