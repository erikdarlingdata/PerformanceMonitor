/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The two pure decisions the store-log read (#3021) makes about BYTES, split out from <see cref="StoreLogSweep"/> so both
/// are testable without a store: where to resume in a file, and how much of a read is safe to classify.
/// </summary>
public static class StoreLogSlab
{
    /// <summary>
    /// How much of one file is read per capture. The size is only a per-capture memory bound: the marker resumes the read, and
    /// the rest is reported as <c>bytes_pending</c> for the next capture.
    /// </summary>
    public const int MaxBytesPerRead = 4 * 1024 * 1024;

    /// <summary>Where to start reading a file, and whether the ring came round underneath the marker.</summary>
    /// <param name="Offset">The byte offset to read from.</param>
    /// <param name="OffsetReset">True when the stored marker was discarded because the file shrank.</param>
    /// <param name="HasWork">False when there is nothing unread in this file.</param>
    public readonly record struct ResumePoint(long Offset, bool OffsetReset, bool HasWork);

    /// <summary>
    /// Decides where to resume in one log file. The managed store's log is a weekday ring (<c>postgresql-%a.log</c>,
    /// <c>log_truncate_on_rotation = on</c>), so a marker can point past the end of a truncated file and read nothing forever.
    /// <paramref name="storedLastSize"/> detects that by comparing sizes, which also catches a file regrown to exactly the
    /// old offset. The reset is reported (<c>collect.store_log_captures.offset_reset</c>).
    /// <para>Gap: a file that truncates and regrows past the offset while the service is down is under-read, undetectably.
    /// The sign is missing captures, which is why <c>collect.store_log_captures</c> is a table.</para>
    /// </summary>
    public static ResumePoint ResolveResume(long? storedOffset, long? storedLastSize, long currentSize)
    {
        if (currentSize < 0)
        {
            return new ResumePoint(0, false, false);
        }

        if (storedOffset is not { } offset || storedLastSize is not { } lastSize)
        {
            /* Never read. Start at the beginning; this is not a reset, it is a first read. */
            return new ResumePoint(0, false, currentSize > 0);
        }

        if (currentSize < lastSize)
        {
            return new ResumePoint(0, true, currentSize > 0);
        }

        return new ResumePoint(offset, false, currentSize > offset);
    }

    /// <summary>The text of a read that is safe to classify, and how many bytes it accounts for.</summary>
    /// <param name="Text">Complete lines only, decoded UTF-8.</param>
    /// <param name="BytesConsumed">What the marker advances by: the bytes <paramref name="Text"/> came from, but for a line
    /// longer than one read (#9314) the whole line through its newline.</param>
    /// <param name="Cut">True when the last line of <paramref name="Text"/> is only the start of a longer line (#9314).</param>
    public readonly record struct Slab(string Text, int BytesConsumed, bool Cut = false);

    /// <summary>
    /// Trims a raw read to its last complete line and decodes it, so the next read begins at a line start. The cut is on the
    /// byte <c>0x0A</c>, never a UTF-8 continuation byte, so it cannot split a character. Decoding replaces bad bytes, as a
    /// client can send any encoding and one byte must not abandon the capture. A read with no newline consumes nothing.
    /// </summary>
    public static Slab TrimToLastNewline(ReadOnlySpan<byte> bytes)
    {
        var last = bytes.LastIndexOf((byte)0x0A);
        if (last < 0)
        {
            return new Slab(string.Empty, 0);
        }

        var complete = bytes[..(last + 1)];
        return new Slab(Utf8Replacing.GetString(complete), complete.Length);
    }

    /// <summary>
    /// A finished line longer than one read (#9314): <paramref name="slab"/> is its first <see cref="MaxBytesPerRead"/> bytes
    /// and <paramref name="lineBytes"/> its whole length with the newline, which the marker advances by. The text is cut to
    /// whole UTF-8 characters. The classifier treats a sample capped at <see cref="StoreLogClassifier.MaxSampleLength"/> as
    /// cut, so a cut line is marked like every long line.
    /// </summary>
    public static Slab TrimLongLine(ReadOnlySpan<byte> slab, int lineBytes)
    {
        var whole = slab[..Utf8WholePrefixLength(slab)];
        return new Slab(Utf8Replacing.GetString(whole), lineBytes, Cut: true);
    }

    /// <summary>The length of the longest prefix of <paramref name="bytes"/> that ends on a UTF-8 character boundary:
    /// a trailing lead byte whose continuation bytes are not all there is left off.</summary>
    internal static int Utf8WholePrefixLength(ReadOnlySpan<byte> bytes)
    {
        /* A character is at most 4 bytes, so the lead byte of an unfinished one is within the last 3. */
        for (var back = 1; back <= 3 && back <= bytes.Length; back++)
        {
            var b = bytes[^back];
            if ((b & 0xC0) == 0x80)
            {
                continue;
            }

            var needed = b >= 0xF0 ? 4 : b >= 0xE0 ? 3 : b >= 0xC0 ? 2 : 1;
            return needed > back ? bytes.Length - back : bytes.Length;
        }

        return bytes.Length;
    }

    /// <summary>UTF-8 with the replacement fallback — see <see cref="TrimToLastNewline"/> for why a decode
    /// fault must not abandon a capture.</summary>
    private static readonly UTF8Encoding Utf8Replacing = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: false);
}
