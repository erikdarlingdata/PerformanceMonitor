/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Turns the binary route's bytes back into text leniently (#4046 part 1c): an invalid byte a failed
/// login planted becomes U+FFFD instead of the 22021 the text route throws on it.
/// </summary>
public static class PgBinaryTailText
{
    /// <summary>
    /// Decodes a whole <c>bytea</c> tail (the log_events route, which returns the body whole) using
    /// <paramref name="encoding"/>, the connected database's own <c>server_encoding</c> mapped by
    /// <see cref="PgServerEncoding"/> (#4062). Every <see cref="Encoding"/> this route is called with already substitutes U+FFFD
    /// for an invalid byte rather than throwing, so no custom decoder is needed.
    /// </summary>
    public static string DecodeWhole(byte[] bytes, Encoding encoding)
    {
        ArgumentNullException.ThrowIfNull(bytes);
        ArgumentNullException.ThrowIfNull(encoding);
        return WithoutNul(SplitAndDecode(bytes, bytes.Length, encoding));
    }

    /// <summary>
    /// Reverses <c>encode(bytea, 'escape')</c> on text a server-side regex already matched
    /// (<see cref="PgServerLogTail.TailCteBinarySql"/>), then decodes the bytes as <see cref="DecodeWhole"/> does.
    ///
    /// <para>PostgreSQL's <c>escape</c> leaves bytes 0x01 to 0x7F literal (tab and newline too) except the backslash, which it
    /// doubles, and writes NUL and bytes from 0x80 as <c>\NNN</c>. So patterns matching literal <c>\n</c>/<c>\t</c> run
    /// unchanged, and every other character casts exactly to <see cref="byte"/>.</para>
    /// </summary>
    public static string UnescapeAndDecode(string escaped, Encoding encoding)
    {
        ArgumentNullException.ThrowIfNull(escaped);
        ArgumentNullException.ThrowIfNull(encoding);

        var bytes = new byte[escaped.Length];
        var length = 0;

        for (var i = 0; i < escaped.Length; i++)
        {
            var c = escaped[i];

            if (c == '\\' && i + 1 < escaped.Length)
            {
                if (escaped[i + 1] == '\\')
                {
                    bytes[length++] = (byte)'\\';
                    i++;
                    continue;
                }

                if (i + 3 < escaped.Length
                    && IsOctalDigit(escaped[i + 1]) && IsOctalDigit(escaped[i + 2]) && IsOctalDigit(escaped[i + 3]))
                {
                    var value = (escaped[i + 1] - '0') * 64 + (escaped[i + 2] - '0') * 8 + (escaped[i + 3] - '0');
                    bytes[length++] = (byte)value;
                    i += 3;
                    continue;
                }
            }

            /* Every character escape() emits outside the two forms above is a literal single-byte octet
               escape() left untouched — NOT only printable ASCII (32-126): verified live that bytes
               0x01-0x1F and 0x7F (control bytes, including a literal tab and newline) pass through exactly
               as printable ASCII does. Only NUL (0x00) and bytes >= 0x80 are octal-escaped; see the type
               header. One UTF-16 char, one byte, by construction either way. */
            bytes[length++] = (byte)c;
        }

        return WithoutNul(SplitAndDecode(bytes, length, encoding));
    }

    /// <summary>
    /// Some DBCS decoders (code pages 51932/936/51949) pair an unmapped lead byte with the next byte, even 0x0A or 0x22, so a
    /// planted lead byte eats a newline or quote, merging lines or inverting csvlog quote parity (#4062, #4053). So split on
    /// those raw bytes before decoding and re-emit them literally. Neither is a valid trail byte in EUC-JP, EUC-KR or GBK.
    /// </summary>
    private static string SplitAndDecode(byte[] bytes, int length, Encoding encoding)
    {
        var sb = new StringBuilder();
        var start = 0;

        for (var i = 0; i < length; i++)
        {
            var b = bytes[i];

            /* #4053 a2 review W2: the backslash too. GBK (code page 936, the decoder for EUC_CN) accepts 0x40-0x7E
               as a trail byte, so an unmapped lead byte before a backslash could eat it, and jsonlog's escaped
               quote after it would then close the string early. Every PostgreSQL server encoding's genuine
               multibyte trail bytes are 0xA1 and up, so no valid character is split. */
            if (b != (byte)'\n' && b != (byte)'"' && b != (byte)'\\')
            {
                continue;
            }

            sb.Append(encoding.GetString(bytes, start, i - start));
            sb.Append((char)b);
            start = i + 1;
        }

        sb.Append(encoding.GetString(bytes, start, length - start));

        return sb.ToString();
    }

    /// <summary>
    /// A NUL byte decodes to U+0000, which PostgreSQL refuses in a text or jsonb column: the store's INSERT would throw 22021
    /// every cycle the byte sat in the window. The text route never passed one through (pg_read_file throws 22021 first), so this
    /// route turns NUL into U+FFFD like any other byte that is not valid text.
    /// </summary>
    private static string WithoutNul(string text) => text.Contains('\0') ? text.Replace('\0', '\uFFFD') : text;

    private static bool IsOctalDigit(char c) => c is >= '0' and <= '7';
}
