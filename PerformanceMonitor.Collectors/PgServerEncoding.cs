/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Text;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// An explicit map of PostgreSQL server encoding name (<c>current_setting('server_encoding')</c>) to a .NET encoding, for
/// the <c>pg_read_binary_file</c> route (#4062). The binary route decodes in the connected database's own encoding, or a
/// non-UTF8 database gets its non-ASCII text turned into U+FFFD.
///
/// <para>Most charsets are exact: LATIN1-4 (28591-28594), LATIN5 (28599), LATIN7 (28603), LATIN9 (28605),
/// ISO_8859_5..8 (28595-28598), WIN866/874/125x, KOI8R (20866) and KOI8U (21866). The EUC entries are approximate and
/// none throws: <c>EUC_CN</c> to 936 is GBK, a superset of GB2312 (an unmapped lead byte can pair with an ASCII byte in
/// 0x40-0x7E and swallow it), <c>EUC_JP</c> to 51932 does not decode 3-byte JIS X 0212 sequences, and <c>EUC_KR</c> to
/// 51949 goes through the same DBCS table path. An unmapped encoding (EUC_TW, EUC_JIS_2004, LATIN6, LATIN8, LATIN10,
/// MULE_INTERNAL, anything that fails to resolve on this runtime) stays on the text route. There is no UTF-8 fallback for
/// it, which would turn the text into U+FFFD silently.</para>
///
/// <para>Every <see cref="Encoding"/> handed out uses <see cref="EncoderFallback.ReplacementFallback"/> and a
/// <see cref="DecoderReplacementFallback"/> of U+FFFD (not <c>"?"</c>), so an undecodable byte becomes U+FFFD instead of
/// throwing, as <see cref="PgBinaryTailText"/> relies on for <see cref="Encoding.UTF8"/>.</para>
/// </summary>
public static class PgServerEncoding
{
    private static readonly Dictionary<string, int> s_codePages = new(StringComparer.Ordinal)
    {
        ["LATIN1"] = 28591,
        ["LATIN2"] = 28592,
        ["LATIN3"] = 28593,
        ["LATIN4"] = 28594,
        ["LATIN5"] = 28599,
        ["LATIN7"] = 28603,
        ["LATIN9"] = 28605,
        ["ISO_8859_5"] = 28595,
        ["ISO_8859_6"] = 28596,
        ["ISO_8859_7"] = 28597,
        ["ISO_8859_8"] = 28598,
        ["WIN866"] = 866,
        ["WIN874"] = 874,
        ["WIN1250"] = 1250,
        ["WIN1251"] = 1251,
        ["WIN1252"] = 1252,
        ["WIN1253"] = 1253,
        ["WIN1254"] = 1254,
        ["WIN1255"] = 1255,
        ["WIN1256"] = 1256,
        ["WIN1257"] = 1257,
        ["WIN1258"] = 1258,
        ["KOI8R"] = 20866,
        ["KOI8U"] = 21866,
        ["EUC_JP"] = 51932,
        ["EUC_CN"] = 936,
        ["EUC_KR"] = 51949,
    };

    private static readonly Dictionary<string, Encoding> s_encodings = new(StringComparer.Ordinal);

    /// <summary>
    /// Builds every mapped encoding once, so a later <see cref="TryGet"/> is a lookup and an unresolvable code page is
    /// dropped here. Registers <see cref="CodePagesEncodingProvider.Instance"/> first, because every code page above
    /// except UTF8's 65001 is available only through it.
    /// </summary>
    static PgServerEncoding()
    {
        Encoding.RegisterProvider(CodePagesEncodingProvider.Instance);

        s_encodings["UTF8"] = new UTF8Encoding(false, false);
        s_encodings["SQL_ASCII"] = new UTF8Encoding(false, false);

        foreach (var (name, codePage) in s_codePages)
        {
            try
            {
                s_encodings[name] = Encoding.GetEncoding(
                    codePage, EncoderFallback.ReplacementFallback, new DecoderReplacementFallback("\uFFFD"));
            }
            catch (NotSupportedException)
            {
                /* This runtime cannot resolve the code page: leave the name unmapped, same as an
                   encoding this type never listed. TryGet reports false and the caller stays on the
                   text route. */
            }
            catch (ArgumentException)
            {
                /* Same as above, for a code page number a target platform's ICU/NLS tables reject. */
            }
        }
    }

    /// <summary>
    /// Looks up the .NET <see cref="Encoding"/> for PostgreSQL's server encoding name <paramref name="serverEncoding"/>
    /// (upper-case, e.g. <c>"WIN1252"</c>). False for a null, unrecognized or unresolvable name, the caller's cue to stay on
    /// the text route.
    /// </summary>
    public static bool TryGet(string? serverEncoding, out Encoding encoding)
    {
        if (serverEncoding is not null && s_encodings.TryGetValue(serverEncoding, out var found))
        {
            encoding = found;
            return true;
        }

        encoding = Encoding.UTF8;
        return false;
    }
}
