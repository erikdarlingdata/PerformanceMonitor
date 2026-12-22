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
/// Maps PostgreSQL <c>server_encoding</c> to .NET for the <c>pg_read_binary_file</c> route (#4062), which otherwise turns a
/// non-UTF8 database's non-ASCII text into U+FFFD.
/// <para>The EUC entries are approximate: 936 is GBK (a superset of GB2312 whose unmapped lead byte can swallow an ASCII byte),
/// 51932 lacks JIS X 0212, and 51949 uses the DBCS path. Unmapped or unresolvable encodings stay on the text route, never
/// a UTF-8 fallback, which would silently yield U+FFFD.</para>
/// <para>Every <see cref="Encoding"/> handed out replaces bad bytes with U+FFFD instead of throwing, as
/// <see cref="PgBinaryTailText"/> relies on for <see cref="Encoding.UTF8"/>.</para>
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
