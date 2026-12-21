/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Common.QueryTags;

/// <summary>
/// Reads the query tags an application writes into the first <c>/* ... */</c> comment of a PostgreSQL statement (#12363):
/// the sqlcommenter form <c>key='value'</c> (values URL-encoded) and the marginalia form <c>key:value</c>. Pure: no I/O, and
/// it never throws on a statement it cannot read. <c>pg_stat_statements</c> strips comments, so the text reaching this
/// parser is a sampled statement, never a statement-stats row.
/// </summary>
public static class PgQueryComment
{
    /// <summary>The most pairs one statement yields. A comment with more is cut, in order, at this many.</summary>
    public const int MaxPairs = 16;

    /// <summary>The longest value kept, in characters, after URL decoding.</summary>
    public const int MaxValueLength = 200;

    private const int MaxKeyLength = 64;

    /// <summary>
    /// The pairs of the first comment block in <paramref name="text"/>, keys lowercased, in the order written. A repeated key
    /// keeps its first value. Only the first <c>/* ... */</c> block is read: a later comment is ignored. A block with no pair
    /// (a plain remark, an optimizer hint) yields none.
    /// </summary>
    public static IReadOnlyList<KeyValuePair<string, string>> Parse(string? text)
    {
        var pairs = new List<KeyValuePair<string, string>>();
        if (string.IsNullOrEmpty(text))
        {
            return pairs;
        }

        var open = text.IndexOf("/*", StringComparison.Ordinal);
        if (open < 0)
        {
            return pairs;
        }

        var close = text.IndexOf("*/", open + 2, StringComparison.Ordinal);
        if (close < 0)
        {
            return pairs;
        }

        var body = text.AsSpan(open + 2, close - open - 2);
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var part in SplitOutsideQuotes(body.ToString()))
        {
            if (pairs.Count >= MaxPairs)
            {
                break;
            }

            var cut = part.IndexOfAny(['=', ':']);
            if (cut <= 0)
            {
                continue;
            }

            var key = part[..cut].Trim().ToLowerInvariant();
            if (key.Length == 0 || key.Length > MaxKeyLength || key.Contains(' ', StringComparison.Ordinal) || !seen.Add(key))
            {
                continue;
            }

            var value = part[(cut + 1)..].Trim();
            if (value.Length >= 2 && value[0] == '\'' && value[^1] == '\'')
            {
                value = value[1..^1];
            }

            value = Decode(value);
            if (value.Length > MaxValueLength)
            {
                value = value[..MaxValueLength];
            }

            pairs.Add(new KeyValuePair<string, string>(key, value));
        }

        return pairs;
    }

    /// <summary>The value of <paramref name="key"/> (case-insensitive) in <paramref name="text"/>'s first comment, or null.</summary>
    public static string? ValueOf(string? text, string key)
    {
        foreach (var pair in Parse(text))
        {
            if (string.Equals(pair.Key, key, StringComparison.OrdinalIgnoreCase))
            {
                return pair.Value;
            }
        }

        return null;
    }

    private static string Decode(string value)
    {
        try
        {
            return Uri.UnescapeDataString(value);
        }
        catch (UriFormatException)
        {
            return value;
        }
    }

    /// <summary>Splits on commas that are not inside single quotes, so a quoted value may hold a comma.</summary>
    private static IEnumerable<string> SplitOutsideQuotes(string body)
    {
        var start = 0;
        var quoted = false;
        for (var i = 0; i < body.Length; i++)
        {
            if (body[i] == '\'')
            {
                quoted = !quoted;
            }
            else if (body[i] == ',' && !quoted)
            {
                yield return body[start..i];
                start = i + 1;
            }
        }

        yield return body[start..];
    }
}
