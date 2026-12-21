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

        return ParseBody(text.Substring(open + 2, close - open - 2), new List<KeyValuePair<string, string>>(), new HashSet<string>(StringComparer.Ordinal), MaxPairs);
    }

    /// <summary>
    /// The pairs of a comment body, appended to <paramref name="pairs"/> up to <paramref name="cap"/> pairs in all. A key already in
    /// <paramref name="seen"/> is skipped, so the first value of a repeated key wins across blocks.
    /// </summary>
    private static List<KeyValuePair<string, string>> ParseBody(string body, List<KeyValuePair<string, string>> pairs, HashSet<string> seen, int cap)
    {
        foreach (var part in SplitOutsideQuotes(body))
        {
            if (pairs.Count >= cap)
            {
                break;
            }

            var cut = part.IndexOfAny(['=', ':']);
            if (cut <= 0)
            {
                continue;
            }

            var key = StripNul(part[..cut]).Trim().ToLowerInvariant();
            if (key.Length == 0 || key.Length > MaxKeyLength || key.Contains(' ', StringComparison.Ordinal) || IsTraceKey(key) || !seen.Add(key))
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

    /// <summary>The most keys the session samples store for one statement.</summary>
    public const int StoredMaxPairs = 16;

    /// <summary>The longest key or value the session samples store, in characters.</summary>
    public const int StoredMaxLength = 128;

    /// <summary>
    /// The tags the session samples store for one statement (#12363), as a JSON object <c>{"key":"value",...}</c>, or null when the statement
    /// carries none. A leading comment (marginalia) and a trailing one (sqlcommenter appends at the end) are both read, the leading one first,
    /// and the first value of a repeated key wins. At most <see cref="StoredMaxPairs"/> keys, each key and value cut to
    /// <see cref="StoredMaxLength"/> characters. Only the parsed pairs leave this method: the statement text is never kept.
    /// </summary>
    public static string? TagsJson(string? text) => TagsJson(text, null);

    /// <summary>
    /// The same, for a statement the collector bounded to its first and last characters (#12363): <paramref name="head"/> holds the start,
    /// where the leading comment is read, and <paramref name="tail"/> the end, where the trailing one is read. The two are separate strings so a
    /// comment is never read across the cut. A null <paramref name="tail"/> means <paramref name="head"/> is the whole statement.
    /// </summary>
    public static string? TagsJson(string? head, string? tail)
    {
        if (string.IsNullOrEmpty(head))
        {
            return null;
        }

        var pairs = new List<KeyValuePair<string, string>>();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var open = head.IndexOf("/*", StringComparison.Ordinal);
        var firstClose = open < 0 ? -1 : head.IndexOf("*/", open + 2, StringComparison.Ordinal);
        if (firstClose >= 0)
        {
            ParseBody(head.Substring(open + 2, firstClose - open - 2), pairs, seen, StoredMaxPairs);
        }

        var trimmed = (tail ?? head).TrimEnd(' ', '\t', '\r', '\n', ';');
        if (trimmed.EndsWith("*/", StringComparison.Ordinal))
        {
            var lastClose = trimmed.Length - 2;
            var lastOpen = lastClose > 0 ? trimmed.LastIndexOf("/*", lastClose - 1, StringComparison.Ordinal) : -1;
            if (lastOpen >= 0 && (tail != null || lastOpen != open))
            {
                ParseBody(trimmed.Substring(lastOpen + 2, lastClose - lastOpen - 2), pairs, seen, StoredMaxPairs);
            }
        }

        if (pairs.Count == 0)
        {
            return null;
        }

        var bounded = new Dictionary<string, string>(pairs.Count, StringComparer.Ordinal);
        foreach (var pair in pairs)
        {
            bounded[Cut(pair.Key)] = Cut(pair.Value);
        }

        return System.Text.Json.JsonSerializer.Serialize(bounded);
    }

    private static string Cut(string value) => value.Length > StoredMaxLength ? value[..StoredMaxLength] : value;

    /// <summary>
    /// Whether a tag rule pattern matches a session's stored tags: <c>key=value</c> matches a tag whose key equals <c>key</c> and whose value matches
    /// <c>value</c> as a whole, ignoring case and with <c>*</c> as the wildcard, and a bare <c>key</c> matches any session that has the tag.
    /// </summary>
    public static bool Matches(string? pattern, IReadOnlyDictionary<string, string>? tags, out string? matched)
    {
        matched = null;
        if (string.IsNullOrWhiteSpace(pattern) || tags is null || tags.Count == 0)
        {
            return false;
        }

        var eq = pattern.IndexOf('=', StringComparison.Ordinal);
        var key = (eq < 0 ? pattern : pattern[..eq]).Trim().ToLowerInvariant();
        if (!tags.TryGetValue(key, out var value))
        {
            return false;
        }

        if (eq < 0 || QueryTagPattern.MatchesWhole(pattern[(eq + 1)..].Trim(), value))
        {
            matched = key + "=" + value;
            return true;
        }

        return false;
    }

    /// <summary>The stored tags of <paramref name="json"/> (the <see cref="TagsJson"/> shape), or null when it is null or not that shape.</summary>
    public static IReadOnlyDictionary<string, string>? FromJson(string? json)
    {
        if (string.IsNullOrEmpty(json))
        {
            return null;
        }

        try
        {
            return System.Text.Json.JsonSerializer.Deserialize<Dictionary<string, string>>(json);
        }
        catch (System.Text.Json.JsonException)
        {
            return null;
        }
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

    /// <summary>
    /// Whether <paramref name="key"/> (any case) is a W3C trace key that sqlcommenter writes into a statement comment. Its value is unique to
    /// each request, so the collector never keeps it: stored, every sample would be its own group in the tag rollup (#12363).
    /// </summary>
    public static bool IsTraceKey(string? key) =>
        string.Equals(key?.Trim(), "traceparent", StringComparison.OrdinalIgnoreCase) || string.Equals(key?.Trim(), "tracestate", StringComparison.OrdinalIgnoreCase);

    /// <summary>A decoded <c>%00</c> is U+0000, which a JSON string carries as <c>\u0000</c> and PostgreSQL jsonb refuses (22P05), failing the whole COPY batch (#12363).</summary>
    private static string StripNul(string value) => value.Contains('\0', StringComparison.Ordinal) ? value.Replace("\0", string.Empty, StringComparison.Ordinal) : value;

    private static string Decode(string value)
    {
        try
        {
            return StripNul(Uri.UnescapeDataString(value));
        }
        catch (UriFormatException)
        {
            return StripNul(value);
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
