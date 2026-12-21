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

/// <summary>Why a stored statement text is not sent to <c>EXPLAIN (GENERIC_PLAN)</c>, or <see cref="Run"/> when it is.</summary>
public enum PgGenericPlanVerdict
{
    /// <summary>The text passes every gate and may be explained.</summary>
    Run,

    /// <summary>The text is as long as <c>track_activity_query_size</c> allows, so PostgreSQL cut it short and it is not the whole statement.</summary>
    Truncated,

    /// <summary>The first keyword is not SELECT, INSERT, UPDATE, DELETE, MERGE or WITH: a utility statement, or text that is not a statement.</summary>
    NotExplainable,

    /// <summary>The text holds a semicolon other than a trailing one, so it could be more than one statement.</summary>
    MultipleStatements,
}

/// <summary>
/// The gate of the estimated-plan collector (#12361). The text comes from the target's own <c>pg_stat_statements</c> and is run as
/// <c>EXPLAIN (GENERIC_PLAN, FORMAT JSON) &lt;text&gt;</c>, which plans the statement without running it. Nothing here adds ANALYZE, and a text that fails the
/// gate is never sent.
/// </summary>
public static class PgGenericPlanGate
{
    /// <summary>The statement every passing text is prefixed with. No ANALYZE: that would execute the statement.</summary>
    public const string ExplainPrefix = "EXPLAIN (GENERIC_PLAN, FORMAT JSON) ";

    /// <summary>
    /// Whether <paramref name="text"/> may be explained. <paramref name="trackActivityQuerySize"/> is the target's <c>track_activity_query_size</c>
    /// in bytes. PostgreSQL keeps at most that many bytes less one for the terminator, so a text at or over <c>size - 1</c> bytes was cut short.
    /// </summary>
    public static PgGenericPlanVerdict Classify(string? text, int trackActivityQuerySize)
    {
        if (string.IsNullOrWhiteSpace(text))
        {
            return PgGenericPlanVerdict.NotExplainable;
        }

        if (Encoding.UTF8.GetByteCount(text) >= trackActivityQuerySize - 1)
        {
            return PgGenericPlanVerdict.Truncated;
        }

        var start = SkipCommentsAndWhitespace(text, 0);
        var end = start;
        while (end < text.Length && (char.IsAsciiLetter(text[end]) || text[end] == '_'))
        {
            end++;
        }

        var keyword = text.AsSpan(start, end - start);
        var allowed = keyword.Equals("SELECT", StringComparison.OrdinalIgnoreCase)
            || keyword.Equals("INSERT", StringComparison.OrdinalIgnoreCase)
            || keyword.Equals("UPDATE", StringComparison.OrdinalIgnoreCase)
            || keyword.Equals("DELETE", StringComparison.OrdinalIgnoreCase)
            || keyword.Equals("MERGE", StringComparison.OrdinalIgnoreCase)
            || keyword.Equals("WITH", StringComparison.OrdinalIgnoreCase);
        if (!allowed)
        {
            return PgGenericPlanVerdict.NotExplainable;
        }

        var body = text.AsSpan().TrimEnd();
        while (body.Length > 0 && body[^1] == ';')
        {
            body = body[..^1].TrimEnd();
        }

        return body.IndexOf(';') >= 0 ? PgGenericPlanVerdict.MultipleStatements : PgGenericPlanVerdict.Run;
    }

    /// <summary>The index of the first character that is not whitespace and not inside a leading <c>--</c> or (nested) <c>/* */</c> comment.</summary>
    private static int SkipCommentsAndWhitespace(string text, int index)
    {
        while (index < text.Length)
        {
            if (char.IsWhiteSpace(text[index]))
            {
                index++;
            }
            else if (text[index] == '-' && index + 1 < text.Length && text[index + 1] == '-')
            {
                while (index < text.Length && text[index] != '\n')
                {
                    index++;
                }
            }
            else if (text[index] == '/' && index + 1 < text.Length && text[index + 1] == '*')
            {
                var depth = 1;
                index += 2;
                while (index < text.Length && depth > 0)
                {
                    if (text[index] == '/' && index + 1 < text.Length && text[index + 1] == '*')
                    {
                        depth++;
                        index += 2;
                    }
                    else if (text[index] == '*' && index + 1 < text.Length && text[index + 1] == '/')
                    {
                        depth--;
                        index += 2;
                    }
                    else
                    {
                        index++;
                    }
                }
            }
            else
            {
                break;
            }
        }

        return index;
    }

    /// <summary>The command a passing text is run as.</summary>
    public static string ExplainCommand(string text) => ExplainPrefix + text;
}
