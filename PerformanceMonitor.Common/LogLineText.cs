/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Text;

namespace PerformanceMonitor.Common;

/// <summary>
/// The one rule both products' file logs apply to a line before it is written (#4281, #4286, #9768): Darling's
/// <c>DarlingFileLoggerProvider</c> and Lite's <c>AppLogger</c> call this at their one sink. An entry's first line starts with
/// its timestamp in column 0, and every other line of that entry starts with <see cref="ContinuationIndent"/>.
/// </summary>
public static class LogLineText
{
    /// <summary>The prefix a continuation line gets after a kept line feed (#4286 review, Low 5): long enough that a
    /// continuation line can never be mistaken, at a glance or by a naive "does this line start with a timestamp" reader, for
    /// the start of a new entry.</summary>
    public const string ContinuationIndent = "    ";

    /// <summary>
    /// #4281, #4286: messages can repeat server or request text, and a CR or LF could forge a log entry, so the WHOLE line
    /// is cleaned at the one sink every log call funnels through.
    /// <para>Control characters (and U+2028, U+2029) map to '.'. LF and tab are kept, with CRLF as one LF, and each kept
    /// line feed gets <see cref="ContinuationIndent"/> so a continuation never looks like a new entry.</para>
    /// </summary>
    public static string Clean(string line)
    {
        var builder = new StringBuilder(line.Length);
        for (var i = 0; i < line.Length; i++)
        {
            var c = line[i];
            if (c == '\r' && i + 1 < line.Length && line[i + 1] == '\n')
            {
                /* CRLF is ONE line feed -- drop the CR, let the LF branch below fire on the next char. */
                continue;
            }

            if (c == '\n')
            {
                builder.Append('\n').Append(ContinuationIndent);
            }
            else if (c == '\t' || !(char.IsControl(c) || c == (char)0x2028 || c == (char)0x2029))
            {
                builder.Append(c);
            }
            else
            {
                builder.Append('.');
            }
        }

        return builder.ToString();
    }
}
