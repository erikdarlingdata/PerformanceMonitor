/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Text.RegularExpressions;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The client address a log line carries (#12817): csvlog's <c>connection_from</c>, jsonlog's <c>remote_host</c>, a stderr prefix's
/// <c>%h</c> or <c>%r</c>, or a "connection received" message. Never guessed from other text, never with the port: null when the line
/// does not carry it or its place in the prefix is not clear.
/// </summary>
public static class PgLogClientAddress
{
    /// <summary>The prefix read twice: free text as short as possible, and, where the prefix has any, as long as possible.</summary>
    public sealed record PrefixReader(Regex Shortest, Regex? Longest);

    public const string Local = "[local]";

    private const string HostCharacters = "0-9A-Za-z._:%-";

    private static readonly Regex s_hostPort = new(@"^(?<host>.+):\d+$", RegexOptions.Compiled | RegexOptions.CultureInvariant);

    private static readonly Regex s_connectionReceived = new(
        @"^connection received: host=(?<host>\[local\]|[" + HostCharacters + @"]+)(?: port=\d+)?$",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>csvlog's <c>connection_from</c>: <c>host:port</c> with an IPv6 host unbracketed, or <c>[local]</c>.</summary>
    public static string? FromConnectionFrom(string? field)
    {
        if (string.IsNullOrEmpty(field))
        {
            return null;
        }

        var match = s_hostPort.Match(field);
        return match.Success ? match.Groups["host"].Value : field;
    }

    public static string? FromMessage(string? message)
    {
        if (message is null)
        {
            return null;
        }

        var match = s_connectionReceived.Match(message);
        return match.Success ? match.Groups["host"].Value : null;
    }

    /// <summary>
    /// The pattern that reads <c>%h</c> or <c>%r</c> out of a line's prefix, built from <c>log_line_prefix</c>. Null when the setting
    /// is not known, holds neither, holds an escape this does not know, or puts nothing fixed after the address.
    /// </summary>
    public static PrefixReader? PrefixPattern(string? logLinePrefix)
    {
        if (string.IsNullOrEmpty(logLinePrefix))
        {
            return null;
        }

        var tokens = Regex.Matches(logLinePrefix, @"%(?<pad>-?\d*)(?<escape>.)|(?<literal>[^%]+)", RegexOptions.CultureInvariant)
            .Cast<Match>()
            .ToList();
        var pattern = new StringBuilder("^");
        var captured = false;
        var optional = false;

        for (var i = 0; i < tokens.Count; i++)
        {
            var token = tokens[i];

            if (token.Groups["literal"].Success)
            {
                pattern.Append(Regex.Escape(token.Value));
                continue;
            }

            var escape = token.Groups["escape"].Value;
            var padded = token.Groups["pad"].Length > 0;

            if (escape == "q")
            {
                /* A background process writes nothing from here on. */
                if (!optional)
                {
                    pattern.Append("(?:");
                    optional = true;
                }

                continue;
            }

            if (padded)
            {
                pattern.Append(" *");
            }

            if (!captured && escape is "h" or "r")
            {
                var next = i + 1 < tokens.Count ? tokens[i + 1] : null;

                /* %r ends itself with "(port)". %h needs fixed text after it, or the end of the prefix. */
                if (escape == "r")
                {
                    pattern.Append(@"(?:(?<client>\[local\])|(?<client>[" + HostCharacters + @"]+)\(\d+\))?");
                }
                else
                {
                    if (next is not null && !next.Groups["literal"].Success)
                    {
                        return null;
                    }

                    /* A literal that starts with an address character (':' above all) could also be inside the address. */
                    if (next is not null && Regex.IsMatch(next.Value[..1], "[" + HostCharacters + "]"))
                    {
                        return null;
                    }

                    pattern.Append(@"(?:(?<client>\[local\])|(?<client>[" + HostCharacters + "]+))?");
                }

                captured = true;
            }
            else if (Value(escape) is { } value)
            {
                pattern.Append(value);
            }
            else
            {
                return null;
            }

            if (padded)
            {
                pattern.Append(" *");
            }
        }

        if (!captured)
        {
            return null;
        }

        if (optional)
        {
            pattern.Append(")?");
        }

        var shortest = pattern + " *$";

        /* A literal "." or "*" is escaped, so ".*?" in the pattern is only ever a free-text escape. */
        return new PrefixReader(
            Build(shortest),
            shortest.Contains(".*?", StringComparison.Ordinal) ? Build(shortest.Replace(".*?", ".*", StringComparison.Ordinal)) : null);
    }

    private static Regex Build(string pattern) => new(pattern, RegexOptions.CultureInvariant, TimeSpan.FromMilliseconds(100));

    private static string? Value(string escape) => escape switch
    {
        "a" or "u" or "d" or "i" or "b" or "Q" or "L" => ".*?",
        "t" or "s" => @"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d [^ :\[\]]+",
        "m" => @"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d+ [^ :\[\]]+",
        "n" => @"\d+\.\d+",
        "p" or "l" or "x" => @"\d+",
        "P" => @"\d*",
        "c" => @"[0-9a-f]+\.[0-9a-f]+",
        "v" => @"(?:-?\d+/\d+)?",
        "e" => "[0-9A-Z]{5}",
        "h" => @"(?:\[local\]|[" + HostCharacters + "]*)",
        "r" => @"(?:\[local\]|[" + HostCharacters + @"]*(?:\(\d+\))?)",
        "%" => "%",
        _ => null,
    };

    /// <summary>
    /// The address in one line's prefix (the text ahead of its label), or null. A user or application name is the client's own text
    /// and can spell out an address on both sides of the real one. The two readings find the first and the last place where the
    /// address can stand, so only one shared place is certain. The same text in two places is not.
    /// </summary>
    public static string? FromPrefix(PrefixReader reader, string textBeforeLabel)
    {
        var first = Read(reader.Shortest, textBeforeLabel);
        return first is not null && (reader.Longest is null || first.Index == Read(reader.Longest, textBeforeLabel)?.Index) ? first.Value : null;
    }

    private static Group? Read(Regex pattern, string textBeforeLabel)
    {
        try
        {
            var client = pattern.Match(textBeforeLabel).Groups["client"];
            return client.Success ? client : null;
        }
        catch (RegexMatchTimeoutException)
        {
            return null;
        }
    }
}
