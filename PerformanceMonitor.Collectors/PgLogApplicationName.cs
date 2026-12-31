/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text;
using System.Text.RegularExpressions;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The application name a stderr prefix carries as <c>%a</c> (#12817). The name is the client's own text, so it is read only where the
/// prefix can be split in exactly one way.
/// </summary>
public static class PgLogApplicationName
{
    /// <summary>The prefix read twice: every field of open length as short as possible, and as long as possible.</summary>
    public sealed record PrefixReader(Regex Shortest, Regex Longest);

    /// <summary>Null when the setting is not known, has no <c>%a</c>, or holds an escape this does not know.</summary>
    public static PrefixReader? PrefixPattern(string? logLinePrefix)
    {
        if (string.IsNullOrEmpty(logLinePrefix))
        {
            return null;
        }

        var shortest = Pattern(logLinePrefix, "?");
        return shortest is null
            ? null
            : new PrefixReader(Build(shortest), Build(Pattern(logLinePrefix, string.Empty)!));
    }

    /// <summary>The name in one line's prefix (the text ahead of its label), or null.</summary>
    public static string? FromPrefix(PrefixReader reader, string textBeforeLabel)
    {
        ArgumentNullException.ThrowIfNull(reader);

        try
        {
            /* The two matches are the first and the last way to split the line, so equal fields mean there is no other way. */
            var first = reader.Shortest.Match(textBeforeLabel);
            var last = reader.Longest.Match(textBeforeLabel);

            if (!first.Success || !last.Success || !Fields(first).SequenceEqual(Fields(last)))
            {
                return null;
            }

            var name = first.Groups["app"].Value.Trim();
            return name.Length == 0 || name == "[unknown]" ? null : name;
        }
        catch (RegexMatchTimeoutException)
        {
            return null;
        }
    }

    private static (int, int)[] Fields(Match match) =>
        match.Groups["free"].Captures.Cast<Capture>().Select(c => (c.Index, c.Length)).ToArray();

    private static Regex Build(string pattern) => new(pattern, RegexOptions.CultureInvariant, TimeSpan.FromMilliseconds(100));

    private static string? Pattern(string logLinePrefix, string lazy)
    {
        var pattern = new StringBuilder("^");
        var hasName = false;
        var optional = false;

        foreach (Match token in Regex.Matches(logLinePrefix, @"%(?<pad>-?\d*)(?<escape>.)|(?<literal>[^%]+)", RegexOptions.CultureInvariant))
        {
            if (token.Groups["literal"].Success)
            {
                pattern.Append(Regex.Escape(token.Value));
                continue;
            }

            var escape = token.Groups["escape"].Value;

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

            if (Value(escape, lazy) is not { } value)
            {
                return null;
            }

            hasName |= escape == "a";
            /* Text takes its own padding in. */
            pattern.Append(token.Groups["pad"].Length > 0 && escape is not ("a" or "u" or "d" or "i" or "b" or "L")
                ? Open(" *", lazy) + value + Open(" *", lazy)
                : value);
        }

        return hasName ? pattern.Append(optional ? ")?$" : "$").ToString() : null;
    }

    private static string Open(string pattern, string lazy) => "(?<free>" + pattern + lazy + ")";

    private static string? Value(string escape, string lazy) => escape switch
    {
        "a" => "(?<app>" + Open(".*", lazy) + ")",
        "u" or "d" or "i" or "b" or "L" => Open(".*", lazy),
        "h" or "r" => Open("[^ ]*", lazy),
        "t" or "s" => @"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d " + Open(@"[^ :\[\]]+", lazy),
        "m" => @"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\." + Open(@"\d+", lazy) + " " + Open(@"[^ :\[\]]+", lazy),
        "n" => Open(@"\d+", lazy) + @"\." + Open(@"\d+", lazy),
        "p" or "l" or "x" => Open(@"\d+", lazy),
        "P" => Open(@"\d*", lazy),
        "Q" => Open(@"-?\d+", lazy),
        "c" => Open("[0-9a-f]+", lazy) + @"\." + Open("[0-9a-f]+", lazy),
        "v" => Open(@"(?:-?\d+/\d+)?", lazy),
        "e" => "[0-9A-Z]{5}",
        "%" => "%",
        _ => null,
    };
}
