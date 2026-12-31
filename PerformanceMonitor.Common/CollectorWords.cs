/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.RegularExpressions;

namespace PerformanceMonitor.Common;

/// <summary>#12805: says a collector's code name as words on a screen, as the web page's plain-text.js does.</summary>
public static class CollectorWords
{
    /* Only a name followed by "collector" or "run": a column or setting name elsewhere in a sentence stays as written. */
    private static readonly Regex Name = new(
        "(?<![\\w.])[a-z][a-z0-9]*(?:_[a-z0-9]+)+(?=[ ](?:collector|run)(?![\\w]))", RegexOptions.CultureInvariant);

    /// <summary><paramref name="text"/> with each collector code name replaced by its words.</summary>
    public static string InWords(string text) => Name.Replace(text, match => Words(match.Value));

    private static string Words(string name)
    {
        var parts = name.Split('_').AsEnumerable();
        if (name.StartsWith("pg_", StringComparison.Ordinal))
        {
            parts = parts.Skip(1);
        }

        return string.Join(' ', parts.Select(word => word switch
        {
            "cpu" => "CPU",
            "io" => "I/O",
            "ag" => "AG",
            "os" => "OS",
            "tempdb" => "tempdb",
            _ => char.ToUpperInvariant(word[0]) + word[1..],
        }));
    }
}
