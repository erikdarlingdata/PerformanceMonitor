/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Text.RegularExpressions;

namespace PerformanceMonitor.Common;

/// <summary>#12805: the one-sentence form of a long panel message, by the same rule as the web page's plain-text.js.</summary>
public static class ShortText
{
    /// <summary>A message longer than this shows only its first sentence.</summary>
    public const int PanelMax = 110;

    /* A stop ends a sentence only when a new sentence or the end follows, so a dot in a name or a version does not. */
    private static readonly Regex Sentence = new("^.*?[.!?](?=\\s+[A-Z0-9(\"]|\\s*$)", RegexOptions.Singleline | RegexOptions.CultureInvariant);

    /// <summary><paramref name="text"/> when it fits in <paramref name="max"/> characters or holds one sentence, else its first sentence.</summary>
    public static string FirstSentence(string text, int max = PanelMax)
    {
        if (text.Length <= max)
        {
            return text;
        }

        var match = Sentence.Match(text);
        return match.Success ? match.Value : text;
    }
}
