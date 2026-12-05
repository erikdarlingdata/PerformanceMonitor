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
using System.Windows;

/// <summary>
/// #10487: the key set of a loaded theme ResourceDictionary, for the Viewer's and Lite's theme key-set tests. A key reads as its string,
/// an implicit style's key as <c>{x:Type Full.Name}</c>, and any other key object as its type name and text, so two themes compare
/// key for key. Lite.Tests' LiteThemeKeySetTests carries its own copy.
/// </summary>
internal static class ThemeDictionaryKeys
{
    /// <summary>Every key <paramref name="dictionary"/> defines, its merged dictionaries' keys included.</summary>
    internal static SortedSet<string> Of(ResourceDictionary dictionary)
    {
        var keys = new SortedSet<string>(StringComparer.Ordinal);
        Collect(dictionary, keys);
        return keys;
    }

    /// <summary>The name <see cref="Of"/> gives <paramref name="key"/>.</summary>
    internal static string Name(object key) => key switch
    {
        string text => text,
        Type type => "{x:Type " + type.FullName + "}",
        _ => "{" + key.GetType().Name + " " + key + "}",
    };

    /// <summary>The keys each set has and the other lacks, one line per key, or an empty string when the sets are equal.</summary>
    internal static string Difference(string leftName, SortedSet<string> left, string rightName, SortedSet<string> right)
    {
        var onlyLeft = left.Except(right, StringComparer.Ordinal).ToList();
        var onlyRight = right.Except(left, StringComparer.Ordinal).ToList();
        if (onlyLeft.Count == 0 && onlyRight.Count == 0)
        {
            return string.Empty;
        }

        return string.Join(
            Environment.NewLine,
            onlyLeft.Select(k => $"  only in {leftName}: {k}").Concat(onlyRight.Select(k => $"  only in {rightName}: {k}")));
    }

    private static void Collect(ResourceDictionary dictionary, SortedSet<string> keys)
    {
        foreach (var key in dictionary.Keys)
        {
            keys.Add(Name(key));
        }

        foreach (var merged in dictionary.MergedDictionaries)
        {
            Collect(merged, keys);
        }
    }
}
