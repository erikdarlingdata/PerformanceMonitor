/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Globalization;

namespace PerformanceMonitor.Common;

/// <summary>
/// A count with its noun, the way a person says it: "1 event", "3 events", "12 recommendations", "2,000 runs". A label that counts rows
/// uses this instead of the "N event(s)" form, so the same count reads the same on every tab.
/// </summary>
public static class CountText
{
    /// <summary>
    /// <paramref name="count"/> followed by <paramref name="singular"/>, with an "s" added when the count is not one. Most nouns
    /// the apps count (event, run, alert, recommendation, database) take a plain "s".
    /// </summary>
    public static string Plural(int count, string singular) => Plural(count, singular, singular + "s");

    /// <summary>
    /// <paramref name="count"/> followed by <paramref name="singular"/> when the count is one and by <paramref name="plural"/>
    /// otherwise, for a noun whose plural is not a plain "s": "1 index" and "3 indexes", "1 query" and "3 queries".
    /// </summary>
    public static string Plural(int count, string singular, string plural) =>
        count == 1 ? $"1 {singular}" : $"{count.ToString("N0", CultureInfo.InvariantCulture)} {plural}";

    /// <summary>The <see cref="Plural(int, string)"/> form for a count the store returns as a 64-bit integer.</summary>
    public static string Plural(long count, string singular) => Plural(count, singular, singular + "s");

    /// <summary>A bare count inside a sentence, with its thousands separators and no culture: 2196 is "2,196" (#8572). Every count of four
    /// digits or more that a reply or a note puts in prose goes through here or <see cref="Plural(long, string)"/>.</summary>
    public static string Grouped(long count) => count.ToString("N0", CultureInfo.InvariantCulture);

    /// <summary>"was" for a count of one, "were" for any other count, for a sentence that says how many were read or left out (#12519).</summary>
    public static string WasOrWere(long count) => count == 1 ? "was" : "were";

    /// <summary>The <see cref="Plural(int, string, string)"/> form for a count the store returns as a 64-bit integer.</summary>
    public static string Plural(long count, string singular, string plural) =>
        count == 1 ? $"1 {singular}" : $"{count.ToString("N0", CultureInfo.InvariantCulture)} {plural}";
}
