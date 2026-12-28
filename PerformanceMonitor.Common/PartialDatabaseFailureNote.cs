/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;

namespace PerformanceMonitor.Common;

/// <summary>
/// The collection-log note for a per-database cycle where SOME databases failed (#2623), and the reader that turns it back into
/// counts (#4748).
/// <para>The writer (<c>EnumeratedCollectorDriver.BuildPartialFailureNote</c>) and <see cref="TryParse"/> share the words. The
/// cycle still records SUCCESS, so the note is the only record of the loss, and
/// <see cref="CollectorHealthClassifier.Classify"/> bands on it.</para>
/// </summary>
public static class PartialDatabaseFailureNote
{
    /// <summary>The words that follow the counts, without the separating space. The reader searches for them, so the writer and
    /// reader must agree on them. Public so the SQL health reads that pick the note out of the collection log build their
    /// <c>LIKE</c> pattern from it: those are <c>const</c> strings that interpolate it.</summary>
    public const string Marker = "database(s) failed and were skipped";

    private const string OfSeparator = " of ";

    /// <summary>
    /// The composite format of the note. <c>{0}</c> = how many databases failed, <c>{1}</c> = how many were
    /// attempted, <c>{2}</c> = up to a few of the failed names, <c>{3}</c> = the first error's message.
    /// </summary>
    public const string Format =
        "{0} of {1} " + Marker + " ({2}) - any rows this cycle are from the "
        + "survivors ONLY, so a low or zero row count here is not evidence the server is quiet; "
        + "first error: {3}";

    /// <summary>
    /// Reads the failed and attempted database counts out of a collection-log note. The note may be one part of a longer text
    /// (a probe-failure or measurement note), so the sentence is searched for. Returns false, with both counts zero, for a
    /// null or blank note or one without the sentence.
    /// </summary>
    public static bool TryParse(string? note, out int failed, out int total)
    {
        failed = 0;
        total = 0;

        if (string.IsNullOrEmpty(note))
        {
            return false;
        }

        var at = note.IndexOf(Marker, StringComparison.Ordinal);
        while (at >= 0)
        {
            /* The counts end at the single space in front of the words: "<failed> of <total> " + Marker. */
            if (at > 0 && note[at - 1] == ' ' && TryReadCountsBefore(note, at - 1, out failed, out total))
            {
                return true;
            }

            at = note.IndexOf(Marker, at + Marker.Length, StringComparison.Ordinal);
        }

        failed = 0;
        total = 0;
        return false;
    }

    /// <summary>
    /// #13437: the failed databases a collection-log note names, empty when it has no such sentence. The writer names a few and then says
    /// "and N more", and those stay unknown here.
    /// </summary>
    public static IReadOnlyList<string> NamedDatabases(string? note) => NamesIn(note).Where(name => !IsRest(name)).ToList();

    /// <summary>#13932: true when the note says "and N more", so a database it does not name can still have failed.</summary>
    public static bool LeavesOutNames(string? note) => NamesIn(note).Any(IsRest);

    private static bool IsRest(string name) => name.StartsWith("and ", StringComparison.Ordinal) && name.EndsWith(" more", StringComparison.Ordinal);

    private static string[] NamesIn(string? note)
    {
        const string open = Marker + " (";
        if (!TryParse(note, out _, out _))
        {
            return [];
        }

        var from = note!.IndexOf(open, StringComparison.Ordinal) + open.Length;
        var to = note.IndexOf(NamesEnd, StringComparison.Ordinal);
        return from < open.Length || to < from
            ? []
            : note[from..to].Split(", ");
    }

    /// <summary>#13437: SQL, for PostgreSQL and DuckDB, that is true when the note in <c>error_message</c> does not name the database
    /// <paramref name="name"/>, an SQL expression. The same names as <see cref="NamedDatabases"/> reads.</summary>
    public static string DoesNotNameSql(string name) =>
        $"strpos(', ' || {NamesSql("error_message")} || ', ', ', ' || {name} || ', ') = 0";

    /// <summary>SQL, for PostgreSQL and DuckDB, that is true when the run surely read the database <paramref name="name"/> (#13932): the note
    /// does not name it, and has no "and N more" that can hide it.</summary>
    public static string SurelyReadSql(string name) =>
        $"{DoesNotNameSql(name)} AND {NamesSql("error_message")} NOT LIKE '%, and % more'";

    /// <summary>SQL, for PostgreSQL and DuckDB, for the list of names in the note <paramref name="note"/>, separated by a comma and a space. Empty when it has none.</summary>
    public static string NamesSql(string note) => $"split_part(split_part(COALESCE({note}, ''), '{Marker} (', 2), '{NamesEnd}', 1)";

    /// <summary>#13927: SQL, for PostgreSQL and DuckDB, that is true when the note in <c>error_message</c> names every database that failed, so
    /// <see cref="DoesNotNameSql"/> can be trusted.</summary>
    public static readonly string NamesAllSql = $"{NamesSql("error_message")} NOT LIKE '%, and % more'";

    private const string NamesEnd = ") - any rows this cycle";

    /// <summary>Reads "&lt;failed&gt; of &lt;total&gt;" ending at <paramref name="end"/> (the index of the space
    /// in front of the marker).</summary>
    private static bool TryReadCountsBefore(string note, int end, out int failed, out int total)
    {
        failed = 0;
        total = 0;

        var totalStart = DigitsStartBefore(note, end);
        if (totalStart == end)
        {
            return false;
        }

        var ofStart = totalStart - OfSeparator.Length;
        if (ofStart < 0 || string.CompareOrdinal(note, ofStart, OfSeparator, 0, OfSeparator.Length) != 0)
        {
            return false;
        }

        var failedStart = DigitsStartBefore(note, ofStart);
        if (failedStart == ofStart)
        {
            return false;
        }

        return int.TryParse(note.AsSpan(failedStart, ofStart - failedStart), NumberStyles.None, CultureInfo.InvariantCulture, out failed)
            && int.TryParse(note.AsSpan(totalStart, end - totalStart), NumberStyles.None, CultureInfo.InvariantCulture, out total);
    }

    /// <summary>The index of the first digit of the run of ASCII digits that ends just before
    /// <paramref name="end"/>; <paramref name="end"/> itself when no digit precedes it.</summary>
    private static int DigitsStartBefore(string text, int end)
    {
        var start = end;
        while (start > 0 && char.IsAsciiDigit(text[start - 1]))
        {
            start--;
        }

        return start;
    }
}
