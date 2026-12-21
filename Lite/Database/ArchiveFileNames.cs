/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.RegularExpressions;

namespace PerformanceMonitorLite.Database;

/// <summary>
/// The names of a table's archive files, anchored on the period prefix the archive writer puts before the table name (#12342).
/// An archive file is <c>{period}_{table}.parquet</c> or, for the part files compaction writes, <c>{period}_{table}_ptNNN.parquet</c>.
/// A glob of <c>*_{table}.parquet</c> also matches the files of every table whose name ENDS WITH <c>_{table}</c>
/// (<c>20261220_dag_link_database_states.parquet</c> matches <c>*_database_states.parquet</c>), so each archive view of the shorter
/// name read the longer table's rows as its own. The period is one of the five shapes the writer and the compaction use, each also with the <c>imported_</c> prefix the importer adds:
/// <c>YYYYMMDD_HHMM</c> (per cycle), <c>YYYYMMDD</c> (a day), <c>YYYYMM</c> (a month), <c>YYYY-MM</c> (the legacy month) and
/// <c>all</c> (a manual consolidation). Every reader that lists or globs a table's archive files goes through here, so the shapes live in one place.
/// </summary>
internal static class ArchiveFileNames
{
    /* The DuckDB glob of each period shape beside the regex of the same shape. DuckDB's glob has no alternation, so one glob is built per shape. */
    private static readonly (string Glob, string Pattern)[] Periods = WithImported(new (string Glob, string Pattern)[]
    {
        ("[0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9]_[0-9][0-9][0-9][0-9]", @"\d{8}_\d{4}"),
        ("[0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9]", @"\d{8}"),
        ("[0-9][0-9][0-9][0-9][0-9][0-9]", @"\d{6}"),
        ("[0-9][0-9][0-9][0-9]-[0-9][0-9]", @"\d{4}-\d{2}"),
        ("all", "all"),
    });

    /* DataImportService copies an old install's files in as imported_{name} (the prefix stays on a re-import), so each shape also has an imported_ form. */
    private static (string Glob, string Pattern)[] WithImported((string Glob, string Pattern)[] periods) =>
        periods.Concat(periods.Select(p => ("imported_" + p.Glob, "imported_" + p.Pattern))).ToArray();

    private const string PartGlob = "_pt[0-9][0-9][0-9]";

    /// <summary>The options every archive listing uses: Windows-style '?' (exactly one character) and no attribute skipping.</summary>
    internal static EnumerationOptions ListingOptions(bool ignoreInaccessible = false) => new()
    {
        MatchType = MatchType.Simple,
        MatchCasing = MatchCasing.CaseInsensitive,
        AttributesToSkip = 0,
        IgnoreInaccessible = ignoreInaccessible,
    };

    /// <summary>True when <paramref name="fileName"/> is a file of <paramref name="table"/>: the period, an underscore, the exact table name, then
    /// <c>.parquet</c>, or <c>_ptNNN.parquet</c> when <paramref name="parts"/> is not false. <paramref name="parts"/> true takes only part files,
    /// false only whole files, null both.</summary>
    internal static bool IsFileOf(string fileName, string table, bool? parts = null)
    {
        var periods = string.Join("|", Periods.Select(p => p.Pattern));
        var part = parts switch
        {
            true => @"_pt\d{3}",
            false => "",
            null => @"(?:_pt\d{3})?",
        };

        return Regex.IsMatch(
            fileName,
            $@"^(?:{periods})_{Regex.Escape(table)}{part}\.parquet$",
            RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);
    }

    /// <summary>The paths of <paramref name="table"/>'s archive files in <paramref name="directory"/>, top level only, whole files before part files.</summary>
    internal static List<string> EnumeratePaths(string directory, string table, bool ignoreInaccessible = false)
    {
        var options = ListingOptions(ignoreInaccessible);
        return Directory.EnumerateFiles(directory, $"*_{table}*.parquet", options)
            .Where(path => IsFileOf(Path.GetFileName(path), table))
            .OrderBy(path => IsFileOf(Path.GetFileName(path), table, parts: true))
            .ToList();
    }

    /// <summary>
    /// The globs, as file-name patterns, that match at least one of <paramref name="fileNames"/>: one per period shape and name shape that has a file.
    /// A glob that matches nothing fails <c>read_parquet</c> at bind, so a shape with no file is left out. Whole-file shapes come before part shapes.
    /// </summary>
    internal static List<string> GlobsMatching(string table, IReadOnlyCollection<string> fileNames)
    {
        var globs = new List<string>();
        foreach (var parts in new[] { false, true })
        {
            foreach (var (glob, pattern) in Periods)
            {
                var regex = new Regex(
                    $@"^{pattern}_{Regex.Escape(table)}{(parts ? @"_pt\d{3}" : "")}\.parquet$",
                    RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);
                if (fileNames.Any(name => regex.IsMatch(name)))
                {
                    globs.Add($"{glob}_{table}{(parts ? PartGlob : "")}.parquet");
                }
            }
        }

        return globs;
    }
}
