/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// One row of <c>pg_file_settings</c> (#4336). <c>SourceFile</c> and <c>SourceLine</c> are null for a parse error
/// not tied to a resolved assignment. <c>Applied</c> marks the row in force, <c>Error</c> a line PostgreSQL rejected.
/// </summary>
internal readonly record struct FileSettingRow(
    string? SourceFile,
    int? SourceLine,
    string? Name,
    string? Setting,
    bool Applied,
    string? Error);

internal static class ManagedConfFileSettings
{
    /// <summary>Every <c>pg_file_settings</c> row, re-parsed from disk at query time (no reload needed).</summary>
    internal const string SnapshotSql =
        "SELECT sourcefile, sourceline, name, setting, applied, error FROM pg_file_settings";

    /// <summary>
    /// Compares the <paramref name="before"/> snapshot (old conf in force) with <paramref name="after"/> (both new
    /// files written): the migration must never change a value (#4215, #4336). Names compare case-insensitively
    /// and source file and line are ignored, since lines moving is the point of the migration.
    /// <para>Only <c>applied</c> rows compare for value. A name applied in one snapshot and absent from the other's
    /// applied rows is a mismatch.</para>
    /// <para>An error row in <paramref name="before"/> is fine if the same name still has one in <paramref name="after"/>.
    /// A new error row in <paramref name="after"/> is always a mismatch.</para>
    /// <para><paramref name="allowedAdditions"/> names settings the migration adds: a name with no applied row before
    /// and exactly the given value after is not a mismatch.</para>
    /// </summary>
    internal static (bool Match, IReadOnlyList<string> Mismatches) Compare(
        IReadOnlyList<FileSettingRow> before,
        IReadOnlyList<FileSettingRow> after,
        IReadOnlyDictionary<string, string>? allowedAdditions = null)
    {
        var beforeApplied = AppliedByName(before);
        var afterApplied = AppliedByName(after);
        var beforeErrorNames = ErrorNames(before);
        var afterErrorNames = ErrorNames(after);

        var mismatches = new List<string>();
        var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        foreach (var name in beforeApplied.Keys)
        {
            if (!seen.Add(name))
            {
                continue;
            }

            if (!afterApplied.TryGetValue(name, out var afterValue) ||
                !string.Equals(beforeApplied[name], afterValue, StringComparison.Ordinal))
            {
                mismatches.Add(name);
            }
        }

        foreach (var name in afterApplied.Keys)
        {
            if (!seen.Add(name))
            {
                continue;
            }

            // In afterApplied but not beforeApplied (the loop above only adds names it saw in beforeApplied).
            if (allowedAdditions is not null
                && allowedAdditions.TryGetValue(name, out var allowedValue)
                && string.Equals(afterApplied[name], allowedValue, StringComparison.Ordinal))
            {
                continue;
            }

            mismatches.Add(name);
        }

        foreach (var name in afterErrorNames)
        {
            if (!beforeErrorNames.Contains(name) && seen.Add(name))
            {
                mismatches.Add(name);
            }
        }

        return (mismatches.Count == 0, mismatches);
    }

    private static Dictionary<string, string?> AppliedByName(IReadOnlyList<FileSettingRow> rows)
    {
        var result = new Dictionary<string, string?>(StringComparer.OrdinalIgnoreCase);
        foreach (var row in rows)
        {
            if (row.Applied && row.Name is not null)
            {
                result[row.Name] = row.Setting;
            }
        }

        return result;
    }

    private static HashSet<string> ErrorNames(IReadOnlyList<FileSettingRow> rows)
    {
        var result = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var row in rows)
        {
            if (row.Error is not null && row.Name is not null)
            {
                result.Add(row.Name);
            }
        }

        return result;
    }
}
