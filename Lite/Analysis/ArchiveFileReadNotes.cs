/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Linq;
using System.Runtime.CompilerServices;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// #11657: the archive read plan of each fact family that opts in to the files cut (#11617, #11634), kept for the pass's own slow line.
/// A family notes its plan when it takes it, and the pass describes every noted plan when it ends, so a statement that read the archive
/// view in place of the cut (the view generation moved, no start passed) is in the text. The collectors of one pass run beside each
/// other on an on-demand read, so the notes are kept on a concurrent map.
/// </summary>
internal static class ArchiveFileReadNotes
{
    private static readonly ConditionalWeakTable<AnalysisContext, ConcurrentDictionary<string, ArchiveReadPlan>> s_notes = new();

    /// <summary>Notes <paramref name="plan"/> as the plan <paramref name="family"/> reads through in the pass of <paramref name="context"/>.</summary>
    internal static void Note(AnalysisContext context, string family, ArchiveReadPlan plan) =>
        s_notes.GetOrCreateValue(context)[family] = plan;

    /// <summary>
    /// The archive files each noted family kept, one phrase per family in family order, such as <c>query_stats: query_stats 10 of 38 files</c>,
    /// or an empty string when no family noted a plan that opted in to the files cut.
    /// </summary>
    internal static string Describe(AnalysisContext context)
    {
        if (!s_notes.TryGetValue(context, out var notes))
        {
            return "";
        }

        return string.Join("; ", notes
            .OrderBy(n => n.Key, StringComparer.Ordinal)
            .Select(n => (Family: n.Key, Text: n.Value.DescribeArchiveFiles()))
            .Where(n => n.Text.Length > 0)
            .Select(n => n.Family + ": " + n.Text));
    }
}
