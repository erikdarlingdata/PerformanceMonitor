/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Common;

/// <summary>
/// A database whose Query Store stored nothing for a part of a compared period (#13633, #13665). <paramref name="From"/> and <paramref name="Until"/>
/// are null at the period's own ends, <paramref name="State"/> when there was more than one. <paramref name="CountsCompare"/>: so little is missing that its execution counts still compare.
/// </summary>
public sealed record QueryStoreStop(string DatabaseName, string? State, DateTime? From, DateTime? Until, long Times, bool CountsCompare)
{
    /// <summary>The stop as the captures of <paramref name="range"/> give it: <paramref name="missing"/> is the time in it without storing.</summary>
    public static QueryStoreStop Of(
        string databaseName, string? state, DateTime from, DateTime until, TimeSpan missing, long times, (DateTime From, DateTime To) range) =>
        new(databaseName, state, from > range.From ? from : null, until < range.To ? until : null, times, ComparisonWatch.StillCounts(missing, range));
}

/// <summary>The stops of the two periods of a comparison. Null: the captures could not be read.</summary>
public sealed record ComparedQueryStores(IReadOnlyList<QueryStoreStop>? Current, IReadOnlyList<QueryStoreStop>? Baseline)
{
    /// <summary>The part of the baseline to ask the captures about: the held part, when its rows start inside it.</summary>
    public static (DateTime From, DateTime To) HeldBaseline((DateTime From, DateTime To) baseline, DateTime? dataStart) =>
        dataStart is { } start && start > baseline.From && start < baseline.To ? (start, baseline.To) : baseline;
}
