/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Common.QueryTags;

namespace PerformanceMonitor.Common;

/// <summary>What the execution counts of a compared period can be compared as (#13522).</summary>
public enum ComparedExecutions
{
    /// <summary>The period was watched as a whole.</summary>
    Whole,

    /// <summary>Nothing shows how much of it was watched, so the counts compare and nothing is said about the change.</summary>
    NotJudged,

    /// <summary>Executions per hour over <see cref="ComparisonWatch.Hours"/>.</summary>
    PerHour,

    /// <summary>The counts, because only a small part was not watched.</summary>
    Counts,

    /// <summary>Nothing: too much was not watched.</summary>
    Blank,
}

/// <summary>The one rule for a compared period that was not watched as a whole: the Viewer, Lite and the web's Compare use it (#13522, #13633).</summary>
public sealed record ComparisonWatch(ComparedExecutions Executions, double? Hours = null)
{
    /// <summary>The largest unwatched share of a period over which the counts still compare.</summary>
    public const double CountedUnwatchedShare = 0.1;

    /// <summary>The smallest watched share of a period that is compared per hour. The first run in the period also stores executions from
    /// before it, which weigh too much in a short part.</summary>
    public const double PerHourWatchedShare = 0.5;

    /// <summary>The rule for <paramref name="range"/>, which <paramref name="verdict"/> judged.</summary>
    public static ComparisonWatch Of(WatchVerdict verdict, string collectorName, (DateTime From, DateTime To) range)
    {
        ArgumentNullException.ThrowIfNull(verdict);
        return verdict.IsAllClear ? new(ComparedExecutions.Whole)
            : WatchedHours(verdict, collectorName, range) is { } hours ? new(ComparedExecutions.PerHour, hours)
            : verdict.Kind is WatchKind.NotHeld or WatchKind.Unknown || verdict.OnlyOlderPartUnknown ? new(ComparedExecutions.NotJudged)
            : new(StillCounts(Unwatched(verdict, range), range) ? ComparedExecutions.Counts : ComparedExecutions.Blank);
    }

    /// <summary>Whether the counts still compare when <paramref name="missing"/> of the period has no data. Null: all of it.</summary>
    public static bool StillCounts(TimeSpan? missing, (DateTime From, DateTime To) range) =>
        missing <= (range.To - range.From) * CountedUnwatchedShare;

    /// <summary>Where the period that <paramref name="verdict"/> judged starts, for one from <paramref name="start"/> on that is
    /// <paramref name="heldInPart"/>. The log can name the first run some seconds after the rows it stored.</summary>
    public static DateTime JudgedFrom(WatchVerdict verdict, DateTime start, bool heldInPart)
    {
        ArgumentNullException.ThrowIfNull(verdict);
        return heldInPart && verdict.FromUtc is { } first && first > start && first - start < TimeSpan.FromMinutes(5) ? first : start;
    }

    /// <summary>The words for the collector behind a comparison grid (#13313).</summary>
    public static string SpokenCollector(string collectorName) => collectorName switch
    {
        "query_stats" => QueryTagSourceWords.For("plan_cache"),
        "procedure_stats" => QueryTagSourceWords.For("procedures"),
        "query_store" => QueryTagSourceWords.For("query_store"),
        _ => collectorName,
    };

    /// <summary>
    /// The hours that the count covers: watched without a gap from the start of the period on, and ended early, over at least
    /// <see cref="PerHourWatchedShare"/> of it. Null for any other part, because the first run after a pause stores the executions of the pause.
    /// Always null for query_store, whose backfill stores intervals that no run shows.
    /// </summary>
    private static double? WatchedHours(WatchVerdict verdict, string collectorName, (DateTime From, DateTime To) range) =>
        verdict is { Kind: WatchKind.PartlyWatched, FromUtc: { } from, ToUtc: { } to }
            && collectorName != "query_store" && from <= range.From && verdict.LongestGap == TimeSpan.Zero
            && to > from && to - from >= (range.To - range.From) * PerHourWatchedShare
            ? (to - from).TotalHours
            : null;

    /// <summary>The unwatched time that <paramref name="verdict"/> shows: the late start, the early end and all the gaps. Null when nothing was watched.</summary>
    private static TimeSpan? Unwatched(WatchVerdict verdict, (DateTime From, DateTime To) range) =>
        verdict is { FromUtc: { } from, ToUtc: { } to }
            ? (from > range.From ? from - range.From : TimeSpan.Zero)
                + (verdict.StoppedAtUtc is not null && to < range.To ? range.To - to : TimeSpan.Zero)
                + verdict.UnwatchedGaps
            : null;
}
