/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Where an EVENT surface says its data starts (#4966): the earlier of the coverage start
/// (<see cref="DataWindowFloor"/>) and the earliest event shown, because a first collection stores event history that
/// is older than the coverage start.
/// </summary>
public static class ViewerEventDataStart
{
    /// <summary>
    /// The instant the "Showing since" notice names: <paramref name="coverageStartUtc"/>, or
    /// <paramref name="earliestShownUtc"/> when that is earlier.
    ///
    /// <para>With no coverage in the window the earliest event shown is named, and <see cref="RawWindowFloor.IsTruncated"/>
    /// raises it only when later than the range start by more than the slack. When the probe FAILED
    /// (<paramref name="probeFailed"/>) nothing is named.</para>
    ///
    /// <para>A read that hit its row cap (<paramref name="readHitCap"/>, see <see cref="ReadHitCap"/>) returns the newest rows,
    /// so its oldest row is named. One capped read of several bounds the grid the same way
    /// (<paramref name="cappedSourceOldestUtc"/>, see <see cref="CappedSourceStart"/>), and of the two the later wins.</para>
    /// </summary>
    public static DateTime? Of(
        DateTime? coverageStartUtc, DateTime? earliestShownUtc, bool readHitCap = false, bool probeFailed = false, DateTime? cappedSourceOldestUtc = null)
    {
        var capStart = readHitCap && earliestShownUtc is DateTime oldest ? oldest : (DateTime?)null;
        if (cappedSourceOldestUtc is DateTime sourceOldest && (capStart is not DateTime named || sourceOldest > named))
        {
            capStart = sourceOldest;
        }

        if (capStart is not null)
        {
            return capStart;
        }

        if (probeFailed)
        {
            return null;
        }

        return coverageStartUtc is not DateTime coverage
            ? earliestShownUtc
            : earliestShownUtc is DateTime shown && shown < coverage ? shown : coverage;
    }

    /// <summary>
    /// Where a grid fed by several newest-first reads, each with its own <paramref name="rowCap"/>, is complete from: the
    /// later of the oldest rows of the reads that filled their cap, or null when none did. A merge can leave fewer rows
    /// than the cap while one read stopped at its own (repeats drop out), so the merged count never shows it. Rows with no
    /// event time never name a start.
    /// </summary>
    public static DateTime? CappedSourceStart(int rowCap, params IReadOnlyCollection<DateTime?>[] sourceEventTimesUtc)
    {
        ArgumentNullException.ThrowIfNull(sourceEventTimesUtc);

        DateTime? start = null;
        foreach (var source in sourceEventTimesUtc)
        {
            if (ReadHitCap(source.Count, rowCap) && EarliestOf(source) is DateTime oldest && (start is null || oldest > start))
            {
                start = oldest;
            }
        }

        return start;
    }

    /// <summary>
    /// True when a read that keeps its newest <paramref name="rowCap"/> rows returned that many, so it may have left older
    /// rows out. A read with no cap (<paramref name="rowCap"/> null) never hits one.
    /// </summary>
    public static bool ReadHitCap(int shownRowCount, int? rowCap) => rowCap is int cap && shownRowCount >= cap;

    /// <summary>The earliest of <paramref name="eventTimesUtc"/>, ignoring the rows that carry no event time; null when none does.</summary>
    public static DateTime? EarliestOf(IEnumerable<DateTime?> eventTimesUtc)
    {
        ArgumentNullException.ThrowIfNull(eventTimesUtc);

        DateTime? earliest = null;
        foreach (var time in eventTimesUtc)
        {
            if (time is DateTime t && (earliest is null || t < earliest))
            {
                earliest = t;
            }
        }

        return earliest;
    }
}
