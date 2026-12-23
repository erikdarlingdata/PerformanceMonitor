/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>What the data-start probe says the store holds of a range (#12943).</summary>
internal enum PgRangeCoverage
{
    Held,
    PartlyHeld,
    NotHeld,
    Unknown,
}

public partial class ViewerServerTab
{
    /// <summary>
    /// #12943: the probe's outcome as a coverage. A window of at most <see cref="DurationTrendRouting.TruncationSlack"/> is not
    /// probed (<see cref="StartPgDataStartProbe"/> answers null without a read), so it counts as held. A longer window with no
    /// start holds nothing: the rows are purged, or nothing was collected in it.
    /// </summary>
    internal static PgRangeCoverage PgCoverageOf((bool Failed, DateTime? Start) probe, DateTime startUtc, DateTime endUtc)
    {
        if (probe.Failed)
        {
            return PgRangeCoverage.Unknown;
        }

        if (endUtc - startUtc <= DurationTrendRouting.TruncationSlack)
        {
            return PgRangeCoverage.Held;
        }

        if (probe.Start is null)
        {
            return PgRangeCoverage.NotHeld;
        }

        return RawWindowFloor.IsTruncated(probe.Start, startUtc) ? PgRangeCoverage.PartlyHeld : PgRangeCoverage.Held;
    }

    /// <summary>
    /// #12943: the short and full sentences of an empty grid's healthy note, cut to what the store holds of the range: as
    /// given when held, led by where the data starts when partly held, and replaced when nothing is held or the probe failed.
    /// </summary>
    internal static (string Short, string Full) PgRangeNote(
        (bool Failed, DateTime? Start) probe, DateTime startUtc, DateTime endUtc, string shortText, string fullText)
    {
        switch (PgCoverageOf(probe, startUtc, endUtc))
        {
            case PgRangeCoverage.PartlyHeld:
                var lead = $"The store holds this window from {BannerTime(probe.Start!.Value)} only, and this speaks for that part. ";
                return (lead + shortText, fullText.Length > 0 ? lead + fullText : fullText);
            case PgRangeCoverage.NotHeld:
                const string notHeld = "The store holds nothing from this window, so an empty grid here is no all-clear: "
                    + "its rows are no longer stored, or nothing was collected then.";
                return (notHeld, notHeld);
            case PgRangeCoverage.Unknown:
                const string unknown = "Whether the store holds this window could not be read, so this empty grid is no all-clear.";
                return (unknown, unknown);
            default:
                return (shortText, fullText);
        }
    }
}
