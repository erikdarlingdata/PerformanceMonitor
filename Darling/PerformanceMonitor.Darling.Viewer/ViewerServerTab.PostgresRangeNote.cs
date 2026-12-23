/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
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
    /// #12943: true when an empty grid's window is too short for <see cref="StartPgDataStartProbe"/> to have read the store,
    /// so the store is asked now. A grid with rows asks nothing.
    /// </summary>
    internal static bool PgAsksShortRange(int rowCount, DateTime startUtc, DateTime endUtc) =>
        rowCount == 0 && endUtc - startUtc <= DurationTrendRouting.TruncationSlack;

    /// <summary>
    /// The probe's answer for a grid's note: as given, or for an empty grid over a short window the store's own
    /// (<see cref="PgAsksShortRange"/>). A load superseded while its probes ran stops here (#8549), since a cancelled probe
    /// answers like a range that holds nothing.
    /// </summary>
    private async Task<(bool Failed, DateTime? Start)> PgRangeAnswerAsync(
        (bool Failed, DateTime? Start) probe, string table, string surface, DateTime startUtc, DateTime endUtc, int rowCount,
        ViewerLoadTimer? timer)
    {
        ViewerReadScope.Current.ThrowIfCancellationRequested();
        if (!PgAsksShortRange(rowCount, startUtc, endUtc))
        {
            return probe;
        }

        var answer = await DataStartAnswerAsync(
            Timed(timer, $"{surface} short range data start read", _dataService.GetPgShortRangeStartAsync(table, _server.ServerId, startUtc, endUtc)), surface);
        ViewerReadScope.Current.ThrowIfCancellationRequested();
        return answer;
    }

    /// <summary>
    /// #12943: the probe's outcome as a coverage. No start means nothing is held: the rows are purged, or nothing was
    /// collected in the window. A short window has its start from <see cref="PgRangeAnswerAsync"/> when its grid is empty.
    /// </summary>
    internal static PgRangeCoverage PgCoverageOf((bool Failed, DateTime? Start) probe, DateTime startUtc)
    {
        if (probe.Failed)
        {
            return PgRangeCoverage.Unknown;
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
        (bool Failed, DateTime? Start) probe, DateTime startUtc, string shortText, string fullText)
    {
        switch (PgCoverageOf(probe, startUtc))
        {
            case PgRangeCoverage.PartlyHeld:
                var lead = $"The store holds this window from {BannerTime(probe.Start!.Value)} only, and this speaks for that part. ";
                return (lead + shortText, fullText.Length > 0 ? lead + fullText : fullText);
            case PgRangeCoverage.NotHeld:
                const string notHeld = "The store holds no row of this collector from this window (purged, or not collected), so an empty grid here is no all-clear.";
                return (notHeld, notHeld);
            case PgRangeCoverage.Unknown:
                const string unknown = "Whether the store holds this window could not be read, so this empty grid is no all-clear.";
                return (unknown, unknown);
            default:
                return (shortText, fullText);
        }
    }
}
