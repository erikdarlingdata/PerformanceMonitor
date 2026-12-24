/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data;
using PerformanceMonitor.Analysis;

namespace PerformanceMonitor.Analysis.Baselines;

/// <summary>
/// #3653 A8 option B: the shared per-hour tile helpers every detector call site uses across the SQL Server store, the PostgreSQL target and Lite's DuckDB,
/// so the three surfaces cannot drift on the tile key expression, the whole-window fallback, the local-hour to UTC inversion or the fired-fact metadata keys.
/// </summary>
public static class WindowTiles
{
    /// <summary>
    /// The tile key expression: the window's local hour boundary. Byte-identical on PostgreSQL and DuckDB.
    ///
    /// <para>Binds <c>$4..$6</c> as <see cref="BaselineLocalClock.LocalCollectionTimeSql"/> documents, from <see cref="BaselineBucketMap.WindowClock"/> (the ANALYSIS
    /// window's clock) and NEVER from the baseline's cached clock, because a DST step can fall inside a short analysis window and not the cached 30-day one.</para>
    /// </summary>
    public const string LocalHourSql = "date_trunc('hour', " + BaselineLocalClock.LocalCollectionTimeSql + ")";

    /// <summary>#8293: the column every tiled statement returns the tile's distinct collection instants under.</summary>
    public const string CollectionsColumn = "tile_collections";

    /// <summary>#8293: the column every tiled statement returns the seconds from the tile's first collection instant
    /// to its last under.</summary>
    public const string CollectionSpanSecondsColumn = "tile_span_seconds";

    /// <summary>
    /// #8293: the two coverage columns every tiled statement appends after its own columns, the tile's distinct collection instants and the seconds from its
    /// first instant to its last, so <see cref="ReadTile"/> fills <see cref="WindowTile.Collections"/> and <see cref="WindowTile.CollectionSpan"/> without moving any
    /// family's ordinal contract. Instants, not rows, because the I/O families carry several file rows per collection. Every tiled statement's FROM must expose
    /// <c>collection_time</c> and see every collection the collector wrote: a statement that filters rows on activity keeps that filter on its value aggregates
    /// (or joins the dropped collections back in), so an idle hour the collector wrote is still a covered hour.
    /// </summary>
    public const string CoverageColumnsSql =
        "COUNT(DISTINCT collection_time) AS " + CollectionsColumn + @",
       extract(epoch FROM (date_trunc('second', MAX(collection_time)) - date_trunc('second', MIN(collection_time)))) AS " + CollectionSpanSecondsColumn;

    /// <summary>
    /// The whole-window aggregate the never-blind fallback feeds to <c>EvaluateZScore</c> when no tile can be scored (<c>AnomalyGate.EvaluateTiles</c> null): peak is the max
    /// of the tiles' peaks, mean is the samples-weighted mean, samples is the sum, <see cref="WindowTile.PeakTimeUtc"/> is the max-peak tile's (a tie goes to the LATER tile)
    /// and <see cref="WindowTile.LocalHour"/> is the earliest tile's. An empty list, or samples summing to zero, returns <c>default</c> with <c>Samples == 0</c>.
    /// The aggregate carries no coverage (<see cref="WindowTile.Collections"/> 0).
    /// </summary>
    public static WindowTile WholeWindow(IReadOnlyList<WindowTile> tiles)
    {
        if (tiles is null || tiles.Count == 0)
        {
            return default;
        }

        double peak = double.NegativeInfinity;
        double weightedMeanSum = 0;
        long totalSamples = 0;
        DateTime? peakTimeUtc = null;
        DateTime earliestLocalHour = default;
        var haveEarliest = false;

        foreach (var tile in tiles)
        {
            if (!haveEarliest || tile.LocalHour < earliestLocalHour)
            {
                earliestLocalHour = tile.LocalHour;
                haveEarliest = true;
            }

            weightedMeanSum += tile.Mean * tile.Samples;
            totalSamples += tile.Samples;

            // Later tile wins a tie: >= so the last tile seen with the max peak sticks.
            if (tile.Peak >= peak)
            {
                peak = tile.Peak;
                peakTimeUtc = tile.PeakTimeUtc;
            }
        }

        if (totalSamples == 0)
        {
            return default;
        }

        return new WindowTile(
            earliestLocalHour,
            peak,
            weightedMeanSum / totalSamples,
            totalSamples,
            peakTimeUtc);
    }

    /// <summary>
    /// Inverts <see cref="BaselineLocalClock.LocalCollectionTimeSql"/>: the local hour mapped back to the UTC instant it came from. Tries <c>local - OffsetBeforeMinutes</c>
    /// first and accepts it when it is before <see cref="LocalClockWindow.TransitionAtUtc"/>, else uses <c>local - OffsetAfterMinutes</c>. A repeated local hour (fall back)
    /// therefore maps to its FIRST occurrence. Returns naive UTC, Kind Unspecified.
    /// </summary>
    public static DateTime LocalHourToUtc(DateTime localHour, LocalClockWindow clock)
    {
        var beforeCandidate = DateTime.SpecifyKind(localHour.AddMinutes(-clock.OffsetBeforeMinutes), DateTimeKind.Unspecified);
        if (beforeCandidate < clock.TransitionAtUtc)
        {
            return beforeCandidate;
        }

        return DateTime.SpecifyKind(localHour.AddMinutes(-clock.OffsetAfterMinutes), DateTimeKind.Unspecified);
    }

    /// <summary>
    /// Adds the seven tile keys to a fired fact's metadata: <c>tile_local_hour</c>, <c>tile_day_of_week</c>, <c>tile_start_ticks</c>, <c>tiles_scored</c>,
    /// <c>tiles_fired</c>, <c>window_peak</c> and <c>window_samples_total</c>. The existing keys (<c>peak_*</c>, <c>baseline_*</c>, <c>deviation_sigma</c>) stay with the detectors.
    /// </summary>
    public static void AddTileMetadata(
        IDictionary<string, double> metadata,
        AnomalyGate.TileVerdict verdict,
        IReadOnlyList<WindowTile> tiles,
        LocalClockWindow clock)
    {
        var wholeWindow = WholeWindow(tiles);

        metadata["tile_local_hour"] = verdict.Tile.LocalHour.Hour;
        metadata["tile_day_of_week"] = (int)verdict.Tile.LocalHour.DayOfWeek;
        metadata["tile_start_ticks"] = LocalHourToUtc(verdict.Tile.LocalHour, clock).Ticks;
        metadata["tiles_scored"] = verdict.TilesScored;
        metadata["tiles_fired"] = verdict.TilesFired;
        metadata["window_peak"] = wholeWindow.Peak;
        metadata["window_samples_total"] = wholeWindow.Samples;
    }

    /// <summary>
    /// Builds one <see cref="WindowTile"/> from a data row. DBNull peak, mean or samples becomes 0, and a negative <paramref name="peakTimeOrdinal"/> or a DBNull cell there
    /// means no peak time. Uses <see cref="Convert.ToDouble(object)"/> and <see cref="Convert.ToInt64(object)"/> because Npgsql and DuckDB return different CLR numeric types.
    /// <para>#8293: the coverage columns (<see cref="CollectionsColumn"/>, <see cref="CollectionSpanSecondsColumn"/>) are read by NAME. A row without them leaves
    /// <see cref="WindowTile.Collections"/> at 0, and the gate does not score such a tile.</para>
    /// </summary>
    public static WindowTile ReadTile(
        IDataRecord r,
        int localHourOrdinal,
        int peakOrdinal,
        int meanOrdinal,
        int samplesOrdinal,
        int peakTimeOrdinal = -1)
    {
        var localHour = r.GetDateTime(localHourOrdinal);

        var peak = r.IsDBNull(peakOrdinal) ? 0 : Convert.ToDouble(r.GetValue(peakOrdinal));
        var mean = r.IsDBNull(meanOrdinal) ? 0 : Convert.ToDouble(r.GetValue(meanOrdinal));
        var samples = r.IsDBNull(samplesOrdinal) ? 0L : Convert.ToInt64(r.GetValue(samplesOrdinal));

        DateTime? peakTimeUtc = null;
        if (peakTimeOrdinal >= 0 && !r.IsDBNull(peakTimeOrdinal))
        {
            peakTimeUtc = r.GetDateTime(peakTimeOrdinal);
        }

        long collections = 0;
        var collectionSpan = TimeSpan.Zero;
        for (var i = 0; i < r.FieldCount; i++)
        {
            var name = r.GetName(i);
            if (name == CollectionsColumn && !r.IsDBNull(i))
            {
                collections = Convert.ToInt64(r.GetValue(i));
            }
            else if (name == CollectionSpanSecondsColumn && !r.IsDBNull(i))
            {
                collectionSpan = TimeSpan.FromSeconds(Convert.ToDouble(r.GetValue(i)));
            }
        }

        return new WindowTile(localHour, peak, mean, samples, peakTimeUtc, collections, collectionSpan);
    }

    /// <summary>
    /// #8293: the collector's cadence as the window's own tiles measure it: the mean gap between consecutive collection instants in the FULLEST tile (at least
    /// <paramref name="minCollections"/>, never fewer than two), ties to the shorter gap. The fullest tile has the fewest stretched gaps, and a sparse tile's instants can sit
    /// seconds apart (a collector restart, a run-now) and would price every full hour as uncovered. <c>null</c> when no tile holds enough instants to measure one.
    /// </summary>
    public static TimeSpan? CollectionCadence(IReadOnlyList<WindowTile> tiles, int minCollections)
    {
        TimeSpan? cadence = null;
        long fullest = 0;
        var floor = Math.Max(2, minCollections);
        foreach (var tile in tiles)
        {
            if (tile.Collections < floor || tile.CollectionSpan <= TimeSpan.Zero)
            {
                continue;
            }

            var gap = TimeSpan.FromTicks(tile.CollectionSpan.Ticks / (tile.Collections - 1));
            if (cadence is null || tile.Collections > fullest || (tile.Collections == fullest && gap < cadence.Value))
            {
                cadence = gap;
                fullest = tile.Collections;
            }
        }

        return cadence;
    }

    /// <summary>#8293: how much of its hour a tile's collection covers — its collection instants, each worth one
    /// <paramref name="cadence"/>. A gap leaves instants out, and so leaves that time uncovered.</summary>
    public static TimeSpan CoveredTime(WindowTile tile, TimeSpan cadence)
        => TimeSpan.FromTicks(tile.Collections * cadence.Ticks);

    /// <summary>#8293: how much of the window the tiles' collection covers in all — the per-tile figures summed.</summary>
    public static TimeSpan CoveredTime(IReadOnlyList<WindowTile> tiles, TimeSpan cadence)
    {
        long ticks = 0;
        foreach (var tile in tiles)
        {
            ticks += tile.Collections * cadence.Ticks;
        }

        return TimeSpan.FromTicks(ticks);
    }
}
