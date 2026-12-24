/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Ui;

/// <summary>
/// #13019: orders the reads that fill one grid with a time-range strip above it. A load reads the grid and the strip for the whole
/// range, a pick reads the grid for the range chosen on the strip. Only the newest of them draws the grid, its banners and its
/// comparison. Not thread-safe: every caller runs on the UI thread.
/// </summary>
internal sealed class StripGridReads
{
    private int _newest;
    private int _newestLoad;

    /// <summary>Starts a load. Call it before the load's first await.</summary>
    internal Ticket BeginLoad()
    {
        _newestLoad = ++_newest;
        return new Ticket(this, _newest);
    }

    /// <summary>Starts a pick. Call it before the pick's first await.</summary>
    internal Ticket BeginPick() => new(this, ++_newest);

    /// <summary>One read's place in the order.</summary>
    internal sealed class Ticket(StripGridReads owner, int number)
    {
        /// <summary>True while no newer load or pick has begun. Check it after each await, before drawing.</summary>
        internal bool IsNewest => number == owner._newest;

        /// <summary>True while no newer load has begun, so this load's strip is the one to show.</summary>
        internal bool OwnsStrip => number == owner._newestLoad;

        /// <summary>
        /// Asked once this load's strip is drawn. A pick took the grid from the load, but the reloaded strip shows the whole range
        /// again, so the grid has to be read for the whole range. A strip that kept the picked range raises that pick itself.
        /// </summary>
        internal bool GridNeedsWholeRange(bool stripIsNarrowed) => OwnsStrip && !IsNewest && !stripIsNarrowed;
    }
}
