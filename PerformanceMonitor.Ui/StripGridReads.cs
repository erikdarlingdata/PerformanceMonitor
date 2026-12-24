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
/// range, a pick reads the grid for the range chosen on the strip. A pick draws until a newer pick begins or a newer load draws, so
/// a load that fails takes nothing away from it. Not thread-safe: every caller runs on the UI thread.
/// </summary>
internal sealed class StripGridReads
{
    private int _newest;
    private int _newestLoad;
    private int _newestPick;
    private int _drawnLoad;

    /// <summary>Starts a load. Call it before the load's first await.</summary>
    internal Ticket BeginLoad() => new(this, _newestLoad = ++_newest, isPick: false);

    /// <summary>Starts a pick. Call it before the pick's first await.</summary>
    internal Ticket BeginPick() => new(this, _newestPick = ++_newest, isPick: true);

    /// <summary>Rows that come with no strip of their own are drawn now: no older read draws over them, and a running load keeps its strip.</summary>
    internal void DrawWithoutStrip() => _drawnLoad = ++_newest;

    /// <summary>One read's place in the order.</summary>
    internal sealed class Ticket(StripGridReads owner, int number, bool isPick)
    {
        /// <summary>
        /// True while this read may draw the grid, its banners and its comparison: a load until a newer load or pick begins, a pick
        /// until a newer pick begins or a newer load draws. Check it after each await, before drawing.
        /// </summary>
        internal bool IsNewest => isPick ? number == owner._newestPick && number > owner._drawnLoad : number == owner._newest;

        /// <summary>True while no newer load has begun, so this load's strip is the one to show.</summary>
        internal bool OwnsStrip => number == owner._newestLoad;

        /// <summary>A load asks this right before it draws its rows. When it may, no older pick draws from here on.</summary>
        internal bool TakeGrid()
        {
            if (!IsNewest)
            {
                return false;
            }

            owner._drawnLoad = number;
            return true;
        }

        /// <summary>
        /// Asked once this load's strip is drawn. A pick took the grid from the load, but the reloaded strip shows the whole range
        /// again, so the grid has to be read for the whole range. A strip that kept the picked range raises that pick itself.
        /// </summary>
        internal bool GridNeedsWholeRange(bool stripIsNarrowed) => OwnsStrip && owner._newest == owner._newestPick && !stripIsNarrowed;

        /// <summary>
        /// Asked once this load or its strip has failed. A load drew the whole range over the newest pick and the strip still marks
        /// that pick, so the strip has to raise it once more.
        /// </summary>
        internal bool GridNeedsPickedRange(bool stripIsNarrowed) => IsNewest && owner._drawnLoad > owner._newestPick && stripIsNarrowed;
    }
}
