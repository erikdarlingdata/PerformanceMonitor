/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;

namespace PerformanceMonitor.Ui;

/// <summary>
/// #13019: orders the reads that fill one grid with a time-range strip above it. A load reads the grid and the strip for the whole
/// range, a pick reads the grid for the range chosen on the strip. A pick draws until a newer pick begins or a newer load draws, so
/// a load that fails takes nothing away from a pick that is still reading. Not thread-safe: every caller runs on the UI thread.
/// </summary>
internal sealed class StripGridReads
{
    private int _newest;
    private int _newestLoad;
    private int _newestPick;
    private int _drawnLoad;
    private int _drawnPick;
    private int _loadWhenPickDrew;
    private int _emptiedPick;
    private int _drawnAlone;
    private int _chosenPick;
    private ComparisonChoice? _loadChoice;

    /// <summary>Starts a load of the given UTC range. Call it before the load's first await. <paramref name="choice"/>: what a grid with a comparison loads for.</summary>
    internal Ticket BeginLoad(DateTime startUtc, DateTime endUtc, ComparisonChoice? choice = null)
    {
        _loadChoice = choice;
        return new(this, _newestLoad = ++_newest, isPick: false, startUtc, endUtc);
    }

    /// <summary>#13800: true when the newest load is for another choice than <paramref name="now"/>. A selection its strip raises then starts nothing:
    /// it lies in the older range, and the load for the new choice is on its way.</summary>
    internal bool LoadsAnotherChoice(ComparisonChoice now) => _loadChoice is { } choice && choice != now;

    /// <summary>#13800: the read of the newest pick, for the load that waits for it (<see cref="Ticket.NewerPick"/>).</summary>
    internal Task Picking { get; set; } = Task.CompletedTask;

    /// <summary>Starts a pick. Call it before the pick's first await. <paramref name="carried"/>: the strip raised it again by itself.</summary>
    internal Ticket BeginPick(bool carried = false)
    {
        _newestPick = ++_newest;
        if (!carried)
        {
            _chosenPick = _newest;
        }

        return new(this, _newestPick, isPick: true, default, default);
    }

    /// <summary>The number of the newest read, to ask later what began after it.</summary>
    internal int Newest => _newest;

    /// <summary>#13614: true when a person picked a range on the strip after the read <paramref name="number"/> began.</summary>
    internal bool PickedAfter(int number) => _chosenPick > number;

    /// <summary>Rows that come with no strip of their own are drawn now: no older read draws over them, and a running load keeps its strip.</summary>
    internal void DrawWithoutStrip() => _drawnLoad = _drawnAlone = ++_newest;

    /// <summary>True while the grid shows the rows of <see cref="DrawWithoutStrip"/>: a selection the strip carries over a reload must not replace them.</summary>
    internal bool ShowsRowsWithoutStrip => _drawnAlone > _newestPick && _drawnAlone == _drawnLoad;

    /// <summary>What the strip does once a load, or its strip read, has failed.</summary>
    internal enum AfterFailure
    {
        /// <summary>The strip and the grid still belong together.</summary>
        KeepStrip,

        /// <summary>The strip raises its selection again: the load drew over that pick, and the pick lies in the load's range.</summary>
        RaisePick,

        /// <summary>The strip says it did not load: it shows another range than the rows this load drew.</summary>
        EmptyStrip,
    }

    /// <summary>One read's place in the order.</summary>
    internal sealed class Ticket(StripGridReads owner, int number, bool isPick, DateTime startUtc, DateTime endUtc)
    {
        /// <summary>
        /// True while this read may draw the grid, its banners and its comparison: a load until a newer load or pick begins, a pick
        /// until a newer pick begins, a newer load draws or a failed load empties the pick's rows. Check it after each await, before drawing.
        /// </summary>
        internal bool IsNewest => isPick
            ? number == owner._newestPick && number > owner._drawnLoad && number > owner._emptiedPick
            : number == owner._newest;

        /// <summary>True when this read began after the read <paramref name="other"/>.</summary>
        internal bool BeganAfter(int other) => number > other;

        /// <summary>#13800: the read of the pick that took over from this load, done when none did.</summary>
        internal Task NewerPick => owner._newestPick > number ? owner.Picking : Task.CompletedTask;

        /// <summary>True while no newer load has begun, so this load's strip is the one to show.</summary>
        internal bool OwnsStrip => number == owner._newestLoad;

        /// <summary>Asked right before a read draws its rows. Once a load may, no older pick draws from here on.</summary>
        internal bool TakeGrid()
        {
            if (!IsNewest)
            {
                return false;
            }

            if (isPick)
            {
                (owner._drawnPick, owner._loadWhenPickDrew) = (number, owner._newestLoad);
            }
            else
            {
                owner._drawnLoad = number;
            }

            return true;
        }

        /// <summary>True when a pick has drawn its rows while this load ran: they are newer than the load, so its failure leaves them.</summary>
        internal bool PickDrewMeanwhile => !isPick && owner._drawnPick > owner._drawnLoad && owner._loadWhenPickDrew == number;

        /// <summary>
        /// #13010: asked once this read's grid read has failed. True when the grid is to be emptied. A pick whose rows go that way is
        /// over, so its comparison cannot draw beside the emptied grid. A pick that has not answered yet still draws.
        /// </summary>
        internal bool EmptiesGridAfterFailure()
        {
            if (!IsNewest || PickDrewMeanwhile)
            {
                return false;
            }

            owner._emptiedPick = owner._drawnPick;
            owner._drawnAlone = 0;
            return true;
        }

        /// <summary>
        /// Asked once this load's strip is drawn. A pick took the grid from the load, but the reloaded strip shows the whole range
        /// again, so the grid has to be read for the whole range. A strip that kept the picked range raises that pick itself.
        /// </summary>
        internal bool GridNeedsWholeRange(bool stripIsNarrowed) => OwnsStrip && owner._newest == owner._newestPick && !stripIsNarrowed;

        /// <summary>
        /// Asked once this load or its strip read has failed, with the range the strip marks, or nulls when it marks no part of itself.
        /// A pick comes back under the rule of a reload that worked (<see cref="SlicerReloadSelection.Carry"/>), so a pick of another
        /// range never replaces the rows this load drew.
        /// </summary>
        internal AfterFailure StripAfterFailure(DateTime? pickedStartUtc, DateTime? pickedEndUtc)
        {
            if (!IsNewest || owner._drawnLoad < owner._newestPick)
            {
                return AfterFailure.KeepStrip;
            }

            if (SlicerReloadSelection.Carry(pickedStartUtc, pickedEndUtc, startUtc, endUtc) is not null)
            {
                return AfterFailure.RaisePick;
            }

            return owner._drawnLoad == number ? AfterFailure.EmptyStrip : AfterFailure.KeepStrip;
        }
    }
}
