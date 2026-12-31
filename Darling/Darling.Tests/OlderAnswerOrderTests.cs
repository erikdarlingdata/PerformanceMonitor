/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>#13019: the two orders that keep an answer for an earlier choice from landing under a newer one. Every read is held by hand.</summary>
public sealed class OlderAnswerOrderTests
{
    /// <summary>A window with one picker: each read takes the choice when it starts and ends when the test says so.</summary>
    private sealed class HeldWindow
    {
        private readonly NewestChoiceRead _reads = new();
        internal string Choice = "";
        internal Action? WhileDrawing;
        internal readonly List<(string Choice, TaskCompletionSource<string> Answer)> Started = [];
        internal readonly List<string> Drawn = [];

        internal Task Choose(string choice)
        {
            Choice = choice;
            return Load();
        }

        internal Task Load() => _reads.ReadNewestAsync(
            () =>
            {
                var held = new TaskCompletionSource<string>();
                Started.Add((Choice, held));
                return held.Task;
            },
            answer =>
            {
                Drawn.Add(answer);
                WhileDrawing?.Invoke();
            },
            error => Drawn.Add("error: " + error.Message));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ChoicesMadeDuringARead_GiveOneMoreRead_ForTheLastOne_AndTheOlderAnswerOrErrorIsNotShown(bool olderFails)
    {
        var window = new HeldWindow();
        var load = window.Choose("24 hours");
        _ = window.Choose("1 hour");
        _ = window.Choose("all servers");
        _ = window.Choose("7 days");
        Assert.Single(window.Started);

        if (olderFails)
        {
            window.Started[0].Answer.SetException(new InvalidOperationException("older"));
        }
        else
        {
            window.Started[0].Answer.SetResult("answer for 24 hours");
        }

        Assert.Empty(window.Drawn);
        Assert.Equal(2, window.Started.Count);
        Assert.Equal("7 days", window.Started[1].Choice);

        window.Started[1].Answer.SetResult("answer for 7 days");
        await load;
        Assert.Equal(2, window.Started.Count);
        Assert.Equal(["answer for 7 days"], window.Drawn);
    }

    [Fact]
    public async Task OpeningTheWindow_ReadsOnce_WhenDrawingFillsAPicker_AndALaterChoiceOrErrorStillShows()
    {
        var window = new HeldWindow();
        window.WhileDrawing = () => _ = window.Load();
        var open = window.Choose("24 hours");
        window.Started[0].Answer.SetResult("first");
        await open;
        Assert.Single(window.Started);

        var next = window.Choose("7 days");
        Assert.Equal(2, window.Started.Count);
        window.Started[1].Answer.SetException(new InvalidOperationException("no store"));
        await next;
        Assert.Equal(["first", "error: no store"], window.Drawn);
    }

    private static readonly DateTime Day = new(2026, 11, 1, 0, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime Noon = Day.AddHours(12);

    [Fact]
    public void AGridTakesOnlyItsNewestRead_AndALoadWhoseStripWentBackToTheWholeRangeAsksForIt()
    {
        var reads = new StripGridReads();
        var load = reads.BeginLoad(Day, Day.AddDays(1));
        Assert.True(load.IsNewest);
        Assert.False(load.GridNeedsWholeRange(stripIsNarrowed: false)); // it drew the whole range itself

        var longPick = reads.BeginPick();
        var shortPick = reads.BeginPick();
        Assert.False(load.IsNewest);
        Assert.False(longPick.IsNewest);
        Assert.True(shortPick.IsNewest);

        Assert.True(load.OwnsStrip);
        Assert.False(load.GridNeedsWholeRange(stripIsNarrowed: true)); // the strip raises the kept pick itself
        Assert.True(load.GridNeedsWholeRange(stripIsNarrowed: false));

        var newerLoad = reads.BeginLoad(Day, Day.AddDays(1));
        Assert.False(load.OwnsStrip);
        Assert.False(load.GridNeedsWholeRange(stripIsNarrowed: false));
        Assert.True(newerLoad.TakeGrid());
        Assert.False(shortPick.IsNewest);
        Assert.False(load.TakeGrid());
        Assert.True(newerLoad.IsNewest);
    }

    [Fact]
    public void APickKeepsItsAnswer_WhileANewerLoadHasDrawnNothing_AndPicksKeepTheirOwnOrder()
    {
        var reads = new StripGridReads();
        var older = reads.BeginPick();
        var pick = reads.BeginPick();
        var load = reads.BeginLoad(Day, Day.AddDays(1));
        Assert.True(pick.IsNewest); // the load can still fail, and then this answer is the only one
        Assert.False(older.IsNewest);
        Assert.Equal(StripGridReads.AfterFailure.KeepStrip, load.StripAfterFailure(Noon, Day.AddDays(1))); // it drew nothing, so the pick still draws
    }

    [Fact]
    public void AFailedLoadEmptiesTheGrid_UnlessAPickDrewWhileItRan_AndEndsThePickItEmptied()
    {
        var reads = new StripGridReads();
        var pick = reads.BeginPick();
        var during = reads.BeginLoad(Day, Day.AddDays(1));
        Assert.True(pick.TakeGrid());
        Assert.False(during.EmptiesGridAfterFailure());
        Assert.True(pick.IsNewest);

        Assert.True(reads.BeginLoad(Day, Day.AddDays(1)).EmptiesGridAfterFailure());
        Assert.False(pick.IsNewest);

        var reading = reads.BeginPick();
        Assert.True(reads.BeginLoad(Day, Day.AddDays(1)).EmptiesGridAfterFailure());
        Assert.True(reading.IsNewest);
        Assert.False(during.EmptiesGridAfterFailure()); // an older load's failure touches nothing
    }

    [Fact]
    public void AFailureAfterALoadDrewOverAPick_AsksForThePickedRange_OnlyFromTheNewestRead()
    {
        var reads = new StripGridReads();
        reads.BeginPick();
        var load = reads.BeginLoad(Day, Day.AddDays(1));
        Assert.True(load.TakeGrid());
        Assert.Equal(StripGridReads.AfterFailure.RaisePick, load.StripAfterFailure(Noon, Day.AddDays(1)));
        Assert.Equal(StripGridReads.AfterFailure.EmptyStrip, load.StripAfterFailure(null, null));

        var newerLoad = reads.BeginLoad(Day, Day.AddDays(1)); // it fails before it draws, and the grid still holds the load before it
        Assert.Equal(StripGridReads.AfterFailure.KeepStrip, load.StripAfterFailure(Noon, Day.AddDays(1)));
        Assert.Equal(StripGridReads.AfterFailure.RaisePick, newerLoad.StripAfterFailure(Noon, Day.AddDays(1)));
        Assert.Equal(StripGridReads.AfterFailure.KeepStrip, newerLoad.StripAfterFailure(null, null));

        reads.BeginPick();
        Assert.Equal(StripGridReads.AfterFailure.KeepStrip, newerLoad.StripAfterFailure(Noon, Day.AddDays(1)));
    }

    /// <summary>#13796: the choice moves on before its load has drawn a strip, and that load can still lose the grid to live rows and then its strip read.</summary>
    [Fact]
    public void APickOnTheStripOfAnEarlierChoice_BeginsNothing_AndNoFailureLeavesThatStripUp()
    {
        var hour = 1;
        var reads = new StripGridReads(() => "last hours: " + hour);
        Assert.True(reads.TryBeginPick(carried: false, out _)); // no strip yet
        var load = reads.BeginLoad(Day, Day.AddDays(1));
        Assert.True(load.TakeGrid());
        Assert.True(load.TakeStrip());
        Assert.True(reads.TryBeginPick(carried: false, out _));

        var newest = reads.Newest;
        hour = 2;
        Assert.False(reads.TryBeginPick(carried: false, out _));
        Assert.False(reads.TryBeginPick(carried: true, out _));
        Assert.Equal(newest, reads.Newest);

        var next = reads.BeginLoad(Day, Day.AddDays(1));
        Assert.True(next.TakeGrid());
        Assert.False(load.TakeStrip()); // the older load ends late
        Assert.False(reads.TryBeginPick(carried: false, out _));
        Assert.Equal(StripGridReads.AfterFailure.EmptyStrip, next.StripAfterFailure(Noon, Day.AddDays(1)));
        reads.DrawWithoutStrip();
        Assert.Equal(StripGridReads.AfterFailure.EmptyStrip, next.StripAfterFailure(null, null));

        Assert.True(next.TakeStrip());
        Assert.Equal(StripGridReads.AfterFailure.KeepStrip, next.StripAfterFailure(null, null));
        Assert.True(reads.TryBeginPick(carried: false, out var pick));
        Assert.True(pick.IsNewest);
        hour = 1;
        Assert.False(reads.TryBeginPick(carried: false, out _));
        hour = 2;
        Assert.True(reads.TryBeginPick(carried: true, out _));
    }

    /// <summary>The pick is the second half of <see cref="Day"/>. The load reads another day, or two hours inside the pick.</summary>
    [Theory]
    [InlineData(48, 72)]
    [InlineData(14, 16)]
    public void AFailedStripRead_NeverRaisesAPick_ThatAReloadWouldDrop(int fromHour, int toHour)
    {
        var reads = new StripGridReads();
        reads.BeginPick();
        var load = reads.BeginLoad(Day.AddHours(fromHour), Day.AddHours(toHour));
        Assert.True(load.TakeGrid());
        Assert.Equal(StripGridReads.AfterFailure.EmptyStrip, load.StripAfterFailure(Noon, Day.AddDays(1)));
    }

    [Fact]
    public void RowsWithoutAStrip_StopOlderReads_AndLeaveTheRunningLoadItsStrip()
    {
        var reads = new StripGridReads();
        var load = reads.BeginLoad(Day, Day.AddDays(1));
        var pick = reads.BeginPick();
        reads.DrawWithoutStrip();
        Assert.False(load.TakeGrid());
        Assert.False(pick.IsNewest);
        Assert.True(load.OwnsStrip);
        Assert.False(load.GridNeedsWholeRange(stripIsNarrowed: false));
    }
}
