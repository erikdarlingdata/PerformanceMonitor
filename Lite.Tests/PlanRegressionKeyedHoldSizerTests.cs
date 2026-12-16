/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using PerformanceMonitorLite.Analysis;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11484: the sizer of a compare read's holds after its key pass (<see cref="PlanRegressionKeyedHoldSizer"/>) is a pure step: the
/// numbers of the databases and of the holds measured go in, the pieces of the next hold come out. Nothing here reads a clock or a store.
/// Every hold below is fed back at exactly the price the prior rates give it, so the fitted rates stay at the priors and the sizes are
/// the ones the arithmetic in each test's comment gives.
/// </summary>
public sealed class PlanRegressionKeyedHoldSizerTests
{
    private const double A = PlanRegressionKeyedHoldSizer.PriorMicrosPerDatabaseRow;
    private const double C = PlanRegressionKeyedHoldSizer.PriorMicrosPerKey;

    private static PlanRegressionKeyedHoldSizer Sizer(TimeSpan target, TimeSpan fixedCost, params PlanRegressionKeyedHoldSizer.Database[] databases) =>
        new(databases, target, fixedCost, TimeSpan.Zero);

    /// <summary>A hold's time at the prior rates, which refits to the same rates.</summary>
    private static TimeSpan PricedAtThePriors(long databaseRows, int keys) => TimeSpan.FromMicroseconds(A * databaseRows + C * keys);

    /// <summary>
    /// The first piece of a database no hold has read is priced against two thirds of the room, so a database whose rows cost 5,350 us
    /// and whose keys cost 300 us each, in a room of 30 ms, takes the 48 keys that fit 20 ms (the whole room would take 82), and a room
    /// of 6 ms that fits none of its keys takes the twelfth of its 120 keys, 10, in place of one.
    /// </summary>
    [Fact]
    public void TheFirstPieceOfANewDatabase_IsPricedAgainstTwoThirdsOfTheRoom_AndTakesAtLeastATwelfthOfItsKeys()
    {
        var database = new PlanRegressionKeyedHoldSizer.Database("Sales", 5_000, 120);

        var roomy = Sizer(TimeSpan.FromMilliseconds(30), TimeSpan.Zero, database).TakeNext();
        var piece = Assert.Single(roomy.Pieces);
        Assert.Equal(("Sales", 0, 48, false), (piece.Database, piece.FirstKey, piece.KeyCount, piece.Whole));
        Assert.Equal(5_000L, roomy.DatabaseRows);

        var tight = Sizer(TimeSpan.FromMilliseconds(6), TimeSpan.Zero, database).TakeNext();
        piece = Assert.Single(tight.Pieces);
        Assert.Equal(("Sales", 0, 10, false), (piece.Database, piece.FirstKey, piece.KeyCount, piece.Whole));
    }

    /// <summary>
    /// A later piece of a cut database is priced against the whole room and never takes under a sixth of the database's keys, and
    /// every key is read in exactly one hold: 120 keys at a room of 6 ms go 10 (a first piece), then 20 at a time, then the 10 left, in
    /// key order with no key twice.
    /// </summary>
    [Fact]
    public void ALaterPiece_TakesAtLeastASixthOfItsDatabasesKeys_AndEveryKeyIsReadInOneHold()
    {
        var sizer = Sizer(TimeSpan.FromMilliseconds(6), TimeSpan.Zero, new PlanRegressionKeyedHoldSizer.Database("Sales", 5_000, 120));
        var pieces = new List<PlanRegressionKeyedHoldSizer.Piece>();
        while (sizer.HasPending)
        {
            var batch = sizer.TakeNext();
            var piece = Assert.Single(batch.Pieces);
            pieces.Add(piece);
            sizer.Measured(PricedAtThePriors(batch.DatabaseRows, batch.Keys), TimeSpan.Zero);
            Assert.True(pieces.Count < 20, "the read does not end");
        }

        Assert.Equal(new[] { 10, 20, 20, 20, 20, 20, 10 }, pieces.Select(p => p.KeyCount));
        Assert.Equal(new[] { 0, 10, 30, 50, 70, 90, 110 }, pieces.Select(p => p.FirstKey));
        Assert.Equal(120, pieces.Sum(p => p.KeyCount));
        Assert.All(pieces, p => Assert.False(p.Whole));
    }

    /// <summary>
    /// After a hold that ran fast the room of the next hold is the target less the fixed cost of a hold and no more. A database of
    /// 50,000 rows and 60 keys, whose 55 keys left after a first piece of 5 are priced at 70,000 us, is over the 60 ms room (target
    /// 100 ms, fixed cost 40 ms), so its second piece is the 21 keys that fit the room past its rows, where a room lifted by the fast
    /// hold would have read it whole.
    /// </summary>
    [Fact]
    public void TheRoomOfTheNextHold_IsTheTargetLessTheFixedCost_AfterAFastHold_AndADatabasePricedOverItIsCut()
    {
        var sizer = Sizer(TimeSpan.FromMilliseconds(100), TimeSpan.FromMilliseconds(40), new PlanRegressionKeyedHoldSizer.Database("Sales", 50_000, 60));
        Assert.Equal(TimeSpan.FromMilliseconds(60), sizer.Room);

        /* A hold that took its key pass alone, fast, measures no statement. */
        sizer.Measured(TimeSpan.FromMilliseconds(3), TimeSpan.FromMilliseconds(2));
        Assert.Equal(TimeSpan.FromMilliseconds(60), sizer.Room);

        var first = Assert.Single(sizer.TakeNext().Pieces);
        Assert.Equal((0, 5, false), (first.FirstKey, first.KeyCount, first.Whole));
        sizer.Measured(TimeSpan.FromMilliseconds(40) + PricedAtThePriors(50_000, 5), TimeSpan.FromMilliseconds(40));
        Assert.Equal(TimeSpan.FromMilliseconds(60), sizer.Room);

        var second = Assert.Single(sizer.TakeNext().Pieces);
        Assert.Equal((5, 21, false), (second.FirstKey, second.KeyCount, second.Whole));
    }

    /// <summary>The next hold of <paramref name="sizer"/> as the one database at its head, whole, whatever the fit prices it at.</summary>
    private static PlanRegressionKeyedHoldSizer.Batch TakeTheHeadWhole(PlanRegressionKeyedHoldSizer sizer)
    {
        var batch = sizer.TakeNext(rowsCap: 1);
        var piece = Assert.Single(batch.Pieces);
        Assert.True(piece.Whole);
        return batch;
    }

    /// <summary>
    /// The fit follows the newest two holds measured and the priors, so a hold that ran slow leaves it two holds later (#11484): after
    /// each of four holds the rates are the fit of the newest two (the one hold alone after the first), where a fit over every hold
    /// keeps the slow first hold in the rates of the third and the fourth.
    /// </summary>
    [Fact]
    public void TheFit_IsTheNewestTwoHoldsAndThePriors_AfterEveryHold()
    {
        /* Whole databases of different rows and keys, each fed back at its own time: the first runs 5 times its price at the priors. */
        (string Name, long Rows, int Keys, double Micros)[] databases =
        [
            ("Alpha", 4_000_000, 2_000, 25_000_000),
            ("Bravo", 3_000_000, 5_000, 2.0 * 3_000_000 + 500.0 * 5_000),
            ("Charlie", 800_000, 25_000, 3.0 * 800_000 + 100.0 * 25_000),
            ("Delta", 500_000, 40_000, 1.5 * 500_000 + 300.0 * 40_000),
        ];
        var sizer = Sizer(TimeSpan.FromSeconds(60), TimeSpan.Zero,
            databases.Select(d => new PlanRegressionKeyedHoldSizer.Database(d.Name, d.Rows, d.Keys)).ToArray());
        var measured = new List<(double Rows, double Keys, double Micros)>();
        foreach (var database in databases)
        {
            var batch = TakeTheHeadWhole(sizer);
            Assert.Equal((database.Rows, database.Keys), (batch.DatabaseRows, batch.Keys));
            measured.Add((batch.DatabaseRows, batch.Keys, database.Micros));
            sizer.Measured(TimeSpan.FromMicroseconds(database.Micros), TimeSpan.Zero);

            var newest = PlanRegressionKeyedHoldSizer.Fit(measured.TakeLast(PlanRegressionKeyedHoldSizer.FitHolds).ToList());
            Assert.Equal(newest.A, sizer.A, 6);
            Assert.Equal(newest.C, sizer.C, 6);
            if (measured.Count > PlanRegressionKeyedHoldSizer.FitHolds)
            {
                /* The slow hold is in the fit over every hold and out of the sizer's. */
                var every = PlanRegressionKeyedHoldSizer.Fit(measured);
                Assert.True(Math.Abs(every.A - sizer.A) > 0.001, $"the fit over every hold is {every.A} and the sizer's is {sizer.A}");
            }
        }
    }

    /// <summary>
    /// A hold that ran slow does not price the holds after the next two (#11484): after one slow hold and two holds at the rates of
    /// the other databases, the rates are the fit of those two holds and the priors alone, and the piece the next hold cuts from a
    /// database too big for it has the keys it has for a sizer that never saw the slow hold. A fit over the slow hold as well prices the
    /// database under the room and reads it whole.
    /// </summary>
    [Fact]
    public void AfterOneSlowHoldAndTwoNormalOnes_TheNextPieceIsTheOneASizerThatNeverSawTheSlowHoldCuts()
    {
        var alpha = new PlanRegressionKeyedHoldSizer.Database("Alpha", 4_000_000, 20_000);
        var bravo = new PlanRegressionKeyedHoldSizer.Database("Bravo", 3_000_000, 16_000);
        var charlie = new PlanRegressionKeyedHoldSizer.Database("Charlie", 2_000_000, 12_000);
        /* Delta is priced at about 91 s at the priors, past the 40 s a new database's first piece may take of a 60 s room. */
        var delta = new PlanRegressionKeyedHoldSizer.Database("Delta", 1_000_000, 300_000);
        var target = TimeSpan.FromSeconds(60);
        Func<PlanRegressionKeyedHoldSizer.Database, TimeSpan> normal = d => TimeSpan.FromMicroseconds(2.0 * d.Rows + 500.0 * d.Keys);
        var slow = TimeSpan.FromSeconds(30);

        var steady = Sizer(target, TimeSpan.Zero, bravo, charlie, delta);
        foreach (var database in new[] { bravo, charlie })
        {
            TakeTheHeadWhole(steady);
            steady.Measured(normal(database), TimeSpan.Zero);
        }

        var slowThenNormal = Sizer(target, TimeSpan.Zero, alpha, bravo, charlie, delta);
        TakeTheHeadWhole(slowThenNormal);
        slowThenNormal.Measured(slow, TimeSpan.Zero);
        foreach (var database in new[] { bravo, charlie })
        {
            TakeTheHeadWhole(slowThenNormal);
            slowThenNormal.Measured(normal(database), TimeSpan.Zero);
        }

        var expected = PlanRegressionKeyedHoldSizer.Fit(
            [(bravo.Rows, bravo.Keys, normal(bravo).TotalMicroseconds), (charlie.Rows, charlie.Keys, normal(charlie).TotalMicroseconds)]);
        Assert.Equal(expected.A, slowThenNormal.A, 6);
        Assert.Equal(expected.C, slowThenNormal.C, 6);
        Assert.Equal(steady.A, slowThenNormal.A, 6);
        Assert.Equal(steady.C, slowThenNormal.C, 6);

        var piece = Assert.Single(slowThenNormal.TakeNext().Pieces);
        var steadyPiece = Assert.Single(steady.TakeNext().Pieces);
        Assert.Equal(("Delta", false), (piece.Database, piece.Whole));
        Assert.Equal((steadyPiece.Database, steadyPiece.FirstKey, steadyPiece.KeyCount, steadyPiece.Whole), (piece.Database, piece.FirstKey, piece.KeyCount, piece.Whole));
        Assert.InRange(piece.KeyCount, 1, delta.Keys - 1);
    }

    /// <summary>
    /// The two rates follow the holds measured: holds that cost 2 us a database row and 500 us a key fit those rates, a hold that took
    /// no time cannot take a rate under a tenth of its prior, and the hold the sizer is fed back is priced at the time of its
    /// statement, the hold less its setup.
    /// </summary>
    [Fact]
    public void TheFit_FollowsTheRowAndKeyPricesOfTheHoldsMeasured_FromTheHoldLessItsSetup()
    {
        (double Rows, double Keys, double Micros)[] holds =
        [
            (4_000_000, 20_000, 2.0 * 4_000_000 + 500.0 * 20_000),
            (1_000_000, 60_000, 2.0 * 1_000_000 + 500.0 * 60_000),
            (2_500_000, 40_000, 2.0 * 2_500_000 + 500.0 * 40_000),
        ];
        var (a, c) = PlanRegressionKeyedHoldSizer.Fit(holds);
        Assert.InRange(a, 1.9, 2.1);
        Assert.InRange(c, 490, 510);

        var (zeroA, zeroC) = PlanRegressionKeyedHoldSizer.Fit([(1_000_000, 1_000, 0)]);
        Assert.Equal(PlanRegressionKeyedHoldSizer.PriorMicrosPerDatabaseRow * PlanRegressionKeyedHoldSizer.FitFloorShare, zeroA, 6);
        Assert.True(zeroC >= PlanRegressionKeyedHoldSizer.PriorMicrosPerKey * PlanRegressionKeyedHoldSizer.FitFloorShare);

        var sizer = Sizer(TimeSpan.FromSeconds(10), TimeSpan.Zero, new PlanRegressionKeyedHoldSizer.Database("Sales", 4_000_000, 20_000));
        var batch = sizer.TakeFirst(long.MaxValue);
        Assert.Equal((4_000_000L, 20_000), (batch.DatabaseRows, batch.Keys));
        var held = TimeSpan.FromMicroseconds(2.0 * 4_000_000 + 500.0 * 20_000 + 3_000_000);
        sizer.Measured(held, TimeSpan.FromSeconds(3));
        var expected = PlanRegressionKeyedHoldSizer.Fit([(4_000_000, 20_000, 2.0 * 4_000_000 + 500.0 * 20_000)]);
        Assert.Equal(expected.A, sizer.A, 6);
        Assert.Equal(expected.C, sizer.C, 6);
    }

    /// <summary>What the first statement hold has spent before its statement in the cold-hold tests below.</summary>
    private static readonly TimeSpan SpentBeforeTheStatement = TimeSpan.FromMilliseconds(100);

    /// <summary>The compare's target and the line a hold priced from the list may run to (#9994).</summary>
    private static readonly TimeSpan HoldTarget = TimeSpan.FromMilliseconds(1_300);

    private static readonly TimeSpan HoldLine = HoldTarget * DuckDbFactCollector.PlanRegressionOneHoldTolerance;

    /// <summary>A hold's time when its rows cost <paramref name="microsPerRow"/> after the statement's fixed cost.</summary>
    private static TimeSpan HoldTime(long rows, double microsPerRow) =>
        SpentBeforeTheStatement + DuckDbFactCollector.PlanRegressionStatementFixedCost + TimeSpan.FromMicroseconds(rows * microsPerRow);

    /// <summary>The databases of a read whose rows all fit one hold at the warm price and run far past the line at a cold one.</summary>
    private static PlanRegressionKeyedHoldSizer.Database[] SmallDatabases() =>
    [
        new("Alpha", 90_000, 40),
        new("Bravo", 60_000, 40),
        new("Charlie", 40_000, 40),
        new("Delta", 30_000, 40),
    ];

    /// <summary>
    /// #11484: the first hold of a server's first keyed read is priced at the cold row price. A read whose rows fit one hold at the warm
    /// price takes every database in its first hold, and when its rows cost 7 times the warm price that hold runs past the line. The
    /// cold price takes the one database that fits, and that hold stays inside the line at that rate. A warm read takes every database.
    /// </summary>
    [Fact]
    public void AColdFirstHold_StaysInsideTheLineAtSeveralTimesTheWarmRowPrice_AWarmOneTakesEveryDatabase()
    {
        var databases = SmallDatabases();
        var listed = databases.Sum(d => d.Rows);
        var coldRate = DuckDbFactCollector.PlanRegressionStatementRowMicroseconds * 7;
        var warmBudget = DuckDbFactCollector.FirstBatchRows(listed, SpentBeforeTheStatement, HoldTarget);
        var coldBudget = Math.Min(warmBudget, DuckDbFactCollector.ColdFirstBatchRows(SpentBeforeTheStatement, HoldTarget));

        var warm = Sizer(HoldTarget, TimeSpan.Zero, databases).TakeFirst(warmBudget);
        var cold = Sizer(HoldTarget, TimeSpan.Zero, databases).TakeFirst(coldBudget);

        Assert.Equal(listed, warm.DatabaseRows);
        Assert.True(HoldTime(warm.DatabaseRows, coldRate) > HoldLine, "the warm price's hold would run past the line at a cold rate");
        Assert.True(cold.DatabaseRows < warm.DatabaseRows);
        Assert.True(HoldTime(cold.DatabaseRows, coldRate) <= HoldLine, $"the cold hold of {cold.DatabaseRows} rows runs {HoldTime(cold.DatabaseRows, coldRate)}");
    }

    /// <summary>
    /// A database is the least a hold reads, so when the smallest database alone is past the cold price the first hold is that
    /// database whole, as it is at the warm price (#11484): a cut piece scans the database's rows again, so no smaller hold exists.
    /// </summary>
    [Fact]
    public void AColdFirstHold_WhenNoDatabaseFitsTheColdPrice_IsTheSmallestDatabaseWhole()
    {
        var databases = new PlanRegressionKeyedHoldSizer.Database[] { new("Big", 900_000, 40), new("Mid", 400_000, 40), new("Small", 300_000, 40) };
        var coldBudget = DuckDbFactCollector.ColdFirstBatchRows(SpentBeforeTheStatement, HoldTarget);
        Assert.True(coldBudget < 300_000);

        var batch = Sizer(HoldTarget, TimeSpan.Zero, databases).TakeFirst(coldBudget);

        var piece = Assert.Single(batch.Pieces);
        Assert.Equal(("Small", true), (piece.Database, piece.Whole));
    }

    /// <summary>
    /// The holds a read of <paramref name="databases"/> takes when its first hold takes <paramref name="firstBudget"/> rows and its rows
    /// cost <paramref name="firstRate"/> in that hold and the warm price in every hold after it. Each hold's time is fed back to the
    /// sizer, so the fit sees the slow first hold. The rest folds into one final hold inside a 1 s park tail, as in the product.
    /// </summary>
    private static List<long> HoldRows(PlanRegressionKeyedHoldSizer.Database[] databases, long firstBudget, double firstRate)
    {
        var sizer = new PlanRegressionKeyedHoldSizer(databases, HoldTarget, TimeSpan.Zero, TimeSpan.FromSeconds(1));
        var rows = new List<long>();
        var batch = sizer.TakeFirst(firstBudget);
        for (var hold = 0; hold < 500; hold++)
        {
            rows.Add(batch.DatabaseRows);
            var rate = hold == 0 ? firstRate : DuckDbFactCollector.PlanRegressionStatementRowMicroseconds;
            sizer.Measured(HoldTime(batch.DatabaseRows, rate) - SpentBeforeTheStatement, TimeSpan.Zero);
            if (!sizer.HasPending) return rows;
            batch = sizer.TakeNext();
        }

        throw new Xunit.Sdk.XunitException("the read did not end");
    }

    /// <summary>
    /// A slow first hold does not cut the holds after it into small pieces (#11484): a read of nine databases whose first hold ran at 7
    /// times the warm price and whose later holds ran at it takes at most one hold more with the cold first hold than with the warm
    /// price's first hold (which ran at the same cold rate and so ran far past the line), and the holds after the first stay as large
    /// as the later holds of the read that never cut its first hold. A warm read's first hold is the same, hold for hold.
    /// </summary>
    [Fact]
    public void ASlowColdFirstHold_AddsAtMostOneHoldToTheRead_AndLeavesTheLaterHoldsTheirSize()
    {
        var databases = Enumerable.Range(0, 9)
            .Select(i => new PlanRegressionKeyedHoldSizer.Database("Db" + i, 400_000 - i * 30_000, 50))
            .ToArray();
        var listed = databases.Sum(d => d.Rows);
        var coldRate = DuckDbFactCollector.PlanRegressionStatementRowMicroseconds * 7;
        var warmBudget = DuckDbFactCollector.FirstBatchRows(listed, SpentBeforeTheStatement, HoldTarget);
        var coldBudget = Math.Min(warmBudget, DuckDbFactCollector.ColdFirstBatchRows(SpentBeforeTheStatement, HoldTarget));

        var dev = HoldRows(databases, warmBudget, coldRate);
        var cold = HoldRows(databases, coldBudget, coldRate);
        var warmRead = HoldRows(databases, warmBudget, DuckDbFactCollector.PlanRegressionStatementRowMicroseconds);

        var message = $"dev {string.Join(",", dev)} cold {string.Join(",", cold)} warm {string.Join(",", warmRead)}";
        Assert.True(cold.Count <= dev.Count + 1, message);
        Assert.True(cold[0] == databases.Min(d => d.Rows), message);
        /* The smallest hold after the first of the cold read is no smaller than a database, so a slow first hold made no tiny pieces. */
        Assert.True(cold.Skip(1).All(r => r >= databases.Min(d => d.Rows) || r == cold[^1]), message);
        Assert.True(warmRead.Count <= dev.Count, message);
    }
}
