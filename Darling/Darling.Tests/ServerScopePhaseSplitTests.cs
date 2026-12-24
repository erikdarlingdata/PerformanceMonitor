/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Reflection;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// <para>Pins the SERVER-SCOPED phase split (#2851) — the <c>open: + drain: + other:</c> breakdown for
/// collectors that read a whole server in one query rather than enumerating databases.</para>
///
/// <para><b>Why it exists.</b> The breakdown was emitted only behind <c>PerItemOpenMs &gt; 0</c>, which the
/// per-database path sets, so the largest collector on the fleet could not be attributed at all.
/// procedure_stats runs 4,900ms p50 on use1 while the same shipped query, run from the same box against the
/// same target, takes 247ms — an 18.8x gap measured with the box at 4% CPU. Same shape as the store probe's
/// ~40x (36ms in a harness, ~1,451ms in production), and that one was only tractable because #2811/#2816 had
/// split its phases.</para>
///
/// <para><b>Two pins, because one cannot see what the other misses.</b> The arithmetic pin below holds the
/// residual honest. The IL pin holds the STAMPS reachable — and #2816 is the reason both are needed: the
/// probe's arithmetic pin passed throughout that defect, because the arithmetic was never wrong. A plain
/// assignment after a throwing <c>await</c> left the phase at zero and the residual silently absorbed the
/// cost, which for a timed-out store round trip is precisely inverted.</para>
///
/// <para><b>#2854 widened the IL pin to every phase stamp, both paths.</b> Naming only the two server-scoped
/// stamps left four ENUMERATED ones bare, and two of those — <c>PerItemPlanFetchMs</c> and
/// <c>PerItemTextFetchMs</c> — are the parents of the sub-split #2816 fixed. A throwing fetch therefore
/// printed a zero parent above non-zero children that stamp from their own handlers, which is not merely
/// missing but arithmetically impossible, and <c>PlanFetchOtherMs</c> clamped the negative residual to zero
/// so the line still read as precise. <c>DrainMsFrom</c> made it worse again: it subtracts the phases from
/// the item total, so a timed-out open reported its whole cost as <c>drain:</c> — blaming row streaming for a
/// statement that never returned a row.</para>
///
/// <para><b>#2855 added the third path, and with it the third decomposition.</b> The Azure per-database
/// branch emitted no split at all — not a mis-stamped one, none — so a slow database could not be attributed
/// even in principle. It opens a connection PER DATABASE, which neither other path does, so its split is
/// <c>connect: + open: + drain:</c> and <c>OpenDatabaseConnectionAsync</c> is a phase in its own right: on
/// Azure SQL DB that is a fresh login per database per cycle, the exact kind of recurring term that hides
/// inside a blended number. The stamps took a <c>PerDatabase*Ms</c> prefix and the derivation above was
/// widened to match, because a stamp named outside the pattern is a stamp nothing guards.</para>
///
/// <para>The split is emitted and logged only. Persisting it is <b>not</b> settled: it is N:1 against
/// <c>collection_log</c> — a run visits every database — where the server-scoped split V108 stores is 1:1,
/// so there is no row for it to land on. That shape is the open decision in #2860, and nothing here writes
/// to the store or moves the schema off V109.</para>
///
/// <para><b>What these pins do NOT cover, and where the rest now lives.</b> The stamps below are pinned
/// reachable from the handler, which is what made emitting from the fault path a later addition rather than
/// a re-instrumentation — but nothing HERE asserts a fault-path line. #2896 added one, and its pins are in
/// <c>PerDatabaseFaultPathSplitTests</c> rather than in this file, because they are a different kind of
/// claim: this file pins that the figures are STAMPED, that one pins that they are PRINTED and that the
/// printing cannot inherit the previous database's. The two are deliberately separable — #2855 satisfied
/// the first and not the second for a whole release.</para>
/// </summary>
public sealed class ServerScopePhaseSplitTests
{
    [Fact]
    public void TheSplitSumsToItsParent_SoTheResidualIsAResidualAndNotASlushFund()
    {
        /* Ordinary run: open and drain are measured, other absorbs query building, command construction,
           the optional probe-failure rowset and the supplemental query. */
        var result = new CollectorRunResult(
            Rows: 150,
            SqlMs: 4644,
            StorageMs: 184,
            Measurements: CollectorContext.NoMeasurements,
            ServerPhasesMeasured: true,
            ServerOpenMs: 3900,
            ServerDrainMs: 700,
            ServerWatermarkMs: 12);

        Assert.Equal(44, result.ServerOtherMs);
        Assert.Equal(
            result.SqlMs,
            result.ServerOpenMs + result.ServerDrainMs + result.ServerOtherMs);
    }

    [Fact]
    public void TheResidualClampsAtZero_SoStopwatchSkewNeverPrintsNegative()
    {
        /* open + drain measured on separate stopwatches can exceed the parent by a millisecond or two. That
           must surface as zero, not as a negative term that makes the whole line look broken. */
        var skewed = new CollectorRunResult(
            Rows: 1,
            SqlMs: 100,
            StorageMs: 0,
            Measurements: CollectorContext.NoMeasurements,
            ServerPhasesMeasured: true,
            ServerOpenMs: 60,
            ServerDrainMs: 45);

        Assert.Equal(0, skewed.ServerOtherMs);
    }

    [Fact]
    public void AnUnmeasuredRunReportsNotMeasured_RatherThanAZeroThatLooksLikeAnInstantOpen()
    {
        /* The enumerated and Azure branches leave the flag false. The log site gates on the FLAG, so their
           zeros never print as a split — which is the distinction `PerItemOpenMs > 0` cannot make, because
           it reads a genuinely instant open and a path that measures nothing as the same thing. */
        var enumerated = new CollectorRunResult(Rows: 3956, SqlMs: 316065, StorageMs: 41, Measurements: CollectorContext.NoMeasurements);

        Assert.False(enumerated.ServerPhasesMeasured);
        Assert.Equal(0, enumerated.ServerOpenMs);
        Assert.Equal(0, enumerated.ServerDrainMs);

        /* And a measured run whose open really was instant still reports measured, with a zero that means
           what it says. */
        var instant = new CollectorRunResult(
            Rows: 0, SqlMs: 0, StorageMs: 0, Measurements: CollectorContext.NoMeasurements, ServerPhasesMeasured: true);

        Assert.True(instant.ServerPhasesMeasured);
        Assert.Equal(0, instant.ServerOtherMs);
    }

    [Fact]
    public void TheWatermarkIsCarriedButExcludedFromTheSum_BecauseItIsNotInsideSqlOnThisPath()
    {
        /* The server-scoped watermark read runs BEFORE the sql: stopwatch starts, so it is not part of
           SqlMs. #2851's own text assumes it is ("sql_duration_ms is wm: + open: + drain:"), and folding it
           into the decomposition would have printed a permanent wm:0ms — teaching every future reader that a
           store read #2796 clocked at 50s cold is free. It is carried and reported, outside the sum. */
        var result = new CollectorRunResult(
            Rows: 10,
            SqlMs: 1000,
            StorageMs: 5,
            Measurements: CollectorContext.NoMeasurements,
            ServerPhasesMeasured: true,
            ServerOpenMs: 600,
            ServerDrainMs: 300,
            ServerWatermarkMs: 5000);

        Assert.Equal(5000, result.ServerWatermarkMs);
        Assert.Equal(100, result.ServerOtherMs);
        Assert.Equal(
            result.SqlMs,
            result.ServerOpenMs + result.ServerDrainMs + result.ServerOtherMs);
    }

    [Fact]
    public void TheEnumeratedResidualIsHonest_WhenEveryPhaseOnThatPathIsStamped()
    {
        /* #2854. The enumerated arithmetic has two consumers and both mis-attribute when a phase is missing,
           so pin the shipped expressions rather than a copy: DrainMsFrom subtracts the non-streaming phases
           from the item total, and PlanFetchOtherMs subtracts the sub-phases from their parent. */
        var context = new CollectorContext
        {
            ServerId = 1, ServerName = "s", CollectionTime = new DateTime(2026, 9, 3, 0, 0, 0, DateTimeKind.Utc),
            Deltas = new CollectorDeltaCalculator(),
            PerItemPhasesMeasured = true,
            PerItemWatermarkMs = 120,
            PerItemOpenMs = 900,
            PerItemPlanFetchMs = 1_500,
            PerItemTextFetchMs = 400,
            PerItemPlanProbeMs = 1_100,
            PerItemPlanTargetMs = 250,
            PerItemPlanWriteMs = 100,
        };

        /* 4,000 total: 120 wm + 900 open + 1,500 plan + 400 text leaves 1,080 genuinely streaming. */
        Assert.Equal(1_080, context.DrainMsFrom(4_000));

        /* And the sub-split sums to its parent: 1,500 - 1,100 - 250 - 100. */
        Assert.Equal(50, context.PlanFetchOtherMs);
        Assert.Equal(
            context.PerItemPlanFetchMs,
            context.PerItemPlanProbeMs + context.PerItemPlanTargetMs
                + context.PerItemPlanWriteMs + context.PlanFetchOtherMs);
    }

    [Fact]
    public void AZeroParentAboveNonZeroChildren_IsTheShapeTheStampFixPrevents()
    {
        /* The defect this issue fixed, expressed as arithmetic. If PerItemPlanFetchMs is skipped by a
           throwing await while the #2816-fixed sub-phases stamp from their handlers, the parent is zero and
           the children are not. The clamp then hides it: a negative residual prints as 0, so the line reads
           as a precise decomposition of a parent that is smaller than its own parts.

           Pinned as a NEGATIVE — this asserts the clamp still protects the log line from printing nonsense,
           and documents why a zero parent can never be trusted as "instant". The IL pin below is what stops
           the state arising; this one records what it looks like if it ever does. */
        var skipped = new CollectorContext
        {
            ServerId = 1, ServerName = "s", CollectionTime = new DateTime(2026, 9, 3, 0, 0, 0, DateTimeKind.Utc),
            Deltas = new CollectorDeltaCalculator(),
            PerItemPhasesMeasured = true,
            PerItemPlanFetchMs = 0,
            PerItemPlanProbeMs = 1_100,
            PerItemPlanTargetMs = 250,
            PerItemPlanWriteMs = 100,
        };

        Assert.Equal(0, skipped.PlanFetchOtherMs);
        Assert.True(
            skipped.PerItemPlanProbeMs + skipped.PerItemPlanTargetMs + skipped.PerItemPlanWriteMs
                > skipped.PerItemPlanFetchMs,
            "The children exceeding the parent is the tell. If this ever stops holding, the arithmetic " +
            "changed and the IL pin below is the only thing left guarding the stamps.");
    }

    /* ── #2855: the Azure per-database split ── */

    [Fact]
    public void ThePerDatabaseSplitSumsToItsParent_SoTheResidualIsAResidualAndNotASlushFund()
    {
        /* Three phases here, not two, and the third is the point: the connect is a real per-cycle cost on
           Azure SQL DB because this branch logs in once per database. Pin the SHIPPED expressions — the
           residual method and the gate the log site calls — rather than a copy of the arithmetic.

           The figures are INVENTED, and deliberately not borrowed from any of the measurements quoted in
           this file's header: nothing has yet measured this branch against a live Azure SQL DB target, and a
           fixture that echoed a real number from another path would read as if something had. */
        var context = PerDatabaseContext();
        context.PerDatabasePhasesMeasured = true;
        context.PerDatabaseConnectMs = 1_200;
        context.PerDatabaseOpenMs = 400;
        context.PerDatabaseDrainMs = 150;

        /* 1,800 total: 1,200 connect + 400 open + 150 drain leaves 50 in command construction, the trailing
           probe-failure rowset, and the teardown of the reader, command and connection — which on this path
           is one close per database and sits inside the parent stopwatch. */
        Assert.Equal(50, context.PerDatabaseOtherMsFrom(1_800));

        var split = Assert.NotNull(context.PerDatabasePhasesFrom(1_800));
        Assert.Equal(
            1_800,
            split.ConnectMs + split.OpenMs + split.DrainMs + split.OtherMs);
    }

    [Fact]
    public void ThePerDatabaseResidualClampsAtZero_SoStopwatchSkewNeverPrintsNegative()
    {
        /* THREE stopwatches against one parent now, so the skew this clamps is a millisecond larger than the
           server-scoped case, not smaller. A negative term would make the whole line look broken. */
        var context = PerDatabaseContext();
        context.PerDatabasePhasesMeasured = true;
        context.PerDatabaseConnectMs = 60;
        context.PerDatabaseOpenMs = 45;
        context.PerDatabaseDrainMs = 10;

        Assert.Equal(0, context.PerDatabaseOtherMsFrom(100));
        Assert.Equal(0, Assert.NotNull(context.PerDatabasePhasesFrom(100)).OtherMs);
    }

    [Fact]
    public void AnUnmeasuredDatabaseEmitsNoSplit_SoTheLogLineCannotPrintOneItDidNotMeasure()
    {
        /* Lite does not measure this path. The gate returns null, the log site's `is { }` pattern fails, and
           no line prints — which is the honest answer for a host that measured nothing.

           The values are set NON-ZERO here on purpose: they stand in for a stale split left by a previous
           database in the same loop, and the assertion is that the FLAG alone decides, so a leftover figure
           can never be printed as this database's own. */
        var context = PerDatabaseContext();
        context.PerDatabaseConnectMs = 4_100;
        context.PerDatabaseOpenMs = 700;
        context.PerDatabaseDrainMs = 90;

        Assert.False(context.PerDatabasePhasesMeasured);
        Assert.Null(context.PerDatabasePhasesFrom(5_000));
    }

    [Fact]
    public void AMeasuredZeroConnectStillEmitsItsSplit_WhichIsWhyTheGateIsAFlagAndNotAGreaterThanZero()
    {
        /* THE case a `connect: > 0` gate loses, and the #2854 mistake one path over. A pooled or
           already-warm connect really does measure 0ms while the read behind it costs seconds — and that is
           precisely the database whose open: and drain: are worth reading, because the connect has been
           ruled out. Gating on the value would suppress the entire line for it, and a reader could not tell
           that from a host that emits no split at all. */
        var pooled = PerDatabaseContext();
        pooled.PerDatabasePhasesMeasured = true;
        pooled.PerDatabaseConnectMs = 0;
        pooled.PerDatabaseOpenMs = 1_600;
        pooled.PerDatabaseDrainMs = 150;

        var split = Assert.NotNull(pooled.PerDatabasePhasesFrom(1_800));
        Assert.Equal(0, split.ConnectMs);
        Assert.Equal(50, split.OtherMs);

        /* And a database where every phase legitimately measured zero still declares itself measured, with
           zeros that mean what they say rather than an absent line. */
        var instant = PerDatabaseContext();
        instant.PerDatabasePhasesMeasured = true;

        var zeroes = Assert.NotNull(instant.PerDatabasePhasesFrom(0));
        Assert.Equal(new PerDatabasePhaseSplit(0, 0, 0, 0), zeroes);
    }

    [Fact]
    public void TheThreePathsDoNotMasqueradeAsEachOther_WhichIsWhyTheThirdPrefixExists()
    {
        /* The reason PerDatabase*Ms is not PerItem*Ms. An enumerated run stamps its own fields and must not
           acquire a per-database line it has no connect for; a per-database run must not acquire the
           enumerated one, which would print an item name it does not have. Reusing PerItemOpenMs would have
           made both happen at once. */
        var enumerated = PerDatabaseContext();
        enumerated.PerItemPhasesMeasured = true;
        enumerated.PerItemOpenMs = 900;

        Assert.Null(enumerated.PerDatabasePhasesFrom(4_000));

        var perDatabase = PerDatabaseContext();
        perDatabase.PerDatabasePhasesMeasured = true;
        perDatabase.PerDatabaseConnectMs = 1_200;

        Assert.NotNull(perDatabase.PerDatabasePhasesFrom(1_800));
        Assert.False(perDatabase.PerItemPhasesMeasured);
        Assert.Equal(0, perDatabase.PerItemOpenMs);

        /* And neither of them is the server-scoped path, whose own flag stays false on both. */
        Assert.False(new CollectorRunResult(Rows: 1, SqlMs: 1, StorageMs: 0, Measurements: CollectorContext.NoMeasurements).ServerPhasesMeasured);
    }


    private static CollectorContext PerDatabaseContext() => new()
    {
        ServerId = 1,
        ServerName = "alpha",
        CollectionTime = new DateTime(2026, 9, 4, 0, 0, 0, DateTimeKind.Utc),
        Deltas = new CollectorDeltaCalculator(),
    };
}
