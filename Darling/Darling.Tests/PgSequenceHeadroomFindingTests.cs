/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12052: <c>PG_SEQUENCE_HEADROOM</c>. The analysis result fires on the worst band <c>get_pg_sequence_capacity</c> grades, from the
/// same <see cref="PgSequenceHeadroom"/>, and a cycling or unreadable sequence never fires.
/// </summary>
public sealed class PgSequenceHeadroomFindingTests
{
    private static readonly DateTime s_now = new(2026, 12, 1, 12, 0, 0, DateTimeKind.Utc);

    private static DarlingPgSequenceCapacityReader.PgSequenceRow Row(
        long? last, string columnType = "integer", long max = long.MaxValue, bool cycle = false, bool readable = true,
        string sequence = "orders_id_seq", long? firstValue = null, DateTime? firstAt = null) =>
        new("shop", "public", sequence, "public", "orders", "id", "serial", columnType, "bigint",
            last, 1, max, 1, cycle, readable, s_now, firstValue, firstAt);

    private static Dictionary<string, Fact> Lookup(Fact fact) => new(StringComparer.Ordinal) { [fact.Key] = fact };

    [Fact]
    public void AnInt4KeyAtTheWarningBand_Fires_AsAWarning()
    {
        /* 1.9 billion of 2,147,483,647 is 88.5 percent: the read's warning band. */
        var decision = PgSequenceHeadroomFinding.Decide([Row(1_900_000_000)]);

        Assert.NotNull(decision);
        Assert.Equal(1, decision!.Rank);
        var fact = PgSequenceHeadroomFinding.ToFact(decision, serverId: 7);
        Assert.Equal(PgTargetFactKeys.SequenceHeadroom, fact.Key);
        Assert.Equal(1, fact.Value);
        Assert.Equal("shop", fact.DatabaseName);
        Assert.Contains("public.orders_id_seq", fact.ObjectName);
        Assert.Equal(1, fact.Metadata[PgTargetAdvice.SequenceLimitedByColumnKey]);
        Assert.InRange(fact.Metadata[PgTargetAdvice.SequencePercentUsedKey], 88.4, 88.6);
    }

    [Fact]
    public void TheWorstBandWins_AndTheCountIncludesTheOthersAtRisk()
    {
        var decision = PgSequenceHeadroomFinding.Decide([
            Row(1_900_000_000, sequence: "a_seq"),
            Row(2_100_000_000, sequence: "b_seq"),
            Row(100, sequence: "c_seq")]);

        Assert.NotNull(decision);
        Assert.Equal(2, decision!.Rank);
        Assert.Equal("b_seq", decision.Worst.SequenceName);
        Assert.Equal(2, decision.AtRisk);
    }

    [Fact]
    public void AKeyBelowTheWarningBand_StaysQuiet()
    {
        Assert.Null(PgSequenceHeadroomFinding.Decide([Row(1_000_000_000), Row(null), Row(1_800_000_000)]));
    }

    [Fact]
    public void ACyclingSequenceAtNinetyNinePercent_StaysQuiet()
    {
        Assert.Null(PgSequenceHeadroomFinding.Decide([Row(2_100_000_000, cycle: true)]));
    }

    [Fact]
    public void AnUnreadableSequence_StaysQuiet_EvenWithAStaleValueStored()
    {
        Assert.Null(PgSequenceHeadroomFinding.Decide([Row(2_100_000_000, readable: false)]));
    }

    [Fact]
    public void ADaysToExhaustionBand_FiresBelowTheWarningPercent()
    {
        /* 50 percent used, but 537 million values drawn in the ten days between two captures leaves about 20 days: the read's days band is warning under 30. */
        var first = s_now.AddDays(-10);
        var decision = PgSequenceHeadroomFinding.Decide([Row(1_073_741_823, firstValue: 1_073_741_823 - 537_000_000, firstAt: first)]);

        Assert.NotNull(decision);
        Assert.Equal("days", decision!.Result.BandReason);
        var fact = PgSequenceHeadroomFinding.ToFact(decision, 7);
        Assert.True(fact.Metadata[PgTargetAdvice.SequenceDaysToExhaustionKey] < 30);
    }

    [Fact]
    public void AnIntColumnOnAnIntSequence_AdvisesWideningBoth()
    {
        var tie = PgSequenceHeadroomFinding.ToFact(PgSequenceHeadroomFinding.Decide([Row(2_100_000_000, max: int.MaxValue)])!, 7);

        var advice = PgTargetAdvice.Compose(tie.Key, Lookup(tie));
        Assert.NotNull(advice);
        Assert.Contains("ALTER SEQUENCE", advice!.Remediation);
        Assert.Contains("ALTER COLUMN", advice.Remediation);
    }

    [Fact]
    public void ScoreAndAdvice_FollowTheBand_AndNameTheFixTheReadDescribes()
    {
        var warning = PgSequenceHeadroomFinding.ToFact(PgSequenceHeadroomFinding.Decide([Row(1_900_000_000)])!, 7);
        var critical = PgSequenceHeadroomFinding.ToFact(PgSequenceHeadroomFinding.Decide([Row(2_140_000_000)])!, 7);
        var seqLimited = PgSequenceHeadroomFinding.ToFact(PgSequenceHeadroomFinding.Decide([Row(2_100_000_000, columnType: "bigint", max: int.MaxValue)])!, 7);

        Assert.Equal(PgTargetScorer.SequenceHeadroomWarningSeverity, PgTargetScorer.ScoreBase(warning));
        Assert.Equal(PgTargetScorer.SequenceHeadroomCriticalSeverity, PgTargetScorer.ScoreBase(critical));
        Assert.True(PgTargetScorer.ScoreBase(warning) > 0.5);
        Assert.Null(PgTargetFactKeys.ConfigPgSettingName(PgTargetFactKeys.SequenceHeadroom));

        var column = PgTargetAdvice.Compose(warning.Key, Lookup(warning));
        Assert.NotNull(column);
        Assert.Contains("88.5 percent used", column!.Headline);
        Assert.Contains("Widen the column to bigint", column.Remediation);
        Assert.Contains("public.orders.id", column.Headline);
        Assert.DoesNotContain("—", column.Headline + column.Investigation + column.Remediation, StringComparison.Ordinal);

        var sequence = PgTargetAdvice.Compose(seqLimited.Key, Lookup(seqLimited));
        Assert.NotNull(sequence);
        Assert.Contains("ALTER SEQUENCE", sequence!.Remediation);
        Assert.DoesNotContain("Widen the column", sequence.Remediation);
        Assert.Contains("critical band", PgTargetAdvice.Compose(critical.Key, Lookup(critical))!.Headline);

        Assert.NotNull(PgTargetAdvice.Static(PgTargetFactKeys.SequenceHeadroom));
        Assert.Contains(PgTargetToolRecommendations.GetForKey(PgTargetFactKeys.SequenceHeadroom)!, r => r.Tool == "get_pg_sequence_capacity");
    }
}
