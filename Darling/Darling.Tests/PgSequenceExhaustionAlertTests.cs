/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12052: the "PostgreSQL Sequence Exhaustion" alert. The stored captures are graded by the same
/// <see cref="PgSequenceHeadroom.Evaluate"/> the read and the analysis result use, and the alert pages on the critical band only.
/// </summary>
public sealed class PgSequenceExhaustionAlertTests
{
    private static readonly DateTime Captured = new(2026, 12, 18, 6, 0, 0, DateTimeKind.Utc);

    private static DarlingPgSequenceCapacityReader.PgSequenceRow Row(
        long? last, bool cycle = false, bool readable = true, long? first = null, double firstDaysAgo = 0) =>
        new("shop", "public", "orders_id_seq", "public", "orders", "id", "serial",
            "integer", "bigint",
            last, 1, long.MaxValue, 1, cycle, readable,
            Captured, first, first is null ? null : Captured.AddDays(-firstDaysAgo));

    private static List<PostgresAlertEvaluator.Finding> Fire(params DarlingPgSequenceCapacityReader.PgSequenceRow[] rows) =>
        PostgresAlertEvaluator.Evaluate(null, null, null, DarlingPostgresAlertReadAdapter.GradeSequences(rows));

    [Fact]
    public void ACriticalBandSequence_FiresCritical_NamingTheSequenceTheOwnerThePercentAndTheDays()
    {
        /* 2.0 billion to 2.1 billion over ten days on an int4 key: 97.8 percent used, 4.7 days from the end. */
        var finding = Assert.Single(Fire(Row(2_100_000_000, first: 2_000_000_000, firstDaysAgo: 10)));

        Assert.Equal(PostgresAlertEvaluator.SequenceExhaustionMetric, finding.MetricName);
        Assert.Equal(AlertSeverityLevel.Critical, finding.Severity);
        Assert.Equal("shop.public.orders_id_seq", finding.Subject);
        Assert.Contains("public.orders.id", finding.ShortMessage, StringComparison.Ordinal);
        Assert.Contains("97.8%", finding.ShortMessage, StringComparison.Ordinal);
        Assert.Contains("4.7 days", finding.ShortMessage, StringComparison.Ordinal);
        Assert.Contains("widen the column", finding.ShortMessage, StringComparison.Ordinal);
    }

    [Fact]
    public void AnIntSerialOnAnIntSequence_SaysToWidenTheColumnAndTheSequence()
    {
        /* #12052: both end at 2,147,483,647, so ALTER SEQUENCE alone leaves the int column as the limit. */
        var row = new DarlingPgSequenceCapacityReader.PgSequenceRow(
            "shop", "public", "orders_id_seq", "public", "orders", "id", "serial", "integer", "integer",
            2_100_000_000, 1, int.MaxValue, 1, false, true, Captured, null, null);
        var finding = Assert.Single(Fire(row));

        Assert.Contains("widen the column to bigint", finding.ShortMessage, StringComparison.Ordinal);
        Assert.Contains("ALTER SEQUENCE", finding.ShortMessage, StringComparison.Ordinal);
    }

    [Fact]
    public void ASequenceCriticalOnlyByDays_FiresEvenThoughItsPercentIsBelowTheBar()
    {
        /* 70 percent used but moving 150 million a day: 4.3 days left, the critical days band. */
        var finding = Assert.Single(Fire(Row(1_500_000_000, first: 0, firstDaysAgo: 10)));

        Assert.Equal(AlertSeverityLevel.Critical, finding.Severity);
        Assert.Contains("4.3 days", finding.ShortMessage, StringComparison.Ordinal);
    }

    [Fact]
    public void AWarningBandSequence_IsGradedButNeverPages()
    {
        var graded = DarlingPostgresAlertReadAdapter.GradeSequences(new[] { Row(1_900_000_000) });

        Assert.Equal(PgSequenceHeadroom.BandWarning, Assert.Single(graded).Band);
        Assert.Empty(PostgresAlertEvaluator.Evaluate(null, null, null, graded));
    }

    [Fact]
    public void ACyclingSequence_NeverPages_EvenAtTheEndOfItsRange()
    {
        Assert.Empty(Fire(Row(2_147_483_600, cycle: true)));
    }

    [Fact]
    public void AnUnreadableSequence_NeverPages()
    {
        Assert.Empty(Fire(Row(null, readable: false)));
        Assert.Empty(Fire(Row(2_147_483_600, readable: false)));
    }

    [Fact]
    public void AnUntouchedSequence_NeverPages()
    {
        Assert.Empty(Fire(Row(null)));
    }

    [Fact]
    public void AMuteRuleOnTheMetric_MatchesTheContextTheWorkerBuilds_AndOnlyThatMetric()
    {
        var finding = Assert.Single(Fire(Row(2_100_000_000)));
        var now = Captured;
        var context = new AlertMuteContext
        {
            ServerName = "pg01",
            MetricName = finding.MetricName,
            DatabaseName = finding.Subject,
        };

        var rule = new MuteRule { ServerName = "pg01", MetricName = PostgresAlertEvaluator.SequenceExhaustionMetric };
        var other = new MuteRule { ServerName = "pg01", MetricName = PostgresAlertEvaluator.SlotRetentionMetric };

        Assert.True(rule.MatchesAt(context, now));
        Assert.False(other.MatchesAt(context, now));
    }

    [Fact]
    public void TheNewestSampleOfTheFinding_IsTheCaptureItWasJudgedOn()
    {
        var sequences = DarlingPostgresAlertReadAdapter.GradeSequences(new[] { Row(2_100_000_000) });
        var finding = Assert.Single(PostgresAlertEvaluator.Evaluate(null, null, null, sequences));

        Assert.Equal(Captured, DarlingWorker.Tier0NewestSample(finding, null, null, null, sequences));
    }
}
