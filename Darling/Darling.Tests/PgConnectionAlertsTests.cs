/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12274: the connection saturation and idle in transaction alerts, judged without a store. The percent is the newest sample over the USABLE ceiling
/// (max_connections less the reserved slots), the idle alert needs a session that holds the vacuum horizon back, and a read with no sample never reads as healthy.
/// </summary>
public sealed class PgConnectionAlertsTests
{
    private static readonly DateTime s_at = new(2026, 12, 20, 12, 0, 0, DateTimeKind.Utc);

    private static PostgresConnectionSaturationRead Saturation(long backends, long usable) =>
        new(PostgresReadStatus.Ok, s_at, backends, usable, backends * 100.0 / usable, "max_connections less superuser_reserved_connections");

    [Fact]
    public void EightyFiveOfAHundredUsable_IsWarning_AndNinetyTwoIsCritical()
    {
        var warning = PostgresAlertEvaluator.EvaluateConnectionSaturation(Saturation(85, 100));
        Assert.NotNull(warning);
        Assert.Equal(AlertSeverityLevel.Warning, warning!.Severity);
        Assert.Equal(PostgresAlertEvaluator.ConnectionSaturationMetric, warning.MetricName);

        var critical = PostgresAlertEvaluator.EvaluateConnectionSaturation(Saturation(92, 100));
        Assert.Equal(AlertSeverityLevel.Critical, critical!.Severity);

        Assert.Null(PostgresAlertEvaluator.EvaluateConnectionSaturation(Saturation(79, 100)));
        Assert.Equal(AlertSeverityLevel.Warning, PostgresAlertEvaluator.EvaluateConnectionSaturation(Saturation(80, 100))!.Severity);
        Assert.Equal(AlertSeverityLevel.Critical, PostgresAlertEvaluator.EvaluateConnectionSaturation(Saturation(90, 100))!.Severity);
    }

    [Fact]
    public void AStoreWhereUsableIsBelowMaxConnections_FiresOnUsable()
    {
        /* 74 backends of max_connections 100 is 74 percent of the raw setting and quiet, but with 10 slots reserved only 90 are usable: 82 percent. */
        var read = DarlingPostgresAlertReadAdapter.GradeConnectionSaturation(s_at, 74, "100", "10", null);
        Assert.Equal(PostgresReadStatus.Ok, read.Status);
        Assert.Equal(90, read.UsableCeiling);
        Assert.Equal(AlertSeverityLevel.Warning, PostgresAlertEvaluator.EvaluateConnectionSaturation(read)!.Severity);

        /* PostgreSQL 16's reserved_connections comes off the ceiling too: 100 less 3 less 7 is 90. */
        var sixteen = DarlingPostgresAlertReadAdapter.GradeConnectionSaturation(s_at, 85, "100", "3", "7");
        Assert.Equal(90, sixteen.UsableCeiling);
        Assert.Contains("reserved_connections", sixteen.CeilingSource, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(null, 5L, "100", "3")]
    [InlineData("2026-12-20T12:00:00Z", null, "100", "3")]
    [InlineData("2026-12-20T12:00:00Z", 5L, null, "3")]
    [InlineData("2026-12-20T12:00:00Z", 5L, "100", null)]
    [InlineData("2026-12-20T12:00:00Z", 5L, "3", "3")]
    public void ASampleOrASettingThatIsMissing_IsNoSample_NeverHealthy(string? newest, long? backends, string? max, string? superuser)
    {
        var read = DarlingPostgresAlertReadAdapter.GradeConnectionSaturation(
            newest is null ? null : DateTime.Parse(newest, null, System.Globalization.DateTimeStyles.RoundtripKind), backends, max, superuser, null);
        Assert.Equal(PostgresReadStatus.NoSample, read.Status);
        Assert.Null(PostgresAlertEvaluator.EvaluateConnectionSaturation(read));
    }

    private static PostgresIdleInTransactionRead Idle(PostgresReadStatus status, long idleMinutes, long horizonAge, int holders = 1) =>
        new(status, s_at, new List<PostgresIdleInTransactionHolder>
        {
            new("appdb", 4242, "app_user", "billing", idleMinutes, horizonAge, holders),
        });

    [Fact]
    public void TwentyMinutesIdle_WithAHorizonAge_IsWarning_AndNamesTheWorstHolderAndTheCount()
    {
        var findings = PostgresAlertEvaluator.EvaluateIdleInTransaction(Idle(PostgresReadStatus.Ok, 20, 5, holders: 3));
        var finding = Assert.Single(findings);
        Assert.Equal(AlertSeverityLevel.Warning, finding.Severity);
        Assert.Equal("appdb", finding.Subject);
        Assert.Contains("pid 4242", finding.ShortMessage, StringComparison.Ordinal);
        Assert.Contains("app_user", finding.ShortMessage, StringComparison.Ordinal);
        Assert.Contains("billing", finding.ShortMessage, StringComparison.Ordinal);
        Assert.Contains("2 more", finding.ShortMessage, StringComparison.Ordinal);
    }

    [Fact]
    public void TwentyMinutesIdle_HoldingNothingBack_IsSilent()
    {
        Assert.Empty(PostgresAlertEvaluator.EvaluateIdleInTransaction(Idle(PostgresReadStatus.Ok, 20, -1)));
    }

    [Fact]
    public void TenMinutesIdle_IsSilent_AndFifteenIsNot()
    {
        Assert.Empty(PostgresAlertEvaluator.EvaluateIdleInTransaction(Idle(PostgresReadStatus.Ok, 10, 5)));
        Assert.Single(PostgresAlertEvaluator.EvaluateIdleInTransaction(Idle(PostgresReadStatus.Ok, 15, 5)));
    }

    [Fact]
    public void AReadWithNoSample_FiresNothing()
    {
        Assert.Empty(PostgresAlertEvaluator.EvaluateIdleInTransaction(Idle(PostgresReadStatus.NoSample, 20, 5)));
    }

    [Fact]
    public void TheGate_NeedsKConsecutiveCollectionsToOpen_AndTwoUnderTheLineToClose_CountingASampleOnce()
    {
        var state = new System.Collections.Concurrent.ConcurrentDictionary<string, (PersistenceState State, DateTime? LastSampleUtc)>(StringComparer.Ordinal);
        var breaching = new HashSet<string> { "connections" };
        var none = new HashSet<string>();
        var k = PostgresAlertEvaluator.ConnectionSaturationBreachSamples;
        var c = PostgresAlertEvaluator.ConnectionSaturationClearSamples;
        HashSet<string> Observe(int minute, HashSet<string> now) =>
            PgStandingAlerts.PgGateObserve(state, "1|m|", s_at.AddMinutes(minute), now, k, c);

        /* One breaching collection is not an incident, however many sweeps read it. */
        Assert.Empty(Observe(0, breaching));
        Assert.Empty(Observe(0, breaching));
        Assert.Empty(Observe(1, breaching));
        Assert.Contains("connections", Observe(2, breaching));

        /* One dip leaves it open, a breach after it resets the clear count, two dips in a row close it. */
        Assert.Contains("connections", Observe(3, none));
        Assert.Contains("connections", Observe(4, breaching));
        Assert.Contains("connections", Observe(5, none));
        Assert.Empty(Observe(6, none));
        Assert.Empty(state);
    }

    [Fact]
    public void AQuietCollectorRun_IsAnAnsweredReadWithNoHolder_AndNoRunAtAllIsNoSample()
    {
        var holders = new List<PostgresIdleInTransactionHolder>();

        var quiet = DarlingPostgresAlertReadAdapter.GradeIdleInTransaction(s_at.AddMinutes(-5), s_at, holders);
        Assert.Equal(PostgresReadStatus.Ok, quiet.Status);
        Assert.Equal(s_at, quiet.NewestSampleUtc);
        Assert.Empty(quiet.Holders);

        /* Holders stored by an older capture do not survive a later quiet run. */
        holders.Add(new PostgresIdleInTransactionHolder("appdb", 1, null, null, 20, 5, 1));
        Assert.Empty(DarlingPostgresAlertReadAdapter.GradeIdleInTransaction(s_at.AddMinutes(-5), s_at, holders).Holders);

        Assert.Equal(PostgresReadStatus.NoSample, DarlingPostgresAlertReadAdapter.GradeIdleInTransaction(null, null, new List<PostgresIdleInTransactionHolder>()).Status);
        Assert.Single(DarlingPostgresAlertReadAdapter.GradeIdleInTransaction(s_at, null, holders).Holders);
    }

    [Fact]
    public void AStaleSample_FreezesAStandingAlert_AndAnAnsweredReadClearsOnlyWhatIsGone()
    {
        var standing = new[] { "appdb", "otherdb" };

        /* No sample: nothing clears, however many standing subjects there are. */
        Assert.Empty(PgStandingAlerts.PgStandingToClear(standing, PostgresReadStatus.NoSample, new HashSet<string>()));

        /* An answered read that still shows appdb clears otherdb only. */
        var cleared = PgStandingAlerts.PgStandingToClear(standing, PostgresReadStatus.Ok, new HashSet<string> { "appdb" });
        Assert.Equal(new[] { "otherdb" }, cleared);

        /* An answered read with no holder is the healthy case: every standing subject clears. */
        Assert.Equal(2, PgStandingAlerts.PgStandingToClear(standing, PostgresReadStatus.Ok, new HashSet<string>()).Count);
    }
}
