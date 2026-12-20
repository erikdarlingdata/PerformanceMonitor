/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12274: the replication lag alert, judged without a store. It fires on WAL bytes behind AND replay age on the bars of the <c>PG_REPLICATION_LAG</c> and <c>PG_STANDBY_STALLED</c> facts,
/// never on age alone, and a standby missing from the newest samples is a Warning.
/// </summary>
public sealed class PgReplicationLagAlertsTests
{
    private const long Gb = 1024L * 1024 * 1024;

    private static PostgresReplicationLagRead Read(params PostgresReplicationLagStandby[] standbys) =>
        new(PostgresReadStatus.Ok, new System.DateTime(2026, 12, 20, 12, 0, 0, System.DateTimeKind.Utc), new List<PostgresReplicationLagStandby>(standbys));

    private static PostgresReplicationLagStandby Primary(long? bytes, double? seconds, bool missing = false) =>
        new("replica1 (10.0.0.2)", bytes, seconds, PostgresReplicationLagSources.Primary, missing);

    [Fact]
    public void ZeroBytesBehind_WithAHugeReplayAge_IsSilent_BecauseAnIdlePrimaryAgesTheStandby()
    {
        Assert.Empty(PostgresAlertEvaluator.EvaluateReplicationLag(Read(Primary(0, 86_400))));
        Assert.Empty(PostgresAlertEvaluator.EvaluateReplicationLag(Read(Primary(null, 86_400))));
    }

    [Fact]
    public void BytesAndAgeBothOverTheFactBars_IsWarning_AndEitherAloneIsNot()
    {
        var finding = Assert.Single(PostgresAlertEvaluator.EvaluateReplicationLag(Read(Primary(11 * Gb, 400))));
        Assert.Equal(AlertSeverityLevel.Warning, finding.Severity);
        Assert.Equal(PostgresAlertEvaluator.ReplicationLagMetric, finding.MetricName);
        Assert.Equal("replica1 (10.0.0.2)", finding.Subject);

        Assert.Empty(PostgresAlertEvaluator.EvaluateReplicationLag(Read(Primary(9 * Gb, 400))));
        Assert.Empty(PostgresAlertEvaluator.EvaluateReplicationLag(Read(Primary(11 * Gb, 250))));
        Assert.Empty(PostgresAlertEvaluator.EvaluateReplicationLag(Read(Primary(11 * Gb, null))));
    }

    [Fact]
    public void TheAgeBarIsTheStalledFactsBar_PlusTheApplyDelay()
    {
        Assert.Equal(StandbyStalledFinding.ReplayLagSecondsThreshold, PostgresAlertEvaluator.ReplicationLagSeconds);
        Assert.Equal(DarlingPgStandbyBytesBar(), PostgresAlertEvaluator.ReplicationLagBytes);

        var delayed = new PostgresReplicationLagStandby("replica1", 11 * Gb, 400, PostgresReplicationLagSources.Primary, ApplyDelaySeconds: 600);
        Assert.Empty(PostgresAlertEvaluator.EvaluateReplicationLag(Read(delayed)));
        Assert.Single(PostgresAlertEvaluator.EvaluateReplicationLag(Read(delayed with { Seconds = 901 })));
    }

    private static long DarlingPgStandbyBytesBar() => PerformanceMonitor.Analysis.PostgresOutagePredictorThresholds.SlotRetainedWalWarningBytes;

    [Fact]
    public void AStandbyMissingFromTheNewestSamples_IsWarning_WhateverItsLastFigures()
    {
        var finding = Assert.Single(PostgresAlertEvaluator.EvaluateReplicationLag(Read(Primary(null, null, missing: true))));
        Assert.Equal(AlertSeverityLevel.Warning, finding.Severity);
        Assert.Contains("stalled or disconnected", finding.ShortMessage, System.StringComparison.Ordinal);
    }

    [Fact]
    public void OnTheStandbyItself_TheStalledFactsRuleApplies_BytesAboveZeroAndTheAge()
    {
        var own = new PostgresReplicationLagStandby("this standby", 4096, 400, PostgresReplicationLagSources.Standby);
        Assert.Single(PostgresAlertEvaluator.EvaluateReplicationLag(Read(own)));
        Assert.Empty(PostgresAlertEvaluator.EvaluateReplicationLag(Read(own with { Bytes = 0 })));
    }

    [Fact]
    public void ACloudWatchAge_NeedsABytesFigure_AndAReadWithNoSampleFiresNothing()
    {
        var replica = new PostgresReplicationLagStandby("db-replica-1", null, 900, PostgresReplicationLagSources.CloudWatch);
        Assert.Empty(PostgresAlertEvaluator.EvaluateReplicationLag(Read(replica)));
        Assert.Single(PostgresAlertEvaluator.EvaluateReplicationLag(Read(replica with { Bytes = 12 * Gb })));
        Assert.Empty(PostgresAlertEvaluator.EvaluateReplicationLag(new PostgresReplicationLagRead(PostgresReadStatus.NoSample, null, new[] { Primary(11 * Gb, 400) })));
    }

    [Fact]
    public void AuroraReplicaLagInMilliseconds_ReadsAsSeconds_AndReplicaLagIsAlreadySeconds()
    {
        Assert.Equal(2.8, DarlingPostgresAlertReadAdapter.CloudWatchLagSeconds("AuroraReplicaLag", 2800)!.Value, 6);
        Assert.Equal(3.0, DarlingPostgresAlertReadAdapter.CloudWatchLagSeconds("ReplicaLag", 3)!.Value, 6);
        Assert.Null(DarlingPostgresAlertReadAdapter.CloudWatchLagSeconds("AuroraReplicaLagMaximum", 5000));
    }
}
