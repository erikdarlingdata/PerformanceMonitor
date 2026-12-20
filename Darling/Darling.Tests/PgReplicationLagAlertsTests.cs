/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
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

        var delayed = new PostgresReplicationLagStandby("replica1", 11 * Gb, 400, PostgresReplicationLagSources.Primary, ApplyDelaySeconds: 600);
        Assert.Empty(PostgresAlertEvaluator.EvaluateReplicationLag(Read(delayed)));
        Assert.Single(PostgresAlertEvaluator.EvaluateReplicationLag(Read(delayed with { Seconds = 901 })));
    }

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
        /* #12303: the writer target collects only the cluster maximum, in milliseconds. */
        Assert.Equal(5.0, DarlingPostgresAlertReadAdapter.CloudWatchLagSeconds("AuroraReplicaLagMaximum", 5000)!.Value, 6);
        Assert.Null(DarlingPostgresAlertReadAdapter.CloudWatchLagSeconds("FreeStorageSpace", 5000));
    }

    [Fact]
    public void AnAuroraClusterMaximumOverThirtySeconds_IsWarning_NamingTheCluster_AndHalfASecondIsSilent()
    {
        var cluster = new PostgresReplicationLagStandby("aurora-prod", null, 45, PostgresReplicationLagSources.AuroraCluster);
        var finding = Assert.Single(PostgresAlertEvaluator.EvaluateReplicationLag(Read(cluster)));
        Assert.Equal(AlertSeverityLevel.Warning, finding.Severity);
        Assert.Equal("aurora-prod", finding.Subject);
        Assert.Contains("most-lagged reader of cluster aurora-prod", finding.ShortMessage, System.StringComparison.Ordinal);

        Assert.Empty(PostgresAlertEvaluator.EvaluateReplicationLag(Read(cluster with { Seconds = 0.5 })));
        Assert.Empty(PostgresAlertEvaluator.EvaluateReplicationLag(Read(cluster with { Seconds = 29.9 })));
        Assert.Single(PostgresAlertEvaluator.EvaluateReplicationLag(Read(cluster with { Seconds = PostgresAlertEvaluator.AuroraReplicaLagSeconds })));
    }

    [Fact]
    public void AnAuroraReaderOverThirtySeconds_IsWarning_WithNoByteFigure()
    {
        var reader = new PostgresReplicationLagStandby("reader-1", null, 45, PostgresReplicationLagSources.Aurora);
        var finding = Assert.Single(PostgresAlertEvaluator.EvaluateReplicationLag(Read(reader)));
        Assert.Equal("reader-1", finding.Subject);
        Assert.Contains("Aurora reader reader-1", finding.ShortMessage, System.StringComparison.Ordinal);
    }

    [Fact]
    public void APlainRdsReplicaAge_WithNoBytes_StaysSilent_WhateverItsAge()
    {
        Assert.Empty(PostgresAlertEvaluator.EvaluateReplicationLag(Read(new PostgresReplicationLagStandby("db-replica-1", null, 900, PostgresReplicationLagSources.CloudWatch))));
    }

    private static readonly System.DateTime s_first = new(2026, 12, 20, 12, 0, 0, System.DateTimeKind.Utc);

    private static readonly string[] s_noSubjects = [];

    /// <summary>One collection through the host's gate with this alert's counts: the standby is breaching or not, at the nth collection, and the open subjects come back.</summary>
    private static HashSet<string> Collect(ConcurrentDictionary<string, (PersistenceState State, System.DateTime? LastSampleUtc)> gate, int collection, bool breaching)
    {
        var subjects = breaching
            ? PostgresAlertEvaluator.EvaluateReplicationLag(Read(Primary(11 * Gb, 400))).Select(f => f.Subject).ToHashSet()
            : new HashSet<string>(s_noSubjects);
        return DarlingWorker.PgGateObserve(
            gate, "1|lag|", s_first.AddMinutes(collection), subjects,
            PostgresAlertEvaluator.ReplicationLagBreachSamples, PostgresAlertEvaluator.ReplicationLagClearSamples);
    }

    [Fact]
    public void OneBreachingSampleDoesNotFire_ThreeDo_AndOneDipDoesNotClearButTwoDo()
    {
        Assert.Equal(StandbyStalledFinding.PersistSamples, PostgresAlertEvaluator.ReplicationLagBreachSamples);
        var gate = new ConcurrentDictionary<string, (PersistenceState State, System.DateTime? LastSampleUtc)>();
        Assert.Empty(Collect(gate, 1, true));
        Assert.Empty(Collect(gate, 2, true));
        /* The same collection seen again is not another one. */
        Assert.Empty(Collect(gate, 2, true));
        Assert.Single(Collect(gate, 3, true));

        /* One dip leaves the alert open. */
        Assert.Single(Collect(gate, 4, false));
        Assert.Single(Collect(gate, 5, true));
        Assert.Single(Collect(gate, 6, false));
        /* The second dip in a row closes it. */
        Assert.Empty(Collect(gate, 7, false));
        Assert.Empty(gate);
    }

    [Fact]
    public void ABreachThatNeverReachesThreeInARow_LeavesNothingBehind()
    {
        var gate = new ConcurrentDictionary<string, (PersistenceState State, System.DateTime? LastSampleUtc)>();
        Assert.Empty(Collect(gate, 1, true));
        Assert.Empty(Collect(gate, 2, true));
        Assert.Empty(Collect(gate, 3, false));
        Assert.Empty(gate);
    }
}
