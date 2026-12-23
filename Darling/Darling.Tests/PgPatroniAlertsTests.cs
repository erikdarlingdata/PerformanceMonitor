/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Alerting;
using Xunit;

namespace Darling.Tests;

/// <summary>#12875: what the two Patroni cluster alerts make of a snapshot.</summary>
public sealed class PgPatroniAlertsTests
{
    private static PostgresPatroniRead Read(bool paused, params PostgresPatroniMember[] members) =>
        new(PostgresReadStatus.Ok, DateTime.UtcNow, "main", paused, members);

    [Theory]
    [InlineData("leader", false)]
    [InlineData("standby_leader", false)]
    [InlineData("promoted", false)]
    [InlineData("replica", true)]
    [InlineData("sync_standby", true)]
    [InlineData(null, true)]
    public void NoLeader_FiresUnlessAMemberHoldsALeaderRole(string? role, bool fires) =>
        Assert.Equal(fires, PostgresAlertEvaluator.EvaluatePatroniNoLeader(Read(false, new PostgresPatroniMember("pg1", role, "running"))).Count == 1);

    [Theory]
    [InlineData("running", false)]
    [InlineData("streaming", false)]
    [InlineData("in archive recovery", false)]
    [InlineData("", false)]
    [InlineData(null, false)]
    [InlineData("creating replica", false)]
    [InlineData("initializing new cluster", false)]
    [InlineData("running custom bootstrap script", false)]
    [InlineData("starting after custom bootstrap", false)]
    [InlineData("stopped", true)]
    [InlineData("start failed", true)]
    [InlineData("starting", true)]
    public void MemberDown_FiresOnAStateThatIsNotUp(string? state, bool fires) =>
        Assert.Equal(fires, PostgresAlertEvaluator.EvaluatePatroniMemberDown(Read(false, new PostgresPatroniMember("pg2", "replica", state))).Count == 1);

    [Fact]
    public void PausedClusterSaysFailoverIsPaused_InBothMessages()
    {
        var member = new PostgresPatroniMember("pg2", "replica", "stopped");
        const string Sentence = "Failover is paused, so Patroni will not promote a replica.";
        Assert.EndsWith(Sentence, PostgresAlertEvaluator.EvaluatePatroniNoLeader(Read(true, member))[0].ShortMessage, StringComparison.Ordinal);
        Assert.EndsWith(Sentence, PostgresAlertEvaluator.EvaluatePatroniMemberDown(Read(true, member))[0].ShortMessage, StringComparison.Ordinal);
        Assert.DoesNotContain("paused", PostgresAlertEvaluator.EvaluatePatroniNoLeader(Read(false, member))[0].ShortMessage, StringComparison.Ordinal);
    }
}
