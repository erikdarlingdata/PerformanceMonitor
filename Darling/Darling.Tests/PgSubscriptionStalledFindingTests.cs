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
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12101: <c>PG_SUBSCRIPTION_STALLED</c>. The analysis result counts the subscriptions <c>get_pg_subscriptions</c> shows as having no apply worker or as having errors in
/// the window, and a healthy or a deliberately disabled subscription does not count.
/// </summary>
public sealed class PgSubscriptionStalledFindingTests
{
    private static readonly DateTime s_now = new(2026, 12, 1, 12, 0, 0, DateTimeKind.Utc);

    private static DarlingPgSubscriptionReader.PgSubscriptionRow Row(
        string name, bool? enabled = true, long? applyPid = 4242, long? applyErrors = 0, long? syncErrors = 0, string database = "app") =>
        new(database, name, enabled, applyPid, 0, null, null, null, null, 1.5, applyErrors, syncErrors, null, s_now, 12);

    private static Dictionary<string, Fact> Lookup(Fact fact) => new(StringComparer.Ordinal) { [fact.Key] = fact };

    [Fact]
    public void AnEnabledSubscriptionWithNoApplyWorker_Fires()
    {
        var decision = PgTargetSubscriptionStalledFinding.Decide([Row("healthy"), Row("orders_sub", applyPid: null)]);

        Assert.NotNull(decision);
        Assert.Equal(1, decision!.NoWorker);
        var fact = PgTargetSubscriptionStalledFinding.ToFact(decision, serverId: 7);
        Assert.Equal(PgTargetFactKeys.SubscriptionStalled, fact.Key);
        Assert.Equal(1, fact.Value);
        Assert.Equal(7, fact.ServerId);
        Assert.Equal("orders_sub", fact.ObjectName);
        Assert.Equal("app", fact.DatabaseName);
        Assert.Equal(1, fact.Metadata[PgTargetAdvice.SubscriptionNoWorkerKey]);
    }

    [Fact]
    public void ApplyErrorsInTheWindow_Fire_EvenWithAWorkerRunning()
    {
        var decision = PgTargetSubscriptionStalledFinding.Decide([Row("orders_sub", applyErrors: 3)]);

        Assert.NotNull(decision);
        Assert.Equal(0, decision!.NoWorker);
        Assert.Equal(3, decision.ApplyErrors);
        Assert.Equal(0, decision.SyncErrors);
    }

    [Fact]
    public void SyncErrorsInTheWindow_Fire()
    {
        var decision = PgTargetSubscriptionStalledFinding.Decide([Row("orders_sub", syncErrors: 2)]);

        Assert.NotNull(decision);
        Assert.Equal(2, decision!.SyncErrors);
        Assert.Equal(0, decision.ApplyErrors);
    }

    [Fact]
    public void ADisabledSubscriptionWithErrors_Fires_AndADisabledOneWithoutErrorsDoesNot()
    {
        /* disable_on_error turns the subscription off on the error that stalled it, so the errors still count. */
        var errored = PgTargetSubscriptionStalledFinding.Decide([Row("orders_sub", enabled: false, applyPid: null, applyErrors: 1)]);
        Assert.NotNull(errored);
        Assert.Equal(0, errored!.NoWorker);

        Assert.Null(PgTargetSubscriptionStalledFinding.Decide([Row("paused", enabled: false, applyPid: null)]));
    }

    [Fact]
    public void AHealthySubscription_AnOldServerWithNoCounters_OrNoSubscription_DoesNotFire()
    {
        Assert.Null(PgTargetSubscriptionStalledFinding.Decide([Row("a"), Row("b", enabled: null)]));
        /* Below PostgreSQL 15 the error counters are NULL, which is no errors. */
        Assert.Null(PgTargetSubscriptionStalledFinding.Decide([Row("a", applyErrors: null, syncErrors: null)]));
        Assert.Null(PgTargetSubscriptionStalledFinding.Decide([]));
    }

    [Fact]
    public void SeveralStalledSubscriptions_AreCountedOnce_WithTheFirstNamed()
    {
        var decision = PgTargetSubscriptionStalledFinding.Decide(
            [Row("a_sub", applyPid: null), Row("b_sub", applyErrors: 4, syncErrors: 1), Row("c_sub")]);

        var fact = PgTargetSubscriptionStalledFinding.ToFact(decision!, serverId: 7);
        Assert.Equal(2, fact.Value);
        Assert.Equal("a_sub", fact.ObjectName);
        Assert.Equal(1, fact.Metadata[PgTargetAdvice.SubscriptionNoWorkerKey]);
        /* #13479: the errors are b_sub's, so they do not stand beside a_sub. */
        Assert.Equal(0, fact.Metadata[PgTargetAdvice.SubscriptionApplyErrorsKey]);
        Assert.Equal(0, fact.Metadata[PgTargetAdvice.SubscriptionSyncErrorsKey]);
    }

    [Fact]
    public void TheFactScoresPastTheOrdinaryLine_AndTheAdviceNamesTheReadsToMakeNext()
    {
        var fact = PgTargetSubscriptionStalledFinding.ToFact(
            PgTargetSubscriptionStalledFinding.Decide([Row("orders_sub", applyPid: null, applyErrors: 3), Row("b_sub", syncErrors: 1)])!, 7);

        Assert.Equal(PgTargetScorer.SubscriptionStalledSeverity, PgTargetScorer.ScoreBase(fact));
        Assert.True(PgTargetScorer.SubscriptionStalledSeverity > 0.5);
        Assert.False(PgTargetFactKeys.IsConfigAdvisoryRoot(PgTargetFactKeys.SubscriptionStalled));
        Assert.Null(PgTargetFactKeys.ConfigPgSettingName(PgTargetFactKeys.SubscriptionStalled));

        var advice = PgTargetAdvice.Compose(fact.Key, Lookup(fact));
        Assert.NotNull(advice);
        Assert.Contains("Subscription orders_sub in database app", advice!.Headline);
        Assert.Contains("no apply worker", advice.Headline);
        Assert.Contains("3 apply errors", advice.Headline);
        Assert.DoesNotContain("table-sync error", advice.Headline);
        Assert.Contains("1 more is also affected", advice.Headline);
        Assert.Contains("get_pg_subscriptions", advice.Remediation);

        Assert.NotNull(PgTargetAdvice.Static(PgTargetFactKeys.SubscriptionStalled));
        Assert.Contains(PgTargetToolRecommendations.GetForKey(PgTargetFactKeys.SubscriptionStalled)!, r => r.Tool == "get_pg_replication_slots");
    }

    [Fact]
    public void TheViewerGrid_ListsStalledFirst_AndLeavesAnUnreadCounterBlankNotZero()
    {
        var rows = PgDisplay.Subscriptions(
            [Row("b_ok"), Row("a_old", applyErrors: null, syncErrors: null), Row("z_stuck", applyPid: null, applyErrors: 2)]);

        Assert.Equal(["z_stuck", "a_old", "b_ok"], rows.ConvertAll(r => r.SubscriptionName!));
        Assert.True(rows[0].IsStalled);
        Assert.False(rows[1].IsStalled);
        Assert.Equal("no worker", rows[0].State);
        Assert.Equal("", rows[1].ApplyErrors);
        Assert.Equal("", rows[1].SyncErrors);
        Assert.NotEqual("", rows[2].ApplyErrors);
    }
}
