// Copyright (c) 2026 Erik Darling, Darling Data LLC
//
// Licensed under the MIT License. See LICENSE file in the project root for full license information.

using System;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Notifications;
using Xunit;
using static Darling.Tests.AlertEngineTests;

namespace Darling.Tests;

/// <summary>#12626: the rule "Mute This Alert" saves from a fired alert's text mutes the next identical alert, and no other.</summary>
public sealed class MuteThisAlertRoundTripTests
{
    /* What the mute dialogs save: the dimensions they pre-fill from the alert's text, in the boxes the metric shows. */
    private static MuteRule RuleFrom(AlertOutcome fired)
    {
        var seed = new AlertMuteContext { ServerName = fired.ServerName, MetricName = fired.MetricName };
        seed.PopulateFromDetailText(fired.DetailText, fired.MetricName);
        var jobs = fired.MetricName is "Failed Agent Job" or "Long-Running Job";
        return new MuteRule
        {
            ServerName = seed.ServerName,
            MetricName = seed.MetricName,
            DatabasePattern = jobs ? null : seed.DatabaseName,
            QueryTextPattern = jobs || fired.MetricName == "Deadlocks Detected" ? null : seed.SeedQueryTextPattern(t => t),
            WaitTypePattern = fired.MetricName == "Long-Running Query" ? seed.SeedWaitTypePattern(seed.SeedQueryTextPattern(t => t)) : null,
            JobNamePattern = jobs ? seed.JobName : null,
        };
    }

    /* The first fire of one harness under no rule, then the muted flag of the same fire shape under that rule. */
    private static async Task<bool> MutedByRuleFromFirstAlert(Action<Harness> first, Action<Harness> next, string metric)
    {
        var a = new Harness();
        first(a);
        await a.Build(withFailedJobsFetcher: true).EvaluateServerAsync(Harness.Snapshot());
        var rule = RuleFrom(a.Deliverer.Outcomes.Single(o => o.MetricName == metric));

        var b = new Harness { IsMuted = rule.Matches };
        next(b);
        await b.Build(withFailedJobsFetcher: true).EvaluateServerAsync(Harness.Snapshot());
        return b.Deliverer.Outcomes.Single(o => o.MetricName == metric).Muted;
    }

    private static Action<Harness> Blocking(params string[] databases) => h =>
    {
        h.Settings.BlockingEnabled = true;
        for (var i = 0; i < databases.Length; i++)
        {
            h.Adapter.Blocking.Add(BlockingRow(50 + i, database: databases[i]));
        }
    };

    private static Action<Harness> Deadlocks(params string[] databases) => h =>
    {
        h.Settings.DeadlockEnabled = true;
        h.Adapter.Deadlocks.AddRange(databases.Select(DeadlockRow));
    };

    private static Action<Harness> LongQueries(params (string Database, string Query)[] sessions) => h =>
    {
        h.Settings.LongRunningQueryEnabled = true;
        h.Adapter.LongRunning.AddRange(sessions.Select((s, i) => new LongRunningQueryInfo
        {
            SessionId = 70 + i,
            DatabaseName = s.Database,
            QueryText = s.Query,
            WaitType = "PAGEIOLATCH_SH",
            ElapsedSeconds = 3000 - i,
        }));
    };

    private static Action<Harness> FailedJobs(params string[] names) => h =>
    {
        h.Settings.FailedJobEnabled = true;
        h.FailedJobs.AddRange(names.Select((n, i) => new FailedJobInfo { JobName = n, JobId = n, RunDateTime = h.Now.AddMinutes(-5 - i) }));
    };

    private static Action<Harness> LongJobs(params string[] names) => h =>
    {
        h.Settings.LongRunningJobEnabled = true;
        h.Adapter.AnomalousJobs.AddRange(names.Select(n => new AnomalousJobInfo
        {
            JobName = n,
            JobId = n,
            StartTime = new DateTime(2026, 7, 1, 11, 0, 0),
            CurrentDurationSeconds = 3600,
            AvgDurationSeconds = 900,
            PercentOfAverage = 400
        }));
    };

    private const string Multiline = "SELECT COUNT(*)\r\nFROM   dbo.Users\r\nWHERE  Reputation > 1";

    [Fact]
    public async Task Blocking_TheSavedRule_MutesTheSameDatabaseOnly()
    {
        Assert.True(await MutedByRuleFromFirstAlert(Blocking("Sales"), Blocking("Sales"), "Blocking Detected"));
        Assert.False(await MutedByRuleFromFirstAlert(Blocking("Sales"), Blocking("Other"), "Blocking Detected"));
        Assert.False(await MutedByRuleFromFirstAlert(Blocking("Sales"), Blocking("Sales", "Other"), "Blocking Detected"));
    }

    [Fact]
    public async Task Deadlocks_TheSavedRule_MutesTheSameDatabaseOnly()
    {
        Assert.True(await MutedByRuleFromFirstAlert(Deadlocks("Sales"), Deadlocks("Sales"), "Deadlocks Detected"));
        Assert.False(await MutedByRuleFromFirstAlert(Deadlocks("Sales"), Deadlocks("Other"), "Deadlocks Detected"));
        Assert.False(await MutedByRuleFromFirstAlert(Deadlocks("Sales"), Deadlocks("Sales", "Other"), "Deadlocks Detected"));
    }

    [Fact]
    public async Task LongRunningQuery_WithLineBreaksAndAWaitType_IsMutedByItsOwnRuleOnly()
    {
        var mine = LongQueries(("Sales", Multiline));
        Assert.True(await MutedByRuleFromFirstAlert(mine, mine, "Long-Running Query"));
        Assert.False(await MutedByRuleFromFirstAlert(mine, LongQueries(("Other", Multiline)), "Long-Running Query"));
        Assert.False(await MutedByRuleFromFirstAlert(mine, LongQueries(("Sales", "SELECT 2")), "Long-Running Query"));
        Assert.False(await MutedByRuleFromFirstAlert(mine, LongQueries(("Sales", Multiline), ("Sales", "SELECT 2")), "Long-Running Query"));
    }

    [Fact]
    public async Task FailedJob_TheSavedRule_NamesTheFirstJobAndLeavesOthersAlerting()
    {
        Assert.True(await MutedByRuleFromFirstAlert(FailedJobs("Nightly ETL"), FailedJobs("Nightly ETL"), "Failed Agent Job"));
        Assert.False(await MutedByRuleFromFirstAlert(FailedJobs("Nightly ETL"), FailedJobs("Backups"), "Failed Agent Job"));
        Assert.False(await MutedByRuleFromFirstAlert(FailedJobs("Nightly ETL"), FailedJobs("Nightly ETL", "Backups"), "Failed Agent Job"));
    }

    [Fact]
    public async Task LongRunningJob_TheSavedRule_NamesTheJobFromTheHeading()
    {
        var two = LongJobs("Nightly ETL", "Backups");
        var a = new Harness();
        two(a);
        await a.Build().EvaluateServerAsync(Harness.Snapshot());
        var rule = RuleFrom(Assert.Single(a.Deliverer.Outcomes));
        Assert.Equal("Nightly ETL", rule.JobNamePattern);

        Assert.True(await MutedByRuleFromFirstAlert(LongJobs("Nightly ETL"), LongJobs("Nightly ETL"), "Long-Running Job"));
        Assert.False(await MutedByRuleFromFirstAlert(LongJobs("Nightly ETL"), LongJobs("Backups"), "Long-Running Job"));
    }

    [Fact]
    public async Task AnAlertsStoredText_IsCoveredOnlyWhenEveryEventInItIs()
    {
        var a = new Harness();
        Blocking("Sales", "Other")(a);
        await a.Build().EvaluateServerAsync(Harness.Snapshot());
        var fired = Assert.Single(a.Deliverer.Outcomes);
        var row = new AlertMuteContext { ServerName = fired.ServerName, MetricName = fired.MetricName };
        row.PopulateFromDetailText(fired.DetailText, fired.MetricName);

        Assert.False(new MuteRule { DatabasePattern = "Sales" }.Matches(row));
        Assert.True(new MuteRule { QueryTextPattern = "UPDATE Users SET x" }.Matches(row));
    }
}
