// Copyright (c) 2026 Erik Darling, Darling Data LLC
//
// Licensed under the MIT License. See LICENSE file in the project root for full license information.

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;
using Xunit;
using static Darling.Tests.AlertEngineTests;

namespace Darling.Tests;

/// <summary>#14630: an alert row's text names its database, query, job or wait type, so the rule the mute form makes from it
/// mutes that subject and no other.</summary>
public sealed class AlertRowMuteFormTests
{
    private const string FirstQuery = "SELECT COUNT(*)\r\nFROM   dbo.Users\r\nWHERE  Reputation > 1";

    private static async Task<AlertOutcome> Fire(Action<Harness> arrange, string metric, MuteRule? rule = null)
    {
        var h = new Harness();
        if (rule is not null)
        {
            h.IsMuted = rule.Matches;
        }

        arrange(h);
        await h.Build(withFailedJobsFetcher: true).EvaluateServerAsync(Harness.Snapshot());
        return Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == metric);
    }

    /* The values the form pre-fills from a row's stored text. */
    private static MuteRule RuleFrom(string? detailText, string serverName, string metric)
    {
        var seed = new AlertMuteContext { ServerName = serverName, MetricName = metric };
        seed.PopulateFromDetailText(detailText, metric);
        var query = seed.SeedQueryTextPattern(t => t);
        return new MuteRule
        {
            ServerName = serverName,
            MetricName = metric,
            DatabasePattern = seed.DatabaseName,
            QueryTextPattern = query,
            WaitTypePattern = seed.SeedWaitTypePattern(query),
            JobNamePattern = seed.JobName,
        };
    }

    private static Action<Harness> SevereErrors(params string[] databases) => h =>
    {
        h.Settings.SevereErrorEnabled = true;
        h.Adapter.SevereErrors.AddRange(databases.Select((d, i) => new SevereErrorEventInfo(
            h.Now.AddMinutes(-6 - i), 824, 24, 2, "I/O error", d, h.Now.AddMinutes(-4))));
    };

    [Fact]
    public async Task SevereError_InOneDatabase_GivesTheFormThatDatabase()
    {
        var one = await Fire(SevereErrors("Sales", "Sales"), AlertEngine.SevereErrorMetric);
        var rule = RuleFrom(one.DetailText, one.ServerName, one.MetricName);

        Assert.Equal("Sales", rule.DatabasePattern);
        Assert.True((await Fire(SevereErrors("Sales"), one.MetricName, rule)).Muted);
        Assert.False((await Fire(SevereErrors("Other"), one.MetricName, rule)).Muted);
    }

    /* A row without a database name counts against the single database, as it does in the mute context. */
    [Theory]
    [InlineData("Other")]
    [InlineData("")]
    public async Task SevereError_NotInOneDatabaseOnly_GivesTheFormNoDatabase(string second)
    {
        var fired = await Fire(SevereErrors("Sales", second), AlertEngine.SevereErrorMetric);

        Assert.Null(RuleFrom(fired.DetailText, fired.ServerName, fired.MetricName).DatabasePattern);
    }

    /* One event per name. The name is the event's database, or its job for the two job alerts. */
    private static Action<Harness> Events(string metric, params string[] names) => h =>
    {
        foreach (var name in names)
        {
            switch (metric)
            {
                case "Long-Running Query":
                    h.Settings.LongRunningQueryEnabled = true;
                    h.Adapter.LongRunning.Add(new LongRunningQueryInfo
                    {
                        SessionId = name == "Sales" ? 70 : 71,
                        DatabaseName = name,
                        QueryText = name == "Sales" ? FirstQuery : "SELECT 2",
                        QueryHash = name == "Sales" ? "0x00000000000000A1" : "0x00000000000000B2",
                        ElapsedSeconds = 3000,
                    });
                    break;
                case "Version Store (PVS)":
                    h.Settings.PvsEnabled = true;
                    h.Adapter.PvsDatabases.Add(new PvsPressureInfo
                    {
                        DatabaseName = name, PvsSizeMb = 6144, DatabaseDataSizeMb = 10240, NewestSampleUtc = h.Now.AddMinutes(-5)
                    });
                    break;
                case "Database File Growth":
                    h.Settings.FileGrowthEnabled = true;
                    h.Adapter.Files.Add(new DatabaseFileGrowthInfo
                    {
                        DatabaseName = name, FileName = "data1", PhysicalName = @"D:\data\" + name + ".mdf", FileTypeDesc = "ROWS",
                        TotalSizeMb = 90_000, GrowthMb = 20_480, GrowthWindowMinutes = 60,
                        VolumeMountPoint = @"D:\", VolumeTotalMb = 4_000_000, VolumeFreeMb = 3_000_000,
                        ObservedAtUtc = h.Now.AddMinutes(-5)
                    });
                    break;
                case "Failed Agent Job":
                    h.Settings.FailedJobEnabled = true;
                    h.FailedJobs.Add(new FailedJobInfo { JobName = name, JobId = name, RunDateTime = h.Now.AddMinutes(-5) });
                    break;
                case "Long-Running Job":
                    h.Settings.LongRunningJobEnabled = true;
                    h.Adapter.AnomalousJobs.Add(new AnomalousJobInfo
                    {
                        JobName = name, JobId = name, StartTime = new DateTime(2026, 7, 1, 11, 0, 0),
                        CurrentDurationSeconds = 3600, AvgDurationSeconds = 900, PercentOfAverage = 400
                    });
                    break;
                default:
                    throw new ArgumentOutOfRangeException(nameof(metric), metric, "no events for this metric");
            }
        }
    };

    [Theory]
    [InlineData("Long-Running Query")]
    [InlineData("Version Store (PVS)")]
    [InlineData("Database File Growth")]
    [InlineData("Failed Agent Job")]
    [InlineData("Long-Running Job")]
    public async Task APerEventRow_GivesARuleThatMutesItsOwnEventOnly(string metric)
    {
        var fired = await Fire(Events(metric, "Sales", "Other"), metric);
        var rows = PerEventNotification.Split(fired.Context!, maxPerCycle: 5);
        Assert.Equal(2, rows.Count);

        foreach (var row in rows)
        {
            var rule = RuleFrom(PerEventNotification.DetailText(fired.Context!, fired.DetailText, row), fired.ServerName, metric);
            var own = metric.EndsWith("Job", StringComparison.Ordinal) ? rule.JobNamePattern : rule.DatabasePattern;
            Assert.Contains(own, new[] { "Sales", "Other" });
            Assert.Equal(metric == "Long-Running Query", rule.QueryTextPattern is not null);

            Assert.True((await Fire(Events(metric, own!), metric, rule)).Muted);
            Assert.False((await Fire(Events(metric, own == "Sales" ? "Other" : "Sales"), metric, rule)).Muted);
        }

        /* The summary card names these facts in its own items, so its incident blocks do not repeat them. */
        var incidentBlocks = fired.Context!.Details.Where(d => d.Heading.StartsWith("Incident", StringComparison.Ordinal)).ToList();
        Assert.Equal(2, incidentBlocks.Count);
        Assert.DoesNotContain(incidentBlocks.SelectMany(d => d.Fields), f => f.Item1 is "Database" or "Query" or "Job Name");
    }

    private static Action<Harness> PoisonWait(string waitType) => h =>
    {
        h.Settings.PoisonWaitEnabled = true;
        h.Adapter.PoisonWaits.Add(new PoisonWaitAccumulation(waitType, 6_000_000, 100, 10, h.Now.AddMinutes(-5)));
    };

    [Fact]
    public async Task PoisonWait_GivesTheFormItsWaitType()
    {
        var fired = await Fire(PoisonWait("THREADPOOL"), "Poison Wait");
        var rule = RuleFrom(fired.DetailText, fired.ServerName, fired.MetricName);

        Assert.Equal("THREADPOOL", rule.WaitTypePattern);
        Assert.True((await Fire(PoisonWait("THREADPOOL"), "Poison Wait", rule)).Muted);
        Assert.False((await Fire(PoisonWait("RESOURCE_SEMAPHORE"), "Poison Wait", rule)).Muted);
    }

    [Fact]
    public void WaitPileup_GivesTheFormItsWaitType()
    {
        var context = new AlertContext();
        context.Details.Add(AlertContextBuilders.BuildWaitPileupItem(
            new WaitPileupEvaluator.Finding("PAGEIOLATCH_SH", AlertSeverityLevel.Warning, 12, 14, 10, 5, 4, new DateTime(2026, 7, 1, 12, 0, 0)),
            detail: null));

        var rule = RuleFrom(AlertContextBuilders.ContextToDetailText(context), "srv", WaitPileupEvaluator.MetricName);

        Assert.Equal("PAGEIOLATCH_SH", rule.WaitTypePattern);
    }
}
