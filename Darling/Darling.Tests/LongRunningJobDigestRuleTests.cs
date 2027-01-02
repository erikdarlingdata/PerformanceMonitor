// Copyright (c) 2026 Erik Darling, Darling Data LLC
//
// Licensed under the MIT License. See LICENSE file in the project root for full license information.

using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Notifications;
using Xunit;
using Harness = Darling.Tests.AlertEngineTests.Harness;

namespace Darling.Tests;

/// <summary>#14633: a digest rule that names one slow job holds that job and no other.</summary>
public sealed class LongRunningJobDigestRuleTests
{
    private const string HeldJob = "Index Rebuild";
    private const string PagedJob = "Nightly ETL";

    private static readonly MuteRule Rule = new()
    {
        Action = MuteRuleActions.Digest, MetricName = "Long-Running Job", JobNamePattern = HeldJob, Reason = "known slow",
    };

    /* The held job is the worst one, so it ranks first. */
    private static (Harness Harness, AlertEngine Engine) TwoSlowJobs()
    {
        var h = new Harness();
        h.Settings.LongRunningJobEnabled = true;
        foreach (var (name, percent) in new[] { (HeldJob, 900m), (PagedJob, 400m) })
        {
            h.Adapter.AnomalousJobs.Add(new AnomalousJobInfo
            {
                JobName = name, JobId = name, StartTime = h.Now.AddHours(-1),
                CurrentDurationSeconds = 3600, AvgDurationSeconds = 900, PercentOfAverage = percent,
            });
        }

        var engine = new AlertEngine(
            h.Settings, h.Adapter, h.StateStore, h.Deliverer, _ => false,
            resolutionCallback: (resolution, _) =>
            {
                h.Resolutions.Add(resolution);
                return Task.CompletedTask;
            },
            utcNow: () => h.Now,
            digestWindowReason: context => Rule.MatchesDigestAt(context, h.Now) ? Rule.DigestHoldReason() : null);
        return (h, engine);
    }

    [Fact]
    public async Task ARuleForTheWorstJob_HoldsThatJob_AndTheOtherOnePages_OnEveryCooldown()
    {
        var (h, engine) = TwoSlowJobs();

        for (var round = 0; round < 2; round++)
        {
            h.Deliverer.Outcomes.Clear();
            await engine.EvaluateServerAsync(Harness.Snapshot());

            Assert.Equal(2, h.Deliverer.Outcomes.Count);
            var paged = Assert.Single(h.Deliverer.Outcomes, o => o.Hold is null);
            Assert.Equal(400d, paged.NumericCurrentValue);
            Assert.Contains(paged.Context!.Details, d => d.Heading == PagedJob);
            Assert.DoesNotContain(paged.Context!.Details, d => d.Heading == HeldJob);
            var held = Assert.Single(h.Deliverer.Outcomes, o => o.Hold is not null);
            Assert.False(held.Muted);
            Assert.Equal(900d, held.NumericCurrentValue);
            Assert.Contains(held.Context!.Details, d => d.Heading == HeldJob);
            Assert.DoesNotContain(held.Context!.Details, d => d.Heading == PagedJob);

            h.Now = h.Now.AddMinutes(1);
            await engine.EvaluateServerAsync(Harness.Snapshot());
            Assert.Equal(2, h.Deliverer.Outcomes.Count);

            h.Now = h.Now.AddMinutes(h.Settings.CooldownMinutes);
        }
    }

    [Fact]
    public async Task WhenTheHeldAndThePagedJobEnd_TheClearComesOnce()
    {
        var (h, engine) = TwoSlowJobs();
        await engine.EvaluateServerAsync(Harness.Snapshot());

        h.Adapter.AnomalousJobs.RemoveAll(j => j.JobName == PagedJob);
        h.Now = h.Now.AddMinutes(1);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Empty(h.Resolutions);

        h.Adapter.AnomalousJobs.Clear();
        for (var check = 0; check < 3; check++)
        {
            h.Now = h.Now.AddMinutes(1);
            await engine.EvaluateServerAsync(Harness.Snapshot());
        }

        var clear = Assert.Single(h.Resolutions);
        Assert.Equal("Long-Running Job", clear.MetricName);
        Assert.False(clear.ReachedNobody);
    }
}
