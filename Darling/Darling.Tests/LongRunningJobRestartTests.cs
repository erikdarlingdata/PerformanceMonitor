using System;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Notifications;
using Xunit;
using Harness = Darling.Tests.AlertEngineTests.Harness;

namespace Darling.Tests;

/// <summary>The Long-Running Job alert across a restart, with the alert history as the two stores answer it.</summary>
public sealed class LongRunningJobRestartTests
{
    private const string Metric = "Long-Running Job";

    /// <summary>The last slow job ends around a restart. A stale snapshot and a failed history read say nothing, then one clear goes out.</summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task AnAlertFromBeforeTheRestart_ClearsOnce(bool lite, bool firstHistoryReadFails)
    {
        var history = new SequenceAlertHistory(lite);
        var h = new Harness();
        h.Settings.LongRunningJobEnabled = true;
        var fails = false;
        h.OpenFireReader = (query, _) =>
        {
            if (query.MetricName != Metric)
            {
                return Task.FromResult(AlertHistoryStanding.Empty);
            }

            if (fails)
            {
                fails = false;
                throw new InvalidOperationException("history read failed");
            }

            return Task.FromResult(history.Answer(query));
        };
        h.Adapter.AnomalousJobs.Add(new AnomalousJobInfo
        {
            JobName = "Nightly ETL", JobId = "job-1", StartTime = h.Now.AddHours(-1),
            CurrentDurationSeconds = 3600, AvgDurationSeconds = 900, PercentOfAverage = 400,
        });
        await h.Build().EvaluateServerAsync(Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);
        history.Fire(h.Now, "told", 400);

        h.Adapter.AnomalousJobs.Clear();
        for (var restart = 0; restart < 2; restart++)
        {
            h.Now = h.Now.AddMinutes(1);
            var engine = h.Build();
            fails = firstHistoryReadFails;
            h.Adapter.SnapshotIsStale = true;
            var before = h.Resolutions.Count;
            await engine.EvaluateServerAsync(Harness.Snapshot());
            Assert.Equal(before, h.Resolutions.Count);

            h.Adapter.SnapshotIsStale = false;
            for (var check = 0; check < 3; check++)
            {
                h.Now = h.Now.AddMinutes(1);
                await engine.EvaluateServerAsync(Harness.Snapshot());
            }

            var clear = Assert.Single(h.Resolutions);
            Assert.Equal(Metric, clear.MetricName);
            Assert.False(clear.ReachedNobody);
            if (restart == 0)
            {
                history.Clears.Add(h.Now);
            }
        }
    }

    /// <summary>An alert that only a mute rule saw was announced to nobody, so its end is not announced after a restart.</summary>
    [Fact]
    public async Task AMutedAlertFromBeforeTheRestart_SendsNoClear()
    {
        var history = new SequenceAlertHistory(lite: false);
        var h = new Harness();
        h.Settings.LongRunningJobEnabled = true;
        history.Fire(h.Now.AddMinutes(-5), "muted", 400);
        h.OpenFireReader = (query, _) => Task.FromResult(query.MetricName == Metric ? history.Answer(query) : AlertHistoryStanding.Empty);

        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        Assert.Empty(h.Resolutions);
    }
}
