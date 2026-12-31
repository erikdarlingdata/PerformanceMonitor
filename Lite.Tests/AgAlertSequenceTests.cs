using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Darling.Tests;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>Lite's Availability Group alerts against <see cref="AgAlertSequenceModel"/>.</summary>
public sealed class AgAlertSequenceTests
{
    private const int ServerId = 7;

    /// <summary>Does what the alert sweep in MainWindow does around the evaluator.</summary>
    private sealed class App : AgAlertSequenceModel.IApp
    {
        private readonly AgAlertSequenceModel.World _world;
        private AgAlertEvaluator _evaluator;

        public App(AgAlertSequenceModel.World world)
        {
            _world = world;
            _evaluator = Build();
        }

        public bool KnowsSilence => true;

        public void Restart() => _evaluator = Build();

        public async Task<IReadOnlyList<string>> CheckReplicasAsync(IReadOnlyList<AgReplicaReading> readings)
        {
            await _evaluator.SeedReplicasAsync(ServerId, readings);
            return Send(_evaluator.EvaluateReplicas(
                ServerId, readings, _world.RefireMinutes > 0 ? TimeSpan.FromMinutes(_world.RefireMinutes) : null));
        }

        public async Task<IReadOnlyList<string>> CheckDatabasesAsync(IReadOnlyList<AgDatabaseReading> readings)
        {
            await _evaluator.SeedStandingAsync(ServerId, readings, _world.LagSeconds, _world.RedoKb);
            return Send(_evaluator.EvaluateDatabases(
                ServerId, readings, _world.LagSeconds, _world.RedoKb, TimeSpan.FromMinutes(_world.RefireMinutes)));
        }

        private List<string> Send(List<AgAlert> alerts)
        {
            var sent = new List<string>();
            foreach (var alert in alerts)
            {
                var pastEvent = alert.IsResolution || alert.MetricName == AgAlertSequenceModel.Failover;
                if (_world.Silenced ? pastEvent : alert.IsResolution || !_world.SendFails)
                {
                    _world.History.Add(alert.MetricName, _world.Now, alert.Context, alert.DetailText);
                }

                if (_world.Silenced)
                {
                    _evaluator.NoteSuppressed(alert);
                    continue;
                }

                sent.Add(AgAlertSequenceModel.Sent(alert.MetricName, alert.DetailText));
                _evaluator.NoteSent(alert, _world.Delivery, TimeSpan.FromMinutes(AgAlertSequenceModel.CooldownMinutes));
            }

            return sent;
        }

        private AgAlertEvaluator Build() => new(() => _world.Now, _world.History);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public Task TheAlertsAgreeWithTheRules_OverLongSequences(bool replicas) =>
        AgAlertSequenceModel.AssertAgreesAsync(replicas, w => new App(w));

    [Theory]
    [InlineData(false, "NODE2:Lln NODE2:Lls NODE2:gone restart NODE2:Lln")]
    [InlineData(true, "NODE2:SC NODE2:SD refire:30 silence restart silence NODE2:SC")]
    [InlineData(false, "NODE2:Hln refire:30 silence pass:30 refire:0 silence pass:1")]
    public async Task AnAlertEndsOnce_AndIsNotRepeated_OverARestartOrASilence(bool replicas, string steps) =>
        Assert.Null(await AgAlertSequenceModel.DifferenceAsync(steps, replicas, w => new App(w)));
}
