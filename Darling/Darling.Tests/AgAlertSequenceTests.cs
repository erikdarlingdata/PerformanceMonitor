using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>Darling's Availability Group alerts against <see cref="AgAlertSequenceModel"/>.</summary>
public sealed class AgAlertSequenceTests
{
    private sealed class App : AgAlertSequenceModel.IApp, IAlertDeliverer, IAlertResolutionSender
    {
        private readonly AgAlertSequenceModel.World _world;
        private readonly List<string> _sent = [];
        private DarlingSelfAlertEvaluator _evaluator;

        public App(AgAlertSequenceModel.World world)
        {
            _world = world;
            _evaluator = Build();
        }

        public bool KnowsSilence => false;

        public void Restart() => _evaluator = Build();

        public async Task<IReadOnlyList<string>> CheckReplicasAsync(IReadOnlyList<AgReplicaReading> readings)
        {
            await _evaluator.ApplyAgReplicaHealthAsync(1, "seq", readings, CancellationToken.None);
            return Taken();
        }

        public async Task<IReadOnlyList<string>> CheckDatabasesAsync(IReadOnlyList<AgDatabaseReading> readings)
        {
            await _evaluator.ApplyAgDatabaseHealthAsync(1, "seq", readings, CancellationToken.None);
            return Taken();
        }

        public Task DeliverAsync(AlertOutcome outcome, CancellationToken cancellationToken = default) =>
            DeliverAndReportAsync(outcome, cancellationToken);

        public Task<AlertDelivery?> DeliverAndReportAsync(AlertOutcome outcome, CancellationToken cancellationToken = default)
        {
            _sent.Add(AgAlertSequenceModel.Sent(outcome.MetricName, outcome.DetailText));
            if (!_world.SendFails || outcome.MetricName == AgAlertSequenceModel.Reconnected)
            {
                _world.History.Add(outcome.MetricName, _world.Now, outcome.Context, outcome.DetailText);
            }

            return Task.FromResult(_world.Delivery);
        }

        public Task DeliverResolutionAsync(
            AlertResolution resolution, AlertResolutionSendOptions? options = null, CancellationToken cancellationToken = default)
        {
            _sent.Add(AgAlertSequenceModel.Sent(resolution.Title, resolution.Message));
            _world.History.Add(resolution.Title, _world.Now, null, resolution.Message);
            return Task.CompletedTask;
        }

        private List<string> Taken()
        {
            var sent = _sent.ToList();
            _sent.Clear();
            return sent;
        }

        private DarlingSelfAlertEvaluator Build() => new(
            new DarlingSelfAlertTests.FakeSettings { CooldownMinutes = AgAlertSequenceModel.CooldownMinutes },
            this, _world.History, _ => _world.Muted,
            logger: new DarlingSelfAlertTests.CapturingLogger(), utcNow: () => _world.Now,
            connectionRefireMinutes: () => _world.RefireMinutes,
            notifyAgHealth: () => true,
            agLagAlertSeconds: () => _world.LagSeconds,
            agRedoQueueAlertKb: () => _world.RedoKb,
            agDisconnectRefireMinutes: () => _world.RefireMinutes);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public Task TheAlertsAgreeWithTheRules_OverLongSequences(bool replicas) =>
        AgAlertSequenceModel.AssertAgreesAsync(replicas, w => new App(w));

    [Theory]
    [InlineData(false, "NODE2:Lln NODE2:Lls NODE2:gone restart NODE2:Lln")]
    public async Task AnAlertThatEndsWhileTheServiceIsDown_StillSendsItsEnd(bool replicas, string steps) =>
        Assert.Null(await AgAlertSequenceModel.DifferenceAsync(steps, replicas, w => new App(w)));
}
