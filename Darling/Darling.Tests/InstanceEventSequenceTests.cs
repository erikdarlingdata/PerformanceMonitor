using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Notifications;
using Xunit;
using Harness = Darling.Tests.AlertEngineTests.Harness;

namespace Darling.Tests;

/// <summary>
/// Runs long fixed-seed event sequences through the Instance Restarted and Memory Dumps checks of the real <see cref="AlertEngine"/>,
/// with the real judges over the saved state rows, and through a small model of their rules in docs/alerts.md.
/// </summary>
public sealed class InstanceEventSequenceTests
{
    private const int FirstSeed = 7301;
    private const int Sequences = 300;
    private const int Steps = 120;

    private sealed class World
    {
        public DateTime Now;
        public bool Failing, Muted, Suppressed, Off;
        public string SendResult => Muted ? "muted" : Failing ? "failed" : "told";
    }

    /// <summary>The rules for one of the two alerts.</summary>
    private sealed class Model(string metric, TimeSpan cooldown)
    {
        private (DateTime At, string Severity)? _record;
        private DateTime _next, _lastFailure;
        private int _failures;

        public void Happens(DateTime at, string severity)
        {
            /* A new event does not wait for the retry of an older one. */
            _record = (at, severity);
            Restart();
        }

        /* The docs do not say it: a failover or a smaller dump list replaces a record that nobody was told about. */
        public void Replaced() => _record = null;

        public string? Check(World w)
        {
            /* The docs do not say it: an event that is still fresh when the silence or the switch-off ends is sent then. */
            if (w.Off || w.Suppressed || _record is not { } last || w.Now - last.At > TimeSpan.FromMinutes(15) || w.Now < _next)
            {
                return null;
            }

            if (w.SendResult == "failed")
            {
                /* A send that reaches nobody is tried again after 1, 2, 4 ... minutes, never later than the cooldown. */
                _failures = w.Now - _lastFailure > 2 * cooldown ? 1 : _failures + 1;
                var wait = TimeSpan.FromMinutes(Math.Pow(2, Math.Min(_failures - 1, 10)));
                (_next, _lastFailure) = (w.Now + (wait < cooldown ? wait : cooldown), w.Now);
            }
            else
            {
                _record = null;
                (_next, _failures) = (default, 0);
            }

            return $"{metric} {w.SendResult} {last.Severity}";
        }

        public void Restart() => (_next, _lastFailure, _failures) = (default, default, 0);
    }

    /// <summary>The fake adapter with an instance event read that can fail.</summary>
    internal class FailingInstanceEventRead : DispatchProxy
    {
        public IAlertReadAdapter Inner { get; set; } = null!;
        public bool Fails { get; set; }

        protected override object? Invoke(MethodInfo? method, object?[]? args) =>
            Fails && method!.Name == nameof(IAlertReadAdapter.GetInstanceEventsAsync)
                ? Task.FromException<InstanceEventInfo>(new InvalidOperationException("instance event read failed"))
                : method!.Invoke(Inner, args);
    }

    private readonly record struct Step(string Do, int Arg = 0)
    {
        public override string ToString() => $"{Do}:{Arg}";
    }

    private static List<Step> Generate(int seed)
    {
        var random = new Random(seed);
        int Pick(params int[] values) => values[random.Next(values.Length)];
        var steps = new List<Step>();
        while (steps.Count < Steps)
        {
            switch (random.Next(20))
            {
                case < 3: steps.Add(new Step("sqlrestart")); break;
                case 3: steps.Add(new Step("failover")); break;
                case < 7: steps.Add(new Step("dump", Pick(1, 1, 1, 3))); break;
                case 7: steps.Add(new Step("cleanup")); break;
                case < 12: steps.Add(new Step("pass", Pick(1, 1, 2, 4, 8, 14, 16, 61))); break;
                case 12: steps.Add(new Step("norow")); break;
                case 13: steps.Add(new Step("readfails")); break;
                case 14 or 15: steps.Add(new Step("sendfails")); break;
                case 16: steps.Add(new Step("mute")); break;
                case 17: steps.Add(new Step("suppress")); break;
                case 18: steps.Add(new Step("switch")); break;
                default: steps.Add(new Step("restart")); break;
            }
        }

        return steps;
    }

    /// <summary>Runs both and returns the first difference, or null.</summary>
    private static async Task<string?> RunAsync(IReadOnlyList<Step> steps, int cooldownMinutes)
    {
        var h = new Harness();
        var w = new World { Now = h.Now };
        h.Settings.CooldownMinutes = cooldownMinutes;
        h.IsMuted = _ => w.Muted;
        h.Deliverer.Report = o => w.Failing && !o.Muted ? Failed : null;
        h.LiveAdapter = DispatchProxy.Create<IAlertReadAdapter, FailingInstanceEventRead>();
        var adapter = (FailingInstanceEventRead)(object)h.LiveAdapter;
        adapter.Inner = h.Adapter;

        var cooldown = TimeSpan.FromMinutes(cooldownMinutes);
        var restarts = new Model(AlertEngine.InstanceRestartedMetric, cooldown);
        var dumps = new Model(AlertEngine.MemoryDumpsMetric, cooldown);
        var identity = new ServerEpoch.Stamp(w.Now.AddDays(-9), "NODE1");
        var stamp = new InstanceEvents.MemoryDumpStamp(null, 0, 0);
        var files = new List<DateTime>();
        var state = new Dictionary<string, BaselineDiscontinuities.StateRow>();

        /* As the collectors save it: a change moves the old value to the previous row. */
        void Save(string key, string previousKey, string value)
        {
            if (state.TryGetValue(key, out var old))
            {
                state[previousKey] = old with { StateKey = previousKey, UpdatedAt = w.Now };
            }

            state[key] = new BaselineDiscontinuities.StateRow("cpu_utilization", key, value, w.Now);
        }

        void SaveIdentity() => Save(ServerEpoch.IdentityStateKey, ServerEpoch.IdentityPreviousStateKey, ServerEpoch.Serialize(identity));
        void SaveDumps() => Save(InstanceEvents.MemoryDumpsStateKey, InstanceEvents.MemoryDumpsPreviousStateKey, InstanceEvents.SerializeDumps(stamp));
        SaveIdentity();
        SaveDumps();
        var engine = h.Build();

        for (var i = 0; i < steps.Count; i++)
        {
            var (what, arg) = steps[i];
            switch (what)
            {
                case "sendfails": w.Failing = !w.Failing; continue;
                case "mute": w.Muted = !w.Muted; continue;
                case "suppress": w.Suppressed = !w.Suppressed; continue;
                case "switch":
                    h.Settings.InstanceRestartedEnabled = h.Settings.MemoryDumpsEnabled = w.Off;
                    w.Off = !w.Off;
                    continue;
                case "restart":
                    engine = h.Build();
                    restarts.Restart();
                    dumps.Restart();
                    break;
            }

            /* The first check after a start is part of the restart step. */
            h.Now = w.Now += what switch { "pass" => TimeSpan.FromMinutes(arg), "restart" => TimeSpan.FromSeconds(1), _ => TimeSpan.FromMinutes(1) };
            switch (what)
            {
                case "sqlrestart":
                    identity = identity with { StartTime = w.Now };
                    SaveIdentity();
                    restarts.Happens(w.Now, "Warning");
                    break;
                case "failover":
                    identity = new ServerEpoch.Stamp(w.Now, identity.Name == "NODE1" ? "NODE2" : "NODE1");
                    SaveIdentity();
                    restarts.Replaced();
                    break;
                case "dump":
                    files.AddRange(Enumerable.Repeat(w.Now, arg));
                    var recent = files.Count(f => f >= w.Now.AddMinutes(-10));
                    stamp = new InstanceEvents.MemoryDumpStamp(w.Now, files.Count, recent);
                    SaveDumps();
                    dumps.Happens(w.Now, recent >= 3 ? "Critical" : "Warning");
                    break;
                case "cleanup" when files.Count > 0:
                    files.Clear();
                    stamp = new InstanceEvents.MemoryDumpStamp(null, 0, 0);
                    SaveDumps();
                    dumps.Replaced();
                    break;
            }

            adapter.Fails = what == "readfails";
            h.Adapter.InstanceEvents = InstanceEventInfoMapper.ToInstanceEventInfo(what == "norow" ? [] : state.Values.ToList());

            var before = h.Deliverer.Outcomes.Count;
            await engine.EvaluateServerAsync(Harness.Snapshot(suppressed: w.Suppressed));

            var got = h.Deliverer.Outcomes.Skip(before)
                .Select(o => $"{o.MetricName} {(o.Muted ? "muted" : w.Failing ? "failed" : "told")} {o.Severity}");
            var expected = what is "norow" or "readfails" ? [] : new[] { restarts.Check(w), dumps.Check(w) }.OfType<string>();
            var (want, sent) = (string.Join(", ", expected.Order(StringComparer.Ordinal)), string.Join(", ", got.Order(StringComparer.Ordinal)));
            if (want != sent)
            {
                return $"step {i} ({steps[i]}): expected [{want}], engine sent [{sent}]";
            }
        }

        return null;
    }

    private static readonly AlertDelivery Failed = AlertDelivery.FromFanout(
        new EmailFanoutResult(
            EmailOutcome: AlertChannelOutcome.Failed, SendError: "SMTP: refused",
            WebhookOutcome: AlertChannelOutcome.NotAttempted, WebhookSendError: null, AnyChannelConfigured: true),
        muted: false, trayChannelPresent: false);

    private static readonly AlertDelivery Throttled = AlertDelivery.FromFanout(
        new EmailFanoutResult(
            EmailOutcome: AlertChannelOutcome.Throttled, SendError: null,
            WebhookOutcome: AlertChannelOutcome.NotAttempted, WebhookSendError: null, AnyChannelConfigured: true),
        muted: false, trayChannelPresent: false);

    private static async Task<string> ShrinkAsync(List<Step> steps, int cooldown)
    {
        for (var size = steps.Count / 2; size > 0;)
        {
            var cut = false;
            for (var at = 0; at + size <= steps.Count; at++)
            {
                var shorter = steps.Take(at).Concat(steps.Skip(at + size)).ToList();
                if (await RunAsync(shorter, cooldown) is not null)
                {
                    (steps, cut) = (shorter, true);
                    at--;
                }
            }

            size = cut ? Math.Min(size, steps.Count) : size / 2;
        }

        return $"cooldown {cooldown}: {string.Join(' ', steps)} => {await RunAsync(steps, cooldown)}";
    }

    [Fact]
    public async Task TheEngineAgreesWithTheRules_OverLongSequences()
    {
        var differences = new List<string>();
        for (var seed = FirstSeed; seed < FirstSeed + Sequences && differences.Count < 5; seed++)
        {
            var steps = Generate(seed);
            var cooldown = seed % 2 == 0 ? 5 : 30;
            if (await RunAsync(steps, cooldown) is not null)
            {
                differences.Add($"seed {seed}, {await ShrinkAsync(steps, cooldown)}");
            }
        }

        Assert.True(differences.Count == 0, string.Join("\n", differences));
    }

    /// <summary>A restart and a memory dump whose first send reached nobody are sent again, by this process or the next one, and then no more.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AnEventThatReachedNobody_IsSentAgain(bool hostRestarts)
    {
        var h = new Harness();
        var failing = true;
        h.Deliverer.Report = _ => failing ? Failed : null;
        h.Adapter.InstanceEvents = new InstanceEventInfo(
            new InstanceRestartInfo(h.Now.AddDays(-9), h.Now, h.Now), new MemoryDumpInfo(h.Now, 1, 1, 1, h.Now));
        var engine = h.Build();
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);

        failing = false;
        engine = hostRestarts ? h.Build() : engine;
        for (var i = 0; i < 2; i++)
        {
            h.Now = h.Now.AddMinutes(1);
            await engine.EvaluateServerAsync(Harness.Snapshot());
        }

        Assert.Equal(4, h.Deliverer.Outcomes.Count);
    }

    /// <summary>A long outage slows the retries of an old dump. A new dump after the outage is sent at once.</summary>
    [Fact]
    public async Task ANewDump_DoesNotWaitForTheRetryOfAnOlderOne()
    {
        var h = new Harness();
        h.Settings.CooldownMinutes = 30;
        var failing = true;
        h.Deliverer.Report = _ => failing ? Failed : null;
        var engine = h.Build();
        var start = h.Now;
        for (var minute = 0; minute <= 40; minute++)
        {
            h.Now = start.AddMinutes(minute);
            if (minute is 0 or 8 or 20 or 40)
            {
                h.Adapter.InstanceEvents = new InstanceEventInfo(null, new MemoryDumpInfo(h.Now, 1, 1, 1, h.Now));
            }

            failing = minute < 35;
            var before = h.Deliverer.Outcomes.Count;
            await engine.EvaluateServerAsync(Harness.Snapshot());
            if (minute == 40)
            {
                Assert.Equal(before + 1, h.Deliverer.Outcomes.Count);
            }
        }
    }

    /// <summary>A second dump that the notification cooldown holds is tried again after a minute, because that cooldown can end soon.</summary>
    [Fact]
    public async Task ADumpThatTheNotificationCooldownHolds_IsSentLater()
    {
        var h = new Harness();
        h.Settings.CooldownMinutes = 30;
        h.Adapter.InstanceEvents = new InstanceEventInfo(null, new MemoryDumpInfo(h.Now, 1, 1, 1, h.Now));
        h.Deliverer.Report = _ => Throttled;
        var engine = h.Build();
        await engine.EvaluateServerAsync(Harness.Snapshot());

        h.Deliverer.Report = _ => null;
        foreach (var (minutes, sends) in new[] { (1, 2), (1, 2) })
        {
            h.Now = h.Now.AddMinutes(minutes);
            await engine.EvaluateServerAsync(Harness.Snapshot());
            Assert.Equal(sends, h.Deliverer.Outcomes.Count);
        }
    }
}
