using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Notifications;
using Xunit;
using Harness = Darling.Tests.DarlingSelfAlertTests.Harness;

namespace Darling.Tests;

/// <summary>Runs long fixed-seed event sequences through the Server Unreachable and Collection Stopped alerts and through a small
/// model of the documented rules, and compares what each one sends.</summary>
public sealed class ConnectionAndCollectionSequenceTests
{
    private const int ServerId = 424242;
    private const int CooldownMinutes = 5;

    /* The service may report the end of a problem that was announced to nobody. */
    private const string UntoldClear = "untold clear";

    /// <summary>One page when it starts, one when it ends, more only with a refire interval, a failed page again while it lasts.</summary>
    private sealed class Model(int refireMinutes)
    {
        private readonly AlertSequences.RetryClock _retry = new(TimeSpan.FromMinutes(CooldownMinutes));
        private bool _open, _handled, _leftOpen;
        private DateTime? _lastSend, _lastHandled;

        /// <param name="silentStart">The problem was there at the first look, which announces nothing.</param>
        public string? Check(DateTime now, bool bad, string sendResult, bool silentStart = false)
        {
            if (!bad)
            {
                var (open, handled, leftOpen) = (_open, _handled, _leftOpen);
                (_open, _handled, _leftOpen, _lastSend, _lastHandled) = (false, false, false, null, null);
                _retry.Clear();
                return !open ? (leftOpen ? "clear" : null) : handled ? "clear" : UntoldClear;
            }

            var starts = !_open;
            _open = true;
            if (starts && silentStart)
            {
                return null;
            }

            /* With a refire interval, a problem that was silent at the first look is announced at the second one. */
            var again = refireMinutes > 0 && (_lastSend is null || now - _lastSend >= TimeSpan.FromMinutes(refireMinutes));
            if (!starts && !again && !(now >= _retry.DueUtc))
            {
                return null;
            }

            _lastSend = now;
            if (sendResult == "failed")
            {
                _retry.Failed(now);
            }
            else
            {
                (_handled, _lastHandled) = (true, now);
                _retry.Clear();
            }

            return sendResult;
        }

        /// <param name="kept">The alert history brings a problem back that was announced. Without it, an announced problem still gets its
        /// clear from the first good look.</param>
        public void Restart(bool kept)
        {
            _leftOpen = !kept && (_handled || _leftOpen);
            _open = _handled = kept && _handled;
            _lastSend = _open ? _lastHandled : null;
            _lastHandled = _lastSend;
            _retry.Clear();
        }
    }

    /// <summary>Fails or takes every send, and keeps the announced fires the way the alert history does.</summary>
    private sealed class Channel : IAlertDeliverer
    {
        public bool Failing { get; set; }

        public List<(string Metric, string Result)> Sent { get; } = [];

        public Task DeliverAsync(AlertOutcome outcome, CancellationToken cancellationToken = default) =>
            DeliverAndReportAsync(outcome, cancellationToken);

        public Task<AlertDelivery?> DeliverAndReportAsync(AlertOutcome outcome, CancellationToken cancellationToken = default)
        {
            var failed = Failing && !outcome.Muted;
            Sent.Add((outcome.MetricName, outcome.Muted ? "muted" : failed ? "failed" : "told"));
            return Task.FromResult(failed ? AlertSequences.EveryChannelFailed : null);
        }
    }

    private static List<AlertSequences.Step> Generate(Random random)
    {
        int Pick(params int[] values) => values[random.Next(values.Length)];
        var steps = new List<AlertSequences.Step>();
        while (steps.Count < 120)
        {
            switch (random.Next(20))
            {
                case < 5: steps.AddRange(Enumerable.Repeat(new AlertSequences.Step("bad"), Pick(1, 1, 2, 4, 8))); break;
                case < 9: steps.AddRange(Enumerable.Repeat(new AlertSequences.Step("good"), Pick(1, 1, 2, 3))); break;
                case < 14: steps.Add(new("pass", Pick(1, 2, 4, 15, 31, 120))); break;
                case < 16: steps.Add(new("sendfails")); break;
                case 16: steps.Add(new("mute")); break;
                case 17: steps.Add(new("purge")); break;
                default: steps.Add(new("restart")); break;
            }
        }

        return steps;
    }

    private static async Task<string?> RunAsync(IReadOnlyList<AlertSequences.Step> steps, bool collection, int refireMinutes, bool atStartup)
    {
        var h = new Harness { ConnectionRefireMinutes = refireMinutes, NotifyConnectionDownAtStartup = atStartup };
        h.Settings.CooldownMinutes = CooldownMinutes;
        h.Settings.CollectionStaleMinutes = 30;
        var channel = new Channel();
        h.Deliverer.Inner = channel;
        var fires = new List<DateTime>();
        var clears = new List<DateTime>();
        /* The store's read leaves out a fire that every channel refused. */
        h.History.StandingFor = (_, _) => new AlertHistoryStanding(
            fires.AsEnumerable().Reverse().Select(at => new AlertHistoryFire(at, 0, null)).ToList(),
            clears.AsEnumerable().Reverse().Select(at => new AlertHistoryClear(at, null, null)).ToList());

        var evaluator = h.Build();
        var model = new Model(refireMinutes);
        var (started, bad, first) = (h.Now, false, true);
        DateTime? lastSuccess = h.Now;
        for (var i = 0; i < steps.Count; i++)
        {
            var (what, arg) = steps[i];
            switch (what)
            {
                case "sendfails": channel.Failing = !channel.Failing; continue;
                case "mute": h.Muted = !h.Muted; continue;
                case "restart":
                    h.Now = h.Now.AddSeconds(1);
                    evaluator = h.Build();
                    model.Restart(kept: collection);
                    (started, first) = (h.Now, true);
                    continue;
                /* Retention deletes the last good run of a long outage. */
                case "purge": lastSuccess = bad ? null : lastSuccess; continue;
                case "bad" or "good": bad = what == "bad"; break;
            }

            h.Now = h.Now.AddMinutes(what == "pass" ? arg : 1);
            var result = h.Muted ? "muted" : channel.Failing ? "failed" : "told";
            channel.Sent.Clear();
            h.History.Records.Clear();
            string? expected;
            if (collection)
            {
                /* The service was not there to collect before it started, so the 30 minutes count from the start at the earliest. Until
                   then, or a first good run, the state is not known and nothing is sent. */
                lastSuccess = bad ? lastSuccess : h.Now.AddSeconds(-5);
                var stopped = lastSuccess is { } last && h.Now - (last > started ? last : started) >= TimeSpan.FromMinutes(30);
                await evaluator.JudgeAndApplyCollectionStoppedAsync(
                    ServerId, "seq", lastSuccess, recentRunCount: 10, recentSuccessCount: 1, TestContext.Current.CancellationToken);
                expected = stopped || lastSuccess >= started ? model.Check(h.Now, stopped, result) : null;
            }
            else
            {
                await evaluator.ApplyConnectionOutcomeAsync(ServerId, "seq", !bad, "refused", TestContext.Current.CancellationToken);
                expected = model.Check(h.Now, bad, result, silentStart: first && !atStartup);
                first = false;
            }

            var got = channel.Sent.Select(s => s.Metric == "Server Restored" ? "clear" : s.Result)
                .Concat(h.History.Records.Select(_ => "clear")).ToList();
            var actual = got.Count == 0 ? null : string.Join("+", got);
            if (actual is "told" or "muted")
            {
                fires.Add(h.Now);
            }
            else if (actual == "clear")
            {
                clears.Add(h.Now);
            }

            if (expected != actual && !(expected == UntoldClear && (actual is null or "clear")))
            {
                return $"step {i} ({steps[i]}): expected {expected ?? "nothing"}, evaluator sent {actual ?? "nothing"}";
            }
        }

        return null;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task TheEvaluatorAgreesWithTheRules_OverLongSequences(bool collection) =>
        AlertSequences.AssertNoDifferenceAsync(1, Generate, (seed, steps) =>
            RunAsync(steps, collection, refireMinutes: seed % 3 == 0 ? 30 : 0, atStartup: seed % 2 == 0));

    [Theory]
    [InlineData("bad pass:31 restart bad pass:31")]
    [InlineData("bad pass:31 restart good")]
    [InlineData("bad pass:31 purge bad")]
    public async Task CollectionStopped_IsSentOnce_AndClearsOnlyWhenCollectionRuns(string steps) =>
        Assert.Null(await RunAsync(AlertSequences.Parse(steps), collection: true, refireMinutes: 0, atStartup: false));

    /// <summary>The server answers again after one restart, and collection is first judged after a second one.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AServerBackBetweenTwoRestarts_LeavesCollectionStoppedOpen_UntilCollectionRuns(bool collectionRuns)
    {
        var ct = TestContext.Current.CancellationToken;
        var h = new Harness();
        var rows = new List<(DateTime At, string Metric)>();
        var started = h.Now;
        /* As the store's read does: rows from before the start, closed only by the titles the evaluator asks for. */
        h.History.StandingFor = (_, metric) =>
        {
            var titles = h.History.OpenFireQuestions[^1].Titles;
            var earlier = rows.Where(r => r.At < started).Reverse().ToList();
            return new AlertHistoryStanding(
                earlier.Where(r => r.Metric == metric).Select(r => new AlertHistoryFire(r.At, 0, null)).ToList(),
                earlier.Where(r => titles.Contains(r.Metric)).Select(r => new AlertHistoryClear(r.At, null, null)).ToList());
        };

        DarlingSelfAlertEvaluator Restart()
        {
            h.Now = h.Now.AddMinutes(1);
            started = h.Now;
            return h.Build();
        }

        async Task LookAsync(Task look)
        {
            await look;
            rows.AddRange(h.Deliverer.Outcomes.Skip(rows.Count).Select(o => (h.Now, o.MetricName)).ToList());
            h.Now = h.Now.AddMinutes(1);
        }

        Task Connection(DarlingSelfAlertEvaluator e, bool online) => e.ApplyConnectionOutcomeAsync(ServerId, "seq", online, "refused", ct);
        Task Collection(DarlingSelfAlertEvaluator e, bool runs) => e.JudgeAndApplyCollectionStoppedAsync(
            ServerId, "seq", runs ? h.Now : h.Now.AddHours(-3), recentRunCount: 10, recentSuccessCount: runs ? 1 : 0, ct);

        var evaluator = h.Build();
        await LookAsync(Connection(evaluator, online: true));
        await LookAsync(Connection(evaluator, online: false));
        await LookAsync(Collection(evaluator, runs: false));

        evaluator = Restart();
        await LookAsync(Connection(evaluator, online: true));
        Assert.Equal(new[] { "Server Unreachable", "Collection Stopped", "Server Restored" }, rows.Select(r => r.Metric));

        evaluator = Restart();
        await LookAsync(Connection(evaluator, online: true));
        await LookAsync(Collection(evaluator, collectionRuns));
        await LookAsync(Collection(evaluator, collectionRuns));
        Assert.Equal(new[] { "Server Unreachable", "Collection Stopped", "Server Restored" }, rows.Select(r => r.Metric));
        Assert.Equal(collectionRuns ? new[] { "Collection Resumed" } : [], h.History.Records.Select(r => r.MetricName));
    }
}
