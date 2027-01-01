using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Notifications;
using Xunit;
using Harness = Darling.Tests.AlertEngineTests.Harness;

namespace Darling.Tests;

/// <summary>
/// Runs fixed-seed event sequences through the real <see cref="AlertEngine"/> and through a model of the Poison waits row in
/// docs/alerts.md. A difference fails with the shortest sequence that still shows it.
/// </summary>
public sealed class PoisonWaitAlertSequenceModelTests
{
    private const int FirstSeed = 5301;
    private const int Sequences = 300;
    private const int Steps = 120;

    /* The accumulated wait of a window that is under the bars, at the Warning bar and at the Critical bar. */
    private static readonly long[] Accumulated = [5_000, 600_000, 6_000_000];

    /// <summary>How long after its collection a window is read, so that a send can be newer than the next collection.</summary>
    private static readonly TimeSpan ReadLag = TimeSpan.FromSeconds(90);

    private sealed class World
    {
        public DateTime Now;
        public bool Failing, Muted, Suppressed, Off, HistoryFails;
        public string SendResult => Muted ? "muted" : Failing ? "failed" : "told";
    }

    /// <summary>A wait type over the bar opens the alert, and a window with rows and no type over the bar ends it.</summary>
    private sealed class Model(TimeSpan cooldown, bool lite)
    {
        private int _failures, _tier, _handledTier;
        private bool _open, _told, _restarted, _clearedOnce;
        private DateTime _next, _lastFailure, _handled, _handledRow;
        private DateTime? _handledAt;

        /// <summary>What is due for this check. The tier is 0 under the bars, 1 for Warning and 2 for Critical. Null is a window
        /// without rows, a failed read or a switched off alert: nothing changes.</summary>
        public string? Check(World w, int? worst, DateTime collectedAt)
        {
            if (worst is not { } tier)
            {
                return null;
            }

            /* After a restart only the history knows the alert, and this check cannot read it. */
            var blind = _restarted && w.HistoryFails;
            return tier > 0 ? Over(w, tier, collectedAt, blind) : blind ? null : Quiet(w);
        }

        private string? Quiet(World w)
        {
            var known = !_restarted || _told || _handledAt is not null;
            _restarted = false;
            if (!_open)
            {
                return null;
            }

            /* The docs do not name this rule: the first end after a start counts as told when the history cannot be read. */
            var reached = _told || (known && w.HistoryFails && !_clearedOnce);
            _clearedOnce |= known;
            (_open, _told, _tier) = (false, false, 0);
            /* The end of a muted alert on a silenced server leaves no row, so the history still shows the alert as open. */
            _handledAt = reached || !w.Suppressed ? null : _handledAt;
            return reached ? "clear" : null;
        }

        private string? Over(World w, int tier, DateTime collectedAt, bool blind)
        {
            _open = true;
            _restarted &= blind;
            if (w.Suppressed)
            {
                return null;
            }

            if (blind)
            {
                /* The docs do not name this rule: a possible repeat is better than a lost alert. */
                (_restarted, _tier, _next, _handled) = (false, 0, default, default);
            }

            /* A failing channel holds an escalation back too (#4752). */
            var failing = _failures > 0 && w.Now - _lastFailure <= 2 * cooldown;
            var escalates = tier == 2 && _tier == 1 && !failing;
            if (collectedAt <= _handled || (w.Now < _next && !escalates))
            {
                return null;
            }

            var failed = w.SendResult == "failed";
            Sent(w.Now, failed);
            if (!failed)
            {
                (_handled, _handledRow, _handledAt, _handledTier, _tier) = (collectedAt, collectedAt, w.Now, tier, Math.Max(tier, _tier));
            }

            /* Lite shows a toast beside a failed send. */
            _told |= w.SendResult == "told" || (lite && failed);
            return w.SendResult;
        }

        /* A send that reaches nobody is tried again after 1, 2, 4 ... minutes, never later than the cooldown. */
        private void Sent(DateTime now, bool failed)
        {
            _failures = !failed ? 0 : now - _lastFailure > 2 * cooldown ? 1 : _failures + 1;
            _lastFailure = failed ? now : _lastFailure;
            var wait = failed ? TimeSpan.FromMinutes(Math.Pow(2, Math.Min(_failures - 1, 10))) : cooldown;
            _next = now + (wait < cooldown ? wait : cooldown);
        }

        /// <summary>The saved clear of an earlier alert, still owed or sent by this check: the history rows belong to that alert.</summary>
        public void EarlierEnd(bool sent)
        {
            _restarted = false;
            _clearedOnce |= sent;
        }

        /* The history keeps the told and muted sends. A Critical one does not restore its tier (#5715). */
        public void Restart()
        {
            (_restarted, _clearedOnce, _failures) = (true, false, 0);
            _open |= _handledAt is not null;
            _next = _handledAt + cooldown ?? default;
            _handled = _handledAt is null ? default : _handledRow;
            _tier = _handledAt is not null && _handledTier == 1 ? 1 : 0;
        }
    }

    /// <summary>The fake adapter with a poison wait read that can fail.</summary>
    internal class FailingPoisonWaitRead : DispatchProxy
    {
        public IAlertReadAdapter Inner { get; set; } = null!;
        public bool Fails { get; set; }

        protected override object? Invoke(MethodInfo? method, object?[]? args) =>
            Fails && method!.Name == nameof(IAlertReadAdapter.GetPoisonWaitAccumulationAsync)
                ? Task.FromException<List<PoisonWaitAccumulation>>(new InvalidOperationException("poison wait read failed"))
                : method!.Invoke(Inner, args);
    }

    private readonly record struct Step(string Do, int Arg = 0)
    {
        public override string ToString() => $"{Do}:{Arg}";
    }

    /* A window is the tier of THREADPOOL, plus 3 times that of RESOURCE_SEMAPHORE, plus 9 when THREADPOOL has no new wait. */
    private static int Window(int threadpool, int semaphore, bool stale) => threadpool + 3 * semaphore + (stale ? 9 : 0);

    private static List<Step> Generate(int seed)
    {
        var random = new Random(seed);
        int Pick(params int[] values) => values[random.Next(values.Length)];
        var steps = new List<Step>();
        while (steps.Count < Steps)
        {
            switch (random.Next(22))
            {
                case < 9:
                    var window = Window(Pick(0, 0, 1, 1, 2), Pick(0, 0, 0, 1, 2), random.Next(4) == 0);
                    steps.AddRange(Enumerable.Repeat(new Step("window", window), Pick(1, 1, 2, 3)));
                    break;
                case < 12: steps.Add(new Step("again", Pick(1, 2, 4, 5, 15, 31, 61, 120))); break;
                case 12: steps.Add(new Step("norow")); break;
                case 13: steps.Add(new Step("readfails")); break;
                case < 16: steps.Add(new Step("sendfails")); break;
                case 16: steps.Add(new Step("mute")); break;
                case 17: steps.Add(new Step("suppress")); break;
                case 18: steps.Add(new Step("switch")); break;
                case 19: steps.Add(new Step("history")); break;
                default: steps.Add(new Step("restart")); break;
            }
        }

        return steps;
    }

    /// <summary>The tier of the newest told or muted fire in the asked range that no clear closed, as the stores answer it.</summary>
    private static AlertSeverityLevel? LastTier(SequenceAlertHistory history, EscalationSeedQuery q)
    {
        var last = history.Fires.LastOrDefault(f => !f.Failed && f.At >= q.SinceUtc && f.At < q.UntilUtc);
        return last is null || history.Clears.Any(c => c >= last.At) ? null : AlertContextSerializer.TryReadSeverity(last.ContextJson);
    }

    /// <summary>Runs both and returns the first difference, or null.</summary>
    private static async Task<string?> RunAsync(IReadOnlyList<Step> steps, int cooldownMinutes, bool lite)
    {
        var h = new Harness();
        var w = new World { Now = h.Now };
        h.Settings.CooldownMinutes = cooldownMinutes;
        h.Settings.TempDbSpaceEnabled = false;
        h.Settings.TempDbLogSpaceEnabled = false;
        h.Settings.TempDbGrowthFitEnabled = false;
        h.Settings.PoisonWaitEnabled = true;
        h.IsMuted = _ => w.Muted;
        h.Deliverer.Report = o => w.Failing && !o.Muted && o.Hold is null ? Failed with { ReachedSomebody = lite } : null;
        h.LiveAdapter = DispatchProxy.Create<IAlertReadAdapter, FailingPoisonWaitRead>();
        var adapter = (FailingPoisonWaitRead)(object)h.LiveAdapter;
        adapter.Inner = h.Adapter;

        var history = new SequenceAlertHistory(lite);
        h.OpenFireReader = (q, _) => w.HistoryFails
            ? Task.FromException<AlertHistoryStanding>(new InvalidOperationException("history read failed"))
            : Task.FromResult(history.Answer(q));
        h.EscalationSeedReader = (q, _) => w.HistoryFails
            ? Task.FromException<AlertSeverityLevel?>(new InvalidOperationException("history read failed"))
            : Task.FromResult(LastTier(history, q));

        var model = new Model(TimeSpan.FromMinutes(cooldownMinutes), lite);
        var engine = h.Build();
        List<PoisonWaitAccumulation> last = [];
        int? worst = null;
        DateTime newestOver = default, threadpoolAt = default;
        DateTime? owed = null;

        for (var i = 0; i < steps.Count; i++)
        {
            var (what, arg) = steps[i];
            switch (what)
            {
                case "sendfails": w.Failing = !w.Failing; continue;
                case "mute": w.Muted = !w.Muted; continue;
                case "suppress": w.Suppressed = !w.Suppressed; continue;
                case "history": w.HistoryFails = !w.HistoryFails; continue;
                case "switch": h.Settings.PoisonWaitEnabled = w.Off; w.Off = !w.Off; continue;
                case "restart":
                    h.Now = w.Now = w.Now.AddSeconds(1);
                    engine = h.Build();
                    model.Restart();
                    continue;
                default: h.Now = w.Now = w.Now.AddMinutes(what == "again" ? arg : 1); break;
            }

            if (what == "window")
            {
                var (threadpool, semaphore) = (arg % 3, arg / 3 % 3);
                var collectedAt = w.Now - ReadLag;
                threadpoolAt = arg >= 9 && threadpoolAt != default ? threadpoolAt : collectedAt;
                last =
                [
                    new("THREADPOOL", Accumulated[threadpool], 100, 10, threadpoolAt),
                    new("RESOURCE_SEMAPHORE", Accumulated[semaphore], 100, 10, collectedAt),
                ];
                worst = Math.Max(threadpool, semaphore);
                newestOver = semaphore > 0 ? collectedAt : threadpoolAt;
            }

            adapter.Fails = what == "readfails";
            h.Adapter.PoisonWaits.Clear();
            h.Adapter.PoisonWaits.AddRange(what == "norow" ? [] : last);
            var (outcomes, resolutions) = (h.Deliverer.Outcomes.Count, h.Resolutions.Count);
            await engine.EvaluateServerAsync(Harness.Snapshot(suppressed: w.Suppressed));

            var got = new List<string>();
            foreach (var clear in h.Resolutions.Skip(resolutions))
            {
                history.Clears.Add(w.Now);
                if (!clear.ReachedNobody)
                {
                    got.Add("clear");
                }
            }

            foreach (var o in h.Deliverer.Outcomes.Skip(outcomes).Where(o => o.Hold is null))
            {
                var result = o.Muted ? "muted" : w.Failing ? "failed" : "told";
                got.Add(result);
                /* A row after the clear of the same pass, as in the stores. */
                history.Fires.Add(new SequenceAlertRow(
                    w.Now.AddMilliseconds(1), Sent: result == "told", Failed: result == "failed", Muted: result == "muted",
                    Value: 1_000, ContextJson: AlertContextSerializer.Serialize(o.Context!)));
            }

            if (owed is not null)
            {
                model.EarlierEnd(sent: !w.Suppressed);
            }

            var expected = model.Check(w, w.Off || what is "norow" or "readfails" ? null : worst, newestOver);
            if (w.Suppressed)
            {
                /* The clear waits for the end of the silence. */
                owed = expected == "clear" ? owed ?? w.Now : owed;
                expected = null;
            }
            else if (owed is not null)
            {
                expected = expected is null ? "clear" : $"clear+{expected}";
                owed = null;
            }

            var actual = got.Count == 0 ? null : string.Join("+", got);
            if (expected != actual)
            {
                return $"step {i} ({steps[i]}): expected {expected ?? "nothing"}, engine sent {actual ?? "nothing"}";
            }
        }

        return null;
    }

    private static readonly AlertDelivery Failed = AlertDelivery.FromFanout(
        new EmailFanoutResult(
            EmailOutcome: AlertChannelOutcome.Failed, SendError: "SMTP: refused",
            WebhookOutcome: AlertChannelOutcome.NotAttempted, WebhookSendError: null, AnyChannelConfigured: true),
        muted: false, trayChannelPresent: false);

    private static async Task<string> ShrinkAsync(List<Step> steps, int cooldown, bool lite)
    {
        for (var size = steps.Count / 2; size > 0;)
        {
            var cut = false;
            for (var at = 0; at + size <= steps.Count; at++)
            {
                var shorter = steps.Take(at).Concat(steps.Skip(at + size)).ToList();
                if (await RunAsync(shorter, cooldown, lite) is not null)
                {
                    (steps, cut) = (shorter, true);
                    at--;
                }
            }

            size = cut ? Math.Min(size, steps.Count) : size / 2;
        }

        return $"cooldown {cooldown}: {string.Join(' ', steps)} => {await RunAsync(steps, cooldown, lite)}";
    }

    [Fact]
    public async Task TheEngineAgreesWithTheRules_OverLongSequences()
    {
        var differences = new List<string>();
        for (var seed = FirstSeed; seed < FirstSeed + Sequences && differences.Count < 8; seed++)
        {
            var steps = Generate(seed);
            var cooldown = seed % 2 == 0 ? 5 : 30;
            foreach (var lite in new[] { false, true })
            {
                if (await RunAsync(steps, cooldown, lite) is not null)
                {
                    differences.Add($"seed {seed}, lite {lite}, {await ShrinkAsync(steps, cooldown, lite)}");
                }
            }
        }

        Assert.True(differences.Count == 0, string.Join("\n", differences));
    }

    private static List<Step> Parse(string steps) =>
        steps.Split(' ').Select(s => s.Split(':')).Select(p => new Step(p[0], p.Length > 1 ? int.Parse(p[1]) : 0)).ToList();

    /// <summary>In order: an end after a restart, a repeat after a restart, an end while the history cannot be read, an end of an
    /// alert that Lite only showed as a toast, a failed escalation followed by the collection that was already told, and a Critical
    /// collection that is older than the Warning sent before the restart.</summary>
    [Theory]
    [InlineData("window:1 restart window:0")]
    [InlineData("window:1 restart window:1")]
    [InlineData("window:1 restart history window:0 history window:0")]
    [InlineData("sendfails window:1 sendfails restart window:0")]
    [InlineData("window:1 sendfails window:15 sendfails window:10")]
    [InlineData("window:1 restart window:2")]
    public async Task AShortSequence_SendsWhatTheRulesSay(string steps)
    {
        Assert.Null(await RunAsync(Parse(steps), cooldownMinutes: 30, lite: false));
        Assert.Null(await RunAsync(Parse(steps), cooldownMinutes: 30, lite: true));
    }
}
