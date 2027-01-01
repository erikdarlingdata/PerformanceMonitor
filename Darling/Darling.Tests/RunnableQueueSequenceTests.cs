using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Notifications;
using Xunit;
using Harness = Darling.Tests.AlertEngineTests.Harness;

namespace Darling.Tests;

/// <summary>
/// Runs long fixed-seed event sequences through the Runnable Queue check of the real <see cref="AlertEngine"/> and through a small
/// model of its rules in docs/alerts.md. A difference fails with the shortest sequence that still shows it.
/// </summary>
public sealed class RunnableQueueSequenceTests
{
    private const int FirstSeed = 1201;
    private const int Sequences = 300;
    private const int Steps = 120;

    private sealed record Sample(DateTime At, int Queue);

    private sealed class World
    {
        public DateTime Now;
        public bool Failing, Muted, Suppressed, ReadFails;
        public int Warning = 8, Critical = 16;
        public List<Sample> Samples { get; } = [];
        public string SendResult => Muted ? "muted" : Failing ? "failed" : "told";
    }

    private sealed class Model(TimeSpan cooldown)
    {
        private bool _open, _told, _warned, _paged;
        private DateTime _lastUsable, _nextPage, _nextHeld, _lastFailure;
        private DateTime? _pagedOn, _heldOn;
        private int _failures;

        /// <summary>What must be recorded or sent for this check, or null. A clear is due whether the server is silenced or not.</summary>
        public string? Check(World w)
        {
            if (w.ReadFails || Average(w) is not { } average)
            {
                return _open && w.Now - _lastUsable >= TimeSpan.FromMinutes(30) ? Close() : null;
            }

            _lastUsable = w.Now;
            if (average < w.Warning)
            {
                return _open ? Close() : null;
            }

            _open = true;
            if (w.Suppressed)
            {
                return null;
            }

            var newest = w.Samples[^1].At;
            if (average < w.Critical)
            {
                _warned = true;
                /* The docs do not say how often: one digest row a cooldown, and only for a new collection. */
                if (w.Now < _nextHeld || newest <= _heldOn)
                {
                    return null;
                }

                (_nextHeld, _heldOn) = (w.Now + cooldown, newest);
                return "held";
            }

            /* A failed page is tried again after 1, 2, 4 ... minutes. A rise does not pass that wait. */
            var rise = _warned && !_paged && _failures == 0;
            /* The docs do not say it: the same newest collection is never paged twice. */
            if (newest <= _pagedOn || (!rise && w.Now < _nextPage))
            {
                return null;
            }

            if (w.SendResult == "failed")
            {
                _failures = w.Now - _lastFailure > 2 * cooldown ? 1 : _failures + 1;
                _lastFailure = w.Now;
                var wait = TimeSpan.FromMinutes(Math.Pow(2, Math.Min(_failures - 1, 10)));
                (_nextPage, _pagedOn) = (w.Now + (wait < cooldown ? wait : cooldown), null);
                return "failed";
            }

            (_failures, _nextPage, _pagedOn, _paged) = (0, w.Now + cooldown, newest, true);
            _told |= w.SendResult == "told";
            return w.SendResult;
        }

        /// <summary>The cooldowns are in memory. An alert that only held rows know is not open after a restart, and nobody was told of it.</summary>
        public void Restart(DateTime now)
        {
            (_open, _warned, _lastUsable) = (_open && _paged, false, now);
            (_failures, _nextPage, _nextHeld, _pagedOn, _heldOn) = (0, default, default, null, null);
        }

        private string? Close()
        {
            var told = _told;
            (_open, _told, _warned, _paged) = (false, false, false, false);
            return told ? "clear" : null;
        }

        private static double? Average(World w)
        {
            var stored = w.Samples.Where(s => s.At >= w.Now.AddMinutes(-60)).Reverse().ToList();
            var used = stored.Where(s => s.At >= w.Now.AddMinutes(-5)).ToList();
            if (used.Count < 3)
            {
                /* The docs do not say how the gap is measured, so the evaluator's own measure is used. */
                var gap = RunnableQueueEvaluator.MedianGapOfTimes(stored.Select(s => s.At).ToList()) ?? 0;
                used = stored.Take(3).ToList();
                if (used.Count < 3 || used[2].At < w.Now.AddMinutes(-Math.Max(10, 4 * gap)))
                {
                    return null;
                }
            }

            return used.Average(s => s.Queue);
        }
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
                case < 9:
                    /* A run, so that three collections in the window are reached often. */
                    steps.AddRange(Enumerable.Repeat(new Step("queue", Pick(2, 2, 9, 11, 20, 40)), Pick(1, 3, 4, 6)));
                    break;
                case < 12: steps.Add(new Step("pass", Pick(1, 2, 4, 6, 15, 31, 61, 120))); break;
                case 12: steps.Add(new Step("readfails")); break;
                case < 15: steps.Add(new Step("sendfails")); break;
                case 15: steps.Add(new Step("mute")); break;
                case 16: steps.Add(new Step("suppress")); break;
                case 17: steps.Add(new Step("limit", Pick(4, 8, 12))); break;
                default: steps.Add(new Step("restart")); break;
            }
        }

        return steps;
    }

    /// <summary>Runs both and returns the first difference, or null.</summary>
    private static async Task<string?> RunAsync(IReadOnlyList<Step> steps, int cooldownMinutes, Harness? h = null)
    {
        h ??= new Harness();
        var w = new World { Now = h.Now };
        h.Settings.CooldownMinutes = cooldownMinutes;
        h.Settings.CpuEnabled = false;
        h.Settings.BlockingEnabled = false;
        h.Settings.RunnableQueueEnabled = true;
        h.IsMuted = _ => w.Muted;
        h.Deliverer.Report = o => w.Failing && !o.Muted && o.Hold is null ? Failed : null;

        /* The history as both stores answer it: a held row and a page that every channel failed are not read. */
        var fires = new List<(DateTime At, bool Muted)>();
        var clears = new List<DateTime>();
        h.OpenFireReader = (q, _) => Task.FromResult(new AlertHistoryStanding(
            fires.Where(f => f.At < q.UntilUtc && (!f.Muted || (q.CountMuted && !q.OnlyReached))).Reverse()
                .Select(f => new AlertHistoryFire(f.At, 20, CriticalContext)).ToList(),
            clears.Where(c => c < q.UntilUtc).Reverse().Select(c => new AlertHistoryClear(c, null, null)).ToList()));
        h.EscalationSeedReader = (q, _) =>
        {
            var last = fires.LastOrDefault(f => f.At >= q.SinceUtc && f.At < q.UntilUtc);
            return Task.FromResult(last == default || clears.Any(c => c >= last.At) ? null : (AlertSeverityLevel?)AlertSeverityLevel.Critical);
        };

        var model = new Model(TimeSpan.FromMinutes(cooldownMinutes));
        var engine = h.Build();
        var owed = false;

        for (var i = 0; i < steps.Count; i++)
        {
            var (what, arg) = steps[i];
            switch (what)
            {
                case "sendfails": w.Failing = !w.Failing; continue;
                case "mute": w.Muted = !w.Muted; continue;
                case "suppress": w.Suppressed = !w.Suppressed; continue;
                case "readfails": w.ReadFails = !w.ReadFails; continue;
                case "limit":
                    (w.Warning, w.Critical) = (arg, arg * 2);
                    h.Settings.RunnableQueueWarningPerScheduler = w.Warning;
                    h.Settings.RunnableQueueCriticalPerScheduler = w.Critical;
                    continue;
                case "restart":
                    h.Now = w.Now = w.Now.AddSeconds(1);
                    engine = h.Build();
                    model.Restart(w.Now);
                    /* The first check after the start loads the saved state, so it is part of the restart. */
                    break;
                default:
                    h.Now = w.Now = w.Now.AddMinutes(what == "pass" ? arg : 1);
                    break;
            }

            if (what == "queue")
            {
                w.Samples.Add(new Sample(w.Now, arg));
            }

            /* The fake adapter copies this list, so null makes its read throw. */
            h.Adapter.RunnableQueue = w.ReadFails ? null! : w.Samples.Where(s => s.At >= w.Now.AddMinutes(-60))
                .Select(s => new RunnableQueueSample(s.At, s.Queue, s.Queue * 4, 4)).ToList();

            var (outcomes, resolutions) = (h.Deliverer.Outcomes.Count, h.Resolutions.Count);
            await engine.EvaluateServerAsync(new AlertServerSnapshot("seq", "seq", true, null, null, false, w.Suppressed, w.Now));

            var got = new List<string>();
            foreach (var clear in h.Resolutions.Skip(resolutions))
            {
                clears.Add(w.Now);
                if (!clear.ReachedNobody)
                {
                    got.Add("clear");
                }
            }

            foreach (var o in h.Deliverer.Outcomes.Skip(outcomes))
            {
                var result = o.Hold is not null ? "held" : o.Muted ? "muted" : w.Failing ? "failed" : "told";
                got.Add(result);
                if (result is "told" or "muted")
                {
                    /* A row after the clear of the same pass, as in the stores. */
                    fires.Add((w.Now.AddMilliseconds(1), o.Muted));
                }
            }

            var expected = model.Check(w);
            if (w.Suppressed)
            {
                /* The clear waits for the end of the silence. */
                owed |= expected == "clear";
                expected = null;
            }
            else if (owed)
            {
                expected = expected is null ? "clear" : $"clear+{expected}";
                owed = false;
            }

            var actual = got.Count == 0 ? null : string.Join("+", got);
            if (expected != actual)
            {
                return $"step {i} ({steps[i]}): expected {expected ?? "nothing"}, engine sent {actual ?? "nothing"}";
            }
        }

        return null;
    }

    private static readonly string CriticalContext =
        AlertContextSerializer.Serialize(new AlertContext { SeverityOverride = AlertSeverityLevel.Critical })!;

    private static readonly AlertDelivery Failed = AlertDelivery.FromFanout(
        new EmailFanoutResult(
            EmailOutcome: AlertChannelOutcome.Failed, SendError: "SMTP: refused",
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
        for (var seed = FirstSeed; seed < FirstSeed + Sequences && differences.Count < 8; seed++)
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

    private static List<Step> Parse(string steps) =>
        steps.Split(' ').Select(s => s.Split(':')).Select(p => new Step(p[0], p.Length > 1 ? int.Parse(p[1]) : 0)).ToList();

    private const string Paged = "queue:20 queue:20 queue:20";

    [Fact]
    public async Task AnAlertFromBeforeTheRestart_Clears_AfterTheHistoryCouldNotBeReadOnce()
    {
        var h = new Harness();
        h.Settings.RunnableQueueEnabled = true;
        var reads = 0;
        h.OpenFireReader = (_, _) => ++reads == 1
            ? throw new InvalidOperationException("history read failed")
            : Task.FromResult(AlertHistoryStanding.Of(new AlertHistoryFire(h.Now.AddMinutes(-20), 20, CriticalContext)));
        var engine = h.Build();
        for (var i = 0; i < 2; i++)
        {
            h.Now = h.Now.AddMinutes(1);
            h.Adapter.RunnableQueue = Enumerable.Range(0, 3).Select(m => new RunnableQueueSample(h.Now.AddMinutes(-m), 2, 8, 4)).ToList();
            await engine.EvaluateServerAsync(Harness.Snapshot());
        }

        Assert.False(Assert.Single(h.Resolutions, r => r.MetricName == RunnableQueueEvaluator.MetricName).ReachedNobody);
    }

    [Theory]
    /* The alert ends after a restart, by a quiet reading or by 30 minutes without a usable one. */
    [InlineData(Paged + " pass:15 restart queue:2 queue:2 queue:2")]
    [InlineData(Paged + " pass:15 restart pass:15 pass:15")]
    /* The reads fail for 30 minutes. */
    [InlineData(Paged + " readfails pass:15 pass:15")]
    /* A second alert inside the cooldown of the first one rises from Warning to Critical. */
    [InlineData(Paged + " queue:2 queue:2 queue:2 queue:2 queue:9 queue:9 queue:9 queue:9 queue:9 queue:40 queue:40")]
    public async Task AShortSequence_AgreesWithTheRules(string steps) =>
        Assert.Null(await RunAsync(Parse(steps), cooldownMinutes: 30));

    [Fact]
    public async Task TheEndAfterFailedReads_DoesNotClaimThatTheDataIsMissing()
    {
        var (noData, failed) = (new Harness(), new Harness());
        Assert.Null(await RunAsync(Parse(Paged + " pass:15 pass:31"), cooldownMinutes: 30, noData));
        Assert.Null(await RunAsync(Parse(Paged + " readfails pass:15 pass:15"), cooldownMinutes: 30, failed));

        var (withoutData, afterFailures) = (Assert.Single(noData.Resolutions), Assert.Single(failed.Resolutions));
        Assert.True(withoutData.NotRechecked);
        Assert.True(afterFailures.NotRechecked);
        Assert.NotEqual(withoutData.Message, afterFailures.Message);
    }

    [Fact]
    public async Task ACriticalAfterAHeldWarning_PassesTheChannelCooldownOfAPageFromBeforeTheRestart()
    {
        var h = new Harness();
        const string steps = Paged + " queue:2 queue:2 queue:2 queue:2 queue:2 restart"
            + " queue:9 queue:9 queue:9 queue:9 queue:9 queue:9 queue:40 queue:40";
        Assert.Null(await RunAsync(Parse(steps), cooldownMinutes: 30, h));

        Assert.Single(h.Resolutions);
        Assert.Contains(h.Deliverer.Outcomes, o => o.Hold is not null);
        var page = h.Deliverer.Outcomes[^1];
        Assert.Equal(AlertSeverityLevel.Critical, page.Severity);
        Assert.True(page.Context!.EscalationBypassesCooldown);
    }
}
