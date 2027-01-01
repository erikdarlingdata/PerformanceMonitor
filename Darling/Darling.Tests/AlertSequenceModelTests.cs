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
/// Runs long fixed-seed event sequences through the real <see cref="AlertEngine"/> and through a small model of the rules in
/// docs/alerts.md. A difference fails with the shortest sequence that still shows it.
/// </summary>
public sealed class AlertSequenceModelTests
{
    /* Seeds 722 and 763 reach a clear that is lost over a restart. */
    private const int FirstSeed = 701;
    private const int Sequences = 300;
    private const int Steps = 120;

    /* A send that reaches nobody is tried again after 1, 2, 4 ... minutes, never later than the cooldown. */
    private sealed class SendClock(TimeSpan cooldown)
    {
        private DateTime _lastFailure;
        public DateTime NextUtc { get; private set; }
        public int Failures { get; private set; }

        public void Sent(DateTime now, string result)
        {
            if (result != "failed")
            {
                (Failures, NextUtc) = (0, now + cooldown);
                return;
            }

            Failures = now - _lastFailure > 2 * cooldown ? 1 : Failures + 1;
            _lastFailure = now;
            var wait = TimeSpan.FromMinutes(Math.Pow(2, Math.Min(Failures - 1, 10)));
            NextUtc = now + (wait < cooldown ? wait : cooldown);
        }

        public void Ready() => NextUtc = default;

        public void Forget() => (Failures, NextUtc) = (0, default);
    }

    private sealed class World
    {
        /// <summary>The email and webhook cooldown of an incident, apart from the alert's own.</summary>
        public static readonly TimeSpan ChannelCooldown = TimeSpan.FromMinutes(15);

        public DateTime Now, SampleAt, ChannelFreeAt;
        public bool Failing, Muted, Suppressed, CollectorStopped, ReadFails;
        public int Limit;
        /// <summary>What the channels answer in this check, set before the engine runs.</summary>
        public string Answer = "told";
        public string SendResult => Muted ? "muted" : Answer;
        public void Ask() => Answer = Now < ChannelFreeAt ? "held" : Failing ? "failed" : "told";
    }

    private interface IModel
    {
        /// <summary>What must be sent for this check, or null. A clear is due whether the server is silenced or not.</summary>
        string? Check(World w, double? reading, bool fresh);
        void Restart(DateTime now);
        void Arrive(DateTime at, int waitSeconds) { }
    }

    /// <summary>High CPU: 5 readings open, 15 minutes under the bar close, one page per incident and one more for a rise.</summary>
    private sealed class CpuModel(TimeSpan cooldown) : IModel
    {
        private readonly SendClock _clock = new(cooldown);
        private int _streak;
        private bool _open;
        private DateTime? _underSince;
        private int _told, _muted;             /* tiers: 0 none, 1 Warning, 2 Critical */
        private DateTime _mutedAt;

        public string? Check(World w, double? reading, bool fresh)
        {
            if (reading is not { } value)
            {
                return null;
            }

            if (value < w.Limit)
            {
                if (!fresh)
                {
                    _underSince ??= _open ? w.SampleAt : null;
                    return null;
                }

                _streak = 0;
                _underSince ??= w.Now;
                if (!_open || w.Now - _underSince < TimeSpan.FromMinutes(15))
                {
                    _underSince = _open ? _underSince : null;
                    return null;
                }

                var told = _told > 0;
                (_open, _told, _muted, _underSince) = (false, 0, 0, null);
                _clock.Ready();
                return told ? "clear" : null;
            }

            _underSince = null;
            _streak += fresh ? 1 : 0;
            _open |= _streak >= 5;
            if (!_open || w.Suppressed)
            {
                return null;
            }

            var tier = value >= 95 ? 2 : 1;
            var hidden = w.Now - _mutedAt < cooldown ? _muted : 0;
            var rise = Math.Max(_told, hidden) > 0 && tier > Math.Max(_told, hidden);
            var ready = w.Now >= _clock.NextUtc;
            if (_told > 0 ? !rise || (_clock.Failures > 0 && !ready) : !ready && !(rise && _clock.Failures == 0))
            {
                return null;
            }

            _clock.Sent(w.Now, w.SendResult);
            (_muted, _mutedAt) = w.Muted ? (tier, w.Now) : (0, default);
            _told = w.SendResult == "told" ? tier : _told;
            return $"{w.SendResult} {tier}";
        }

        public void Restart(DateTime now)
        {
            (_underSince, _muted) = (null, 0);
            _clock.Forget();
        }
    }

    /// <summary>Blocking Detected: new waits in the last hour page, old ones never again, and a clear needs a later collector run.</summary>
    private sealed class BlockingModel(TimeSpan cooldown) : IModel
    {
        private readonly SendClock _clock = new(cooldown);
        private readonly List<(DateTime At, int Wait)> _waits = [];
        private int _covered, _countAtPage, _lastCount, _lastWorst, _seen;
        private bool _open, _told, _unknown;
        private DateTime _seenAt, _lastRun;
        private DateTime? _dueSince;

        public void Arrive(DateTime at, int waitSeconds) => _waits.Add((at, waitSeconds));

        public string? Check(World w, double? reading, bool fresh)
        {
            _lastRun = w.CollectorStopped ? _lastRun : w.Now.AddSeconds(-5);
            if (w.ReadFails)
            {
                return null;
            }

            var window = _waits.Where(e => e.At > w.Now.AddHours(-1)).ToList();
            var news = _waits.Skip(_covered).Where(e => e.At > w.Now.AddHours(-1)).ToList();
            var worst = window.Select(e => e.Wait).DefaultIfEmpty(0).Max();
            if (window.Count < w.Limit && worst < 60)
            {
                return Quiet(w);
            }

            /* Waits that come while a clear is due are a new alert, counted from nothing. */
            _countAtPage = _dueSince is null ? Math.Min(_countAtPage, window.Count) : 0;
            _dueSince = null;
            var due = news.Any(e => e.Wait >= 60) || (window.Count >= w.Limit && news.Any(e => e.Wait >= 15));
            var pages = news.Any(e => e.Wait >= 60) || (due && window.Count > _countAtPage);
            _open |= due;
            if (_open)
            {
                _seenAt = _waits.Count > _seen || window.Count > _lastCount ? w.Now : _seenAt;
                (_seen, _lastCount, _lastWorst) = (_waits.Count, window.Count, worst);
            }

            if (!pages || w.Suppressed || w.Now < _clock.NextUtc)
            {
                return null;
            }

            _clock.Sent(w.Now, w.SendResult);
            /* A held page told nobody, so its waits stay new and the alert's cooldown sets the next try. */
            if (w.SendResult is not ("failed" or "held"))
            {
                (_covered, _countAtPage) = (_waits.Count, window.Count);
                _told |= w.SendResult == "told";
            }

            return w.SendResult;
        }

        private string? Quiet(World w)
        {
            if (!_open)
            {
                return null;
            }

            var stillOver = _unknown || _lastCount >= w.Limit || _lastWorst >= 60;
            if (stillOver && _lastRun <= _seenAt)
            {
                _dueSince ??= w.Now;
                if (w.Now - _dueSince < TimeSpan.FromMinutes(30))
                {
                    return null;
                }
            }

            var told = _told;
            (_open, _told, _unknown, _dueSince, _countAtPage, _lastCount) = (false, false, false, null, 0, 0);
            return told ? "clear" : null;
        }

        public void Restart(DateTime now)
        {
            _clock.Forget();
            _unknown = _open;
            _seenAt = now;
            _dueSince = _dueSince is null ? null : now;
        }
    }

    private readonly record struct Step(string Do, int Arg = 0)
    {
        public override string ToString() => $"{Do}:{Arg}";
    }

    private static List<Step> Generate(int seed, bool cpu)
    {
        var random = new Random(seed);
        int Pick(params int[] values) => values[random.Next(values.Length)];
        var steps = new List<Step>();
        while (steps.Count < Steps)
        {
            switch (random.Next(20))
            {
                case < 8:
                    /* A run, so that the 5 readings and the 15 minutes are reached often. */
                    var step = cpu ? new Step("read", Pick(60, 79, 80, 90, 95, 97)) : new Step("wait", Pick(5, 20, 60));
                    steps.AddRange(Enumerable.Repeat(step, cpu ? Pick(1, 4, 5, 8) : Pick(1, 1, 2, 3)));
                    break;
                case < 11: steps.Add(new Step("pass", Pick(1, 4, 5, 6, 15, 31, 61))); break;
                case 11: steps.Add(cpu ? new Step("missing") : new Step("readfails")); break;
                case 12: steps.Add(new Step(cpu ? "stale" : "collector", 1)); break;
                case < 15: steps.Add(new Step("sendfails")); break;
                case 15: steps.Add(new Step("mute")); break;
                case 16: steps.Add(new Step("suppress")); break;
                case 17: steps.Add(new Step("limit", cpu ? Pick(80, 90, 96) : Pick(1, 3, 5))); break;
                default: steps.Add(new Step("restart")); break;
            }
        }

        return steps;
    }

    /// <summary>Runs both and returns the first difference, or null.</summary>
    private static async Task<string?> RunAsync(IReadOnlyList<Step> steps, bool cpu, int cooldownMinutes)
    {
        var h = new Harness();
        var w = new World { Now = h.Now, Limit = cpu ? 80 : 3 };
        h.Settings.CooldownMinutes = cooldownMinutes;
        h.Settings.CpuEnabled = cpu;
        h.Settings.BlockingEnabled = !cpu;
        var limitProperty = cpu ? (Action<int>)(v => h.Settings.CpuThresholdPercent = v) : v => h.Settings.BlockingCountThreshold = v;
        limitProperty(w.Limit);
        h.Settings.BlockingWaitSecondsThreshold = 60;
        h.IsMuted = _ => w.Muted;
        h.Deliverer.Report = o => o.Muted || o.Hold is not null ? null
            : w.Answer == "held" ? Held
            : w.Answer == "failed" ? Failed : null;

        var fires = new List<(DateTime At, AlertSeverityLevel Tier)>();
        var clears = new List<DateTime>();
        h.OpenFireReader = (q, _) => Task.FromResult(new AlertHistoryStanding(
            fires.Where(f => f.At < q.UntilUtc).Reverse().Select(f => new AlertHistoryFire(f.At, 90, Context(f.Tier))).ToList(),
            clears.Where(c => c < q.UntilUtc).Reverse().Select(c => new AlertHistoryClear(c, null, null)).ToList()));
        h.EscalationSeedReader = (q, _) =>
        {
            var last = fires.LastOrDefault(f => f.At >= q.SinceUtc && f.At < q.UntilUtc);
            return Task.FromResult(last == default || clears.Any(c => c >= last.At) ? null : (AlertSeverityLevel?)last.Tier);
        };

        var cooldown = TimeSpan.FromMinutes(cooldownMinutes);
        IModel model = cpu ? new CpuModel(cooldown) : new BlockingModel(cooldown);
        var engine = h.Build();
        var lastRun = w.Now;
        var sample = w.Now;
        double? reading = null;
        DateTime? owed = null;
        h.Adapter.CollectorReadsOf = c => new CollectorReads(c, lastRun, 1);
        var rows = new List<BlockedProcessAlertRow>();

        for (var i = 0; i < steps.Count; i++)
        {
            var (what, arg) = steps[i];
            switch (what)
            {
                case "sendfails": w.Failing = !w.Failing; continue;
                case "mute": w.Muted = !w.Muted; continue;
                case "suppress": w.Suppressed = !w.Suppressed; continue;
                case "collector": w.CollectorStopped = !w.CollectorStopped; continue;
                case "limit": w.Limit = arg; limitProperty(arg); continue;
                case "restart":
                    h.Now = w.Now = w.Now.AddSeconds(1);
                    engine = h.Build();
                    model.Restart(w.Now);
                    /* The first check after the start loads the saved state, so it is part of the restart. */
                    break;
            }

            w.ReadFails = h.Adapter.BlockingThrows = what == "readfails";
            if (what != "restart")
            {
                h.Now = w.Now = w.Now.AddMinutes(what == "pass" ? arg : 1);
            }

            var fresh = what is "read" or "missing";
            if (fresh)
            {
                (sample, reading) = (w.Now, what == "read" ? arg : null);
            }

            var runs = !w.CollectorStopped;
            lastRun = runs ? w.Now.AddSeconds(-5) : lastRun;
            if (what == "wait" && runs)
            {
                var row = AlertEngineTests.BlockingRow(1000 + i);
                (row.EventTime, row.WaitTimeMs) = (lastRun, arg * 1000L);
                rows.Add(row);
                model.Arrive(lastRun, arg);
            }

            h.Adapter.Blocking.Clear();
            h.Adapter.Blocking.AddRange(rows.Where(r => r.EventTime > w.Now.AddHours(-1)));

            w.Ask();
            var (outcomes, resolutions) = (h.Deliverer.Outcomes.Count, h.Resolutions.Count);
            await engine.EvaluateServerAsync(new AlertServerSnapshot(
                "seq", "seq", true, reading, reading, false, w.Suppressed, sample) with { CpuSampleUtcOnly = sample });

            var got = new List<string>();
            foreach (var clear in h.Resolutions.Skip(resolutions))
            {
                clears.Add(w.Now);
                if (!clear.ReachedNobody)
                {
                    got.Add("clear");
                }
            }

            foreach (var o in h.Deliverer.Outcomes.Skip(outcomes).Where(o => o.Hold is null))
            {
                var result = o.Muted ? "muted" : w.Answer;
                got.Add(cpu ? $"{result} {(o.Severity == AlertSeverityLevel.Critical ? 2 : 1)}" : result);
                if (result == "told")
                {
                    /* A row after the clear of the same pass, as in the stores. */
                    fires.Add((w.Now.AddMilliseconds(1), o.Severity ?? AlertSeverityLevel.Warning));
                    /* Every blocking row here is the same incident. A restart keeps this time, as history does. */
                    w.ChannelFreeAt = cpu ? default : w.Now + World.ChannelCooldown;
                }
            }

            w.SampleAt = sample;
            var expected = model.Check(w, reading, fresh);
            if (w.Suppressed)
            {
                /* The clear waits for the end of the silence. */
                owed = expected == "clear" ? owed ?? w.Now : owed;
                expected = null;
            }
            else if (owed is { } ended)
            {
                expected = expected is null ? "clear" : $"clear+{expected}";
                owed = null;
                if (!h.Resolutions.Skip(resolutions).Any(r => r.Message.Contains(EndedAt(ended), StringComparison.Ordinal)))
                {
                    return $"step {i} ({steps[i]}): no clear says {EndedAt(ended)}";
                }
            }

            var actual = got.Count == 0 ? null : string.Join("+", got);
            if (expected != actual)
            {
                return $"step {i} ({steps[i]}): expected {expected ?? "nothing"}, engine sent {actual ?? "nothing"}";
            }
        }

        return null;
    }

    private static string EndedAt(DateTime ended) => $"ended at {ended:yyyy-MM-dd HH:mm} UTC";

    private static string Context(AlertSeverityLevel tier) =>
        AlertContextSerializer.Serialize(new AlertContext { SeverityOverride = tier })!;

    private static readonly AlertDelivery Failed = AlertDelivery.FromFanout(
        new EmailFanoutResult(
            EmailOutcome: AlertChannelOutcome.Failed, SendError: "SMTP: refused",
            WebhookOutcome: AlertChannelOutcome.NotAttempted, WebhookSendError: null, AnyChannelConfigured: true),
        muted: false, trayChannelPresent: false);

    private static readonly AlertDelivery Held = AlertDelivery.FromFanout(
        new EmailFanoutResult(
            EmailOutcome: AlertChannelOutcome.Throttled, SendError: null,
            WebhookOutcome: AlertChannelOutcome.NotAttempted, WebhookSendError: null, AnyChannelConfigured: true),
        muted: false, trayChannelPresent: false);

    private static async Task<string> ShrinkAsync(List<Step> steps, bool cpu, int cooldown)
    {
        for (var size = steps.Count / 2; size > 0;)
        {
            var cut = false;
            for (var at = 0; at + size <= steps.Count; at++)
            {
                var shorter = steps.Take(at).Concat(steps.Skip(at + size)).ToList();
                if (await RunAsync(shorter, cpu, cooldown) is not null)
                {
                    (steps, cut) = (shorter, true);
                    at--;
                }
            }

            size = cut ? Math.Min(size, steps.Count) : size / 2;
        }

        return $"cooldown {cooldown}: {string.Join(' ', steps)} => {await RunAsync(steps, cpu, cooldown)}";
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task TheEngineAgreesWithTheRules_OverLongSequences(bool cpu)
    {
        var differences = new List<string>();
        for (var seed = FirstSeed; seed < FirstSeed + Sequences && differences.Count < 8; seed++)
        {
            var steps = Generate(seed, cpu);
            var cooldown = seed % 2 == 0 ? 5 : 30;
            if (await RunAsync(steps, cpu, cooldown) is not null)
            {
                differences.Add($"seed {seed}, {await ShrinkAsync(steps, cpu, cooldown)}");
            }
        }

        Assert.True(differences.Count == 0, string.Join("\n", differences));
    }

    private static List<Step> Parse(string steps) =>
        steps.Split(' ').Select(s => s.Split(':')).Select(p => new Step(p[0], p.Length > 1 ? int.Parse(p[1]) : 0)).ToList();

    [Theory]
    [InlineData("wait:60 collector pass:61 suppress collector wait:60 collector suppress pass:61 restart pass:61")]
    [InlineData("wait:60 collector pass:61 sendfails collector wait:60 collector pass:61 restart pass:61")]
    public async Task Blocking_APagedAlert_StillClearsAfterARestart_WhenTheNewWaitsReachedNobody(string steps) =>
        Assert.Null(await RunAsync(Parse(steps), cpu: false, cooldownMinutes: 5));

    /* The count page goes out, the long wait comes 6 minutes later inside the channel's 15, and the last step is past them. */
    [Theory]
    [InlineData("wait:20 wait:20 wait:20 pass:5 wait:60 pass:10")]
    [InlineData("wait:20 wait:20 wait:20 pass:5 wait:60 restart pass:10")]
    public async Task Blocking_APageTheChannelCooldownHeld_IsSentWhenTheBlockStillStands(string steps) =>
        Assert.Null(await RunAsync(Parse(steps), cpu: false, cooldownMinutes: 5));

    [Theory]
    [InlineData("read:90 read:90 read:90 read:90 read:90 suppress read:60 pass:15 read:60 suppress restart read:90 read:90 read:90 read:90 read:90")]
    [InlineData("read:97 read:97 read:97 read:97 read:97 suppress read:60 pass:15 read:60 read:97 read:97 read:97 read:97 read:97 restart suppress read:97 pass:31 read:97")]
    [InlineData("read:90 read:90 read:90 read:90 read:90 suppress read:60 pass:15 read:60 restart read:97 read:97 read:97 read:97 read:97 suppress read:90 pass:31 read:90")]
    public async Task Cpu_AnIncidentThatEndedUnderSuppression_DoesNotSwallowTheNextOneAfterARestart(string steps) =>
        Assert.Null(await RunAsync(Parse(steps), cpu: true, cooldownMinutes: 30));

    /* The long passes end the incident: 15 minutes of CPU under the bar, or no waits in the last hour. */
    private const string CpuAlertThatEndsInSilence = "read:90 read:90 read:90 read:90 read:90 suppress read:60 pass:15 read:60";
    private const string BlockingAlertThatEndsInSilence = "wait:60 suppress pass:61 pass:5";

    [Theory]
    [InlineData(true, CpuAlertThatEndsInSilence + " suppress pass:1 pass:1")]
    [InlineData(true, CpuAlertThatEndsInSilence + " restart suppress restart pass:1 restart")]
    [InlineData(true, CpuAlertThatEndsInSilence + " read:97 read:97 read:97 read:97 read:97 suppress read:97 pass:1")]
    [InlineData(false, BlockingAlertThatEndsInSilence + " suppress pass:1 pass:1")]
    [InlineData(false, BlockingAlertThatEndsInSilence + " restart suppress restart pass:1 restart")]
    [InlineData(false, BlockingAlertThatEndsInSilence + " wait:60 suppress pass:1 pass:1")]
    public async Task AnAlertThatEndsWhileTheServerIsSilenced_ClearsOnceAfterwards(bool cpu, string steps) =>
        Assert.Null(await RunAsync(Parse(steps), cpu, cooldownMinutes: 5));

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task DatabasesThatRecoverWhileTheServerIsSilenced_EachClearBeforeANewAlert(bool restarted)
    {
        var h = new Harness();
        h.Settings.DatabaseStateEnabled = true;
        DatabaseStateInfo Offline(string name) =>
            new() { DatabaseName = name, StateDesc = "OFFLINE", ExpectedState = "ONLINE", LastAlertedState = "" };
        h.Adapter.DatabaseStates.AddRange([Offline("Archive"), Offline("Sales")]);
        var engine = h.Build();
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);

        h.Now = h.Now.AddMinutes(10);
        h.Adapter.DatabaseStates.Clear();
        await engine.EvaluateServerAsync(Harness.Snapshot(suppressed: true));
        Assert.Empty(h.Resolutions);

        var clearsBeforeTheAlert = 0;
        h.Deliverer.Report = _ =>
        {
            clearsBeforeTheAlert = h.Resolutions.Count;
            return null;
        };
        h.Now = h.Now.AddMinutes(60);
        h.Adapter.DatabaseStates.Add(Offline("Archive"));
        engine = restarted ? h.Build() : engine;
        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Equal(3, h.Deliverer.Outcomes.Count);
        Assert.Equal(2, clearsBeforeTheAlert);
        Assert.Equal(["Archive", "Sales"], h.Resolutions.Select(r => r.Subject).Order());
        Assert.All(h.Resolutions, r => Assert.Contains(EndedAt(h.Now.AddMinutes(-60)), r.Message, StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Deadlocks_APagedAlert_StillClearsAfterARestart_WhenTheNewOnesReachedNobody(bool suppressed)
    {
        var h = new Harness();
        h.Settings.DeadlockEnabled = true;
        var lastRun = h.Now;
        h.Adapter.CollectorReadsOf = c => new CollectorReads(c, lastRun, 1);
        var engine = h.Build();

        async Task SweepAsync(int minutes, bool deadlock, bool collectorRan, bool quiet = false)
        {
            h.Now = h.Now.AddMinutes(minutes);
            lastRun = collectorRan ? h.Now.AddSeconds(-5) : lastRun;
            h.Adapter.Deadlocks.Clear();
            if (deadlock)
            {
                var row = AlertEngineTests.DeadlockRow();
                row.NewestSampleUtc = lastRun;
                h.Adapter.Deadlocks.Add(row);
            }

            await engine.EvaluateServerAsync(Harness.Snapshot(suppressed: quiet));
        }

        await SweepAsync(1, deadlock: true, collectorRan: true);
        Assert.Single(h.Deliverer.Outcomes);
        await SweepAsync(61, deadlock: false, collectorRan: false);
        h.Deliverer.Report = _ => Failed;
        await SweepAsync(1, deadlock: true, collectorRan: true, quiet: suppressed);
        await SweepAsync(61, deadlock: false, collectorRan: false);
        Assert.Empty(h.Resolutions);

        engine = h.Build();
        await SweepAsync(1, deadlock: false, collectorRan: true);
        await SweepAsync(1, deadlock: false, collectorRan: true);

        Assert.Single(h.Resolutions);
    }
}
