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
/// Runs long fixed-seed event sequences through the Client Timeouts check of the real <see cref="AlertEngine"/> and through a small
/// model of its rules in docs/alerts.md. A difference fails with the shortest sequence that still shows it.
/// </summary>
public sealed class ClientTimeoutsSequenceTests
{
    private const int FirstSeed = 1401;
    private const int Sequences = 300;
    private const int Steps = 120;

    /// <summary>A run of the attention collector. <paramref name="Read"/> is false when it could not read the database.</summary>
    private sealed record Run(DateTime At, int Count, bool Read);

    private sealed class World
    {
        public DateTime Now;
        public bool Failing, Suppressed, ReadFails;
        public int Warning = 10, Critical = 60;

        /// <summary>0 mutes nothing, 1 the client application that has half of the events, 2 everything.</summary>
        public int Mute;

        public List<Run> Runs { get; } = [];
        public DateTime? LastRead => Runs.LastOrDefault(r => r.Read)?.At;
    }

    private sealed class Model(TimeSpan cooldown, bool lite)
    {
        private static readonly TimeSpan Stale = TimeSpan.FromMinutes(30);

        /// <summary>Events that the open alert is about. The clear needs a read of their database after <paramref name="Seen"/>.</summary>
        private sealed record Source(DateTime Seen, DateTime? QuietSince);

        private bool _open, _told, _recorded, _warned, _paged;
        private double _rate, _recordedRate;
        private Source? _events, _fromBefore;
        private DateTime? _clearDue, _sentOn, _mutedOn;
        private DateTime _lastUsable, _nextSend, _nextMuted, _lastFailure;
        private int _failures;

        /// <summary>What must be recorded or sent for this check, or null. A clear is due whether the server is silenced or not.</summary>
        public string? Check(World w)
        {
            if (w.ReadFails || Reading(w) is not { } reading)
            {
                var overdue = _clearDue is not null && Unread(w) is { Count: > 0 } waiting && waiting.TrueForAll(s => WaitedLong(s, w.Now));
                return _open && (overdue || w.Now - _lastUsable >= Stale) ? Close("unchecked") : null;
            }

            _lastUsable = w.Now;
            var full = Math.Round(reading.Total / reading.Minutes, 2, MidpointRounding.AwayFromZero);
            if (full < w.Warning)
            {
                return _open ? Quiet(w) : null;
            }

            var judged = Math.Round((w.Mute == 2 ? 0 : w.Mute == 1 ? reading.Total / 2 : reading.Total) / reading.Minutes, 2, MidpointRounding.AwayFromZero);
            var muted = judged < w.Warning;
            (_open, _rate) = (true, muted ? full : judged);
            _fromBefore = _fromBefore is { } old ? old with { QuietSince = old.QuietSince ?? _clearDue ?? w.Now } : null;
            (_events, _clearDue) = (new Source(reading.NewestEvents, null), null);
            if (w.Suppressed)
            {
                return null;
            }

            var grade = _rate >= w.Critical ? "critical" : "warning";
            if (muted)
            {
                /* The docs do not say how often: one row a cooldown, and only for a new run. */
                if (w.Now < _nextMuted || reading.Newest <= _mutedOn)
                {
                    return null;
                }

                (_nextMuted, _mutedOn, _recorded, _recordedRate) = (w.Now + cooldown, reading.Newest, true, _rate);
                return "muted " + grade;
            }

            /* A failed send is tried again after 1, 2, 4 ... minutes. A rise does not pass that wait. */
            var rise = grade == "critical" && _warned && !_paged && _failures == 0;
            _warned |= grade == "warning";
            /* The docs do not say it: the same newest run is never sent twice. */
            if (reading.Newest <= _sentOn || (!rise && w.Now < _nextSend))
            {
                return null;
            }

            if (w.Failing)
            {
                _failures = w.Now - _lastFailure > 2 * cooldown ? 1 : _failures + 1;
                _lastFailure = w.Now;
                var wait = TimeSpan.FromMinutes(Math.Pow(2, Math.Min(_failures - 1, 10)));
                (_nextSend, _sentOn) = (w.Now + (wait < cooldown ? wait : cooldown), null);
                /* Lite cannot tell whether the toast of a failed send showed, so somebody may know of the alert. */
                _told |= lite;
                return "failed " + grade;
            }

            (_failures, _nextSend, _sentOn, _told, _recorded, _recordedRate) = (0, w.Now + cooldown, reading.Newest, true, true, _rate);
            _paged |= grade == "critical";
            return "told " + grade;
        }

        /// <summary>
        /// The cooldowns are in memory, and an alert with no row in the history is not open after a restart. The events of an open one are
        /// not known any more, so its clear needs a read after the restart.
        /// </summary>
        public void Restart(DateTime now)
        {
            (_open, _warned, _paged, _rate, _lastUsable) = (_open && _recorded, false, false, _recordedRate, now);
            (_failures, _nextSend, _nextMuted, _sentOn, _mutedOn) = (0, default, default, null, null);
            (_events, _fromBefore, _clearDue) = (null, _open ? new Source(now, null) : null, null);
        }

        /// <summary>No events now. A mute or a raised limit ends the alert at once, else a run must have read the database since.</summary>
        private string? Quiet(World w)
        {
            if (w.Mute == 2 || _rate < w.Warning)
            {
                return Close("clear");
            }

            _clearDue ??= w.Now;
            var unread = Unread(w);
            return unread.Count == 0 ? Close("clear")
                : unread.TrueForAll(s => WaitedLong(s, w.Now)) ? Close("unchecked")
                : null;
        }

        private List<Source> Unread(World w) =>
            new[] { _events, _fromBefore }.OfType<Source>().Where(s => !(w.LastRead > s.Seen)).ToList();

        private bool WaitedLong(Source s, DateTime now) =>
            now - (s.QuietSince < _clearDue ? s.QuietSince.Value : _clearDue!.Value) >= Stale;

        private string? Close(string how)
        {
            var told = _told;
            (_open, _told, _recorded, _warned, _paged) = (false, false, false, false, false);
            (_events, _fromBefore, _clearDue) = (null, null, null);
            return told ? how : null;
        }

        /// <summary>The runs that cover the last 3 minutes. The first run before them only says where the time starts.</summary>
        private static (double Total, double Minutes, DateTime Newest, DateTime NewestEvents)? Reading(World w)
        {
            var runs = w.Runs.Where(r => r.At >= w.Now.AddMinutes(-60)).Reverse().ToList();
            /* The docs do not say how old the newest run may be, so the evaluator's own measure is used. */
            if (runs.Count < 2 || runs[0].At < w.Now.AddMinutes(-RunnableQueueEvaluator.FallbackWindowOfTimes(runs.Select(r => r.At).ToList())))
            {
                return null;
            }

            var start = runs.FindIndex(1, r => runs[0].At - r.At >= TimeSpan.FromMinutes(3));
            start = start < 0 ? runs.Count - 1 : start;
            var used = runs.Take(start).ToList();
            return (used.Sum(r => r.Count), Math.Max(1, (runs[0].At - runs[start].At).TotalMinutes), runs[0].At,
                used.FirstOrDefault(r => r.Count > 0)?.At ?? default);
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
                    /* A run of the same count, so that the 3 minutes are full of it often. */
                    steps.AddRange(Enumerable.Repeat(new Step("run", Pick(0, 0, 4, 14, 24, 70, 140)), Pick(1, 3, 4, 6)));
                    break;
                case 9: steps.AddRange(Enumerable.Repeat(new Step("unread"), Pick(1, 4, 6))); break;
                case < 13: steps.Add(new Step("pass", Pick(1, 2, 4, 6, 15, 31, 61, 120))); break;
                case 13: steps.Add(new Step("readfails")); break;
                case 14: steps.Add(new Step("sendfails")); break;
                case 15: steps.Add(new Step("mute", Pick(0, 0, 1, 2))); break;
                case 16: steps.Add(new Step("suppress")); break;
                case 17: steps.Add(new Step("limit", Pick(5, 10, 20))); break;
                default: steps.Add(new Step("restart")); break;
            }
        }

        return steps;
    }

    /// <summary>Runs both and returns the first difference, or null.</summary>
    private static async Task<string?> RunAsync(IReadOnlyList<Step> steps, int cooldownMinutes, bool lite, Harness? h = null)
    {
        h ??= new Harness();
        var w = new World { Now = h.Now };
        h.Settings.CooldownMinutes = cooldownMinutes;
        h.Settings.CpuEnabled = false;
        h.Settings.BlockingEnabled = false;
        h.Settings.ClientTimeoutsEnabled = true;
        h.IsMuted = m => w.Mute == 2 || (w.Mute == 1 && m.ClientAppName == "app1");
        h.Adapter.CollectorReadsOf = c => new CollectorReads(c, w.Runs.LastOrDefault()?.At, 1, new Dictionary<string, DateTime?> { ["db"] = w.LastRead });
        h.Deliverer.Report = o => w.Failing && !o.Muted && o.Hold is null ? Failed with { ReachedSomebody = lite } : null;

        var history = new SequenceAlertHistory(lite);
        var historyFails = false;
        h.OpenFireReader = (q, _) => historyFails ? throw new InvalidOperationException("history is down") : Task.FromResult(history.Answer(q));

        var model = new Model(TimeSpan.FromMinutes(cooldownMinutes), lite);
        var engine = h.Build();
        string? owed = null;

        for (var i = 0; i < steps.Count; i++)
        {
            var (what, arg) = steps[i];
            switch (what)
            {
                case "sendfails": w.Failing = !w.Failing; continue;
                case "historyfails": historyFails = !historyFails; continue;
                case "mute": w.Mute = arg; continue;
                case "suppress": w.Suppressed = !w.Suppressed; continue;
                case "readfails": w.ReadFails = !w.ReadFails; continue;
                case "limit":
                    (w.Warning, w.Critical) = (arg, arg * 6);
                    h.Settings.ClientTimeoutsWarningPerMinute = w.Warning;
                    h.Settings.ClientTimeoutsCriticalPerMinute = w.Critical;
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

            if (what is "run" or "unread")
            {
                w.Runs.Add(new Run(w.Now, arg, what == "run"));
            }

            /* A window without its run times makes the check throw, as a failed read does. */
            var stored = w.Runs.Where(r => r.At >= w.Now.AddMinutes(-60)).ToList();
            var counted = stored.Where(r => r.Count > 0).ToList();
            h.Adapter.Attention = AttentionWindow.Empty with
            {
                RunTimes = w.ReadFails ? null! : stored.Select(r => r.At).ToList(),
                Counts = counted.Select(r => new AttentionCountRow(r.At, r.Count)).ToList(),
                SampleGroups = counted.SelectMany(r => new[] { "app1", "app2" }
                    .Select(app => new AttentionSampleGroup(r.At, "db", app, r.Count / 2))).ToList(),
            };

            var (outcomes, resolutions) = (h.Deliverer.Outcomes.Count, h.Resolutions.Count);
            await engine.EvaluateServerAsync(new AlertServerSnapshot("seq", "seq", true, null, null, false, w.Suppressed, w.Now));

            var got = new List<string>();
            foreach (var clear in h.Resolutions.Skip(resolutions))
            {
                history.Clears.Add(w.Now);
                if (!clear.ReachedNobody)
                {
                    got.Add(clear.NotRechecked ? "unchecked" : "clear");
                }
            }

            foreach (var o in h.Deliverer.Outcomes.Skip(outcomes))
            {
                var result = o.Muted ? "muted" : w.Failing ? "failed" : "told";
                got.Add($"{result} {(o.Severity == AlertSeverityLevel.Critical ? "critical" : "warning")}");
                /* A row after the clear of the same pass, as in the stores. */
                history.Fire(w.Now.AddMilliseconds(1), result, o.NumericCurrentValue ?? 0);
            }

            var expected = model.Check(w);
            if (w.Suppressed)
            {
                /* The clear waits for the end of the silence. */
                owed = expected is "clear" or "unchecked" ? expected : owed;
                expected = null;
            }
            else if (owed is not null)
            {
                expected = expected is null ? owed : $"{owed}+{expected}";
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

    private const string Warned = "run:0 run:20 run:20 run:20";

    [Theory]
    /* The alert ends after a restart, by a quiet run or by 30 minutes without one. */
    [InlineData(Warned + " pass:15 restart run:0")]
    [InlineData(Warned + " pass:15 restart pass:15 pass:15")]
    /* The first history read after the restart fails and the second one answers. */
    [InlineData(Warned + " pass:15 historyfails restart historyfails run:0")]
    /* No run reads the database after the restart. */
    [InlineData(Warned + " pass:15 restart unread:0 unread:0 run:0")]
    /* The reads fail for 30 minutes. */
    [InlineData(Warned + " readfails pass:15 pass:15")]
    /* A second alert inside the cooldown of the first one rises from Warning to Critical. */
    [InlineData(Warned + " run:0 run:0 run:0 run:0 run:20 run:20 run:20 run:200 run:200")]
    public async Task AShortSequence_AgreesWithTheRules(string steps)
    {
        Assert.Null(await RunAsync(Parse(steps), cooldownMinutes: 30, lite: false));
        Assert.Null(await RunAsync(Parse(steps), cooldownMinutes: 30, lite: true));
    }

    [Fact]
    public async Task TheEndAfterFailedReads_DoesNotClaimThatTheDataIsMissing()
    {
        var (noData, failed) = (new Harness(), new Harness());
        Assert.Null(await RunAsync(Parse(Warned + " pass:15 pass:31"), cooldownMinutes: 30, lite: false, noData));
        Assert.Null(await RunAsync(Parse(Warned + " readfails pass:15 pass:15"), cooldownMinutes: 30, lite: false, failed));

        var (withoutData, afterFailures) = (Assert.Single(noData.Resolutions), Assert.Single(failed.Resolutions));
        Assert.True(withoutData.NotRechecked);
        Assert.True(afterFailures.NotRechecked);
        Assert.NotEqual(withoutData.Message, afterFailures.Message);
    }
}
