using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Runs long fixed-seed event sequences through the real <see cref="PgStandingAlerts"/> and through a small model of the
/// rules in docs/darling/alerts-and-notifications.md. A difference fails with the shortest sequence that still shows it.
/// </summary>
public sealed class PgStandingAlertSequenceTests
{
    private const int FirstSeed = 1;
    private const int Sequences = 300;
    private const int Steps = 120;
    private const string Metric = PostgresAlertEvaluator.StorageLowMetric;

    /* The end of an alert that reached nobody may be reported. The host sends that to no channel. */
    private const string Untold = "untold ";

    /// <summary>How many breaching collections start the alert and how many clear ones end it. Null: each answered read decides.</summary>
    private sealed record Setup(int CooldownMinutes, (int BreachSamples, int ClearSamples)? Gate);

    private sealed class World
    {
        public DateTime Now, SampleAt, OwnSampleAt;
        public bool Failing, Muted, SecondStopped;
        /* 0 no breach, 1 Warning, 2 Critical. The second subject has a run of its own, which can stop. */
        public int First, Second;
        public string SendResult => Muted ? "muted" : Failing ? "failed" : "told";
    }

    /* A send that reaches nobody is tried again after 1, 2, 4 ... minutes, never later than the cooldown. */
    private sealed class SendClock(TimeSpan cooldown)
    {
        private DateTime _lastFailure;
        private int _failures;
        public DateTime NextUtc { get; private set; }

        public void Sent(DateTime now, string result)
        {
            if (result != "failed")
            {
                (_failures, NextUtc) = (0, now + cooldown);
                return;
            }

            _failures = now - _lastFailure > 2 * cooldown ? 1 : _failures + 1;
            _lastFailure = now;
            var wait = TimeSpan.FromMinutes(Math.Pow(2, Math.Min(_failures - 1, 10)));
            NextUtc = now + (wait < cooldown ? wait : cooldown);
        }
    }

    private sealed class SubjectModel(string name, Setup setup)
    {
        private readonly Dictionary<int, SendClock> _clocks = [];
        private DateTime _counted;
        private int _breaching, _clear;
        private bool _started, _open, _told;

        /// <summary>What an answered read must send for this subject.</summary>
        public string? Check(World w, int tier, DateTime sampleAt)
        {
            if (setup.Gate is not { } gate)
            {
                _started = tier > 0;
            }
            else if (sampleAt != _counted)
            {
                _counted = sampleAt;
                (_breaching, _clear) = tier > 0 ? (_breaching + 1, 0) : (0, _clear + 1);
                _started = _started ? _clear < gate.ClearSamples : _breaching >= gate.BreachSamples;
            }

            if (!_started)
            {
                /* Unclear in the docs: a collection that counted for nothing is judged again when the limit changes. */
                _counted = _breaching == 0 ? default : _counted;
                return End();
            }

            /* Unclear in the docs: one dip under the limit neither sends nor ends anything. */
            if (tier == 0)
            {
                return null;
            }

            /* Unclear in the docs: an alert that starts again inside the cooldown stays quiet until the cooldown is over. */
            _open = true;
            var clock = _clocks.TryGetValue(tier, out var known) ? known : _clocks[tier] = new SendClock(TimeSpan.FromMinutes(setup.CooldownMinutes));
            if (w.Now < clock.NextUtc)
            {
                return null;
            }

            clock.Sent(w.Now, w.SendResult);
            _told |= w.SendResult == "told";
            return $"{w.SendResult} {name} {tier}";
        }

        public string? Release()
        {
            (_breaching, _clear, _started, _counted) = (0, 0, false, default);
            return End();
        }

        private string? End()
        {
            var sent = !_open ? null : (_told ? "" : Untold) + "clear " + name;
            (_open, _told) = (false, false);
            return sent;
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
                /* The two subjects' tiers, as first + 3 * second. A run, so that the counts are reached often. */
                case < 9: steps.AddRange(Enumerable.Repeat(new Step("read", Pick(0, 0, 1, 2, 3, 4, 5, 6)), Pick(1, 2, 3, 5))); break;
                case < 12: steps.Add(new Step("pass", Pick(1, 4, 5, 6, 15, 31, 61, 120))); break;
                case 12: steps.Add(new Step("nosample")); break;
                case 13: steps.Add(new Step("limit", random.Next(9))); break;
                case 14: steps.Add(new Step("secondstops")); break;
                case < 17: steps.Add(new Step("sendfails")); break;
                case 17: steps.Add(new Step("mute")); break;
                case 18: steps.Add(new Step("release")); break;
                default: steps.Add(new Step("restart")); break;
            }
        }

        return steps;
    }

    /// <summary>Runs both and returns the first difference, or null.</summary>
    private static async Task<string?> RunAsync(IReadOnlyList<Step> steps, Setup setup)
    {
        var w = new World { Now = new DateTime(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc) };
        w.SampleAt = w.OwnSampleAt = w.Now;
        var got = new List<string>();
        PgStandingAlerts Build() => new(
            () => w.Now,
            (o, _) =>
            {
                var answer = w.Failing && !o.Muted ? Failed : null;
                got.Add($"{(o.Muted ? "muted" : answer is null ? "told" : "failed")} {o.Subject} {(o.Severity == AlertSeverityLevel.Critical ? 2 : 1)}");
                return Task.FromResult<AlertDelivery?>(answer);
            },
            r =>
            {
                got.Add("clear " + r.Subject);
                return Task.CompletedTask;
            },
            _ => new MuteJudgment(w.Muted, null), new FailedSendBackoff(), NullLogger.Instance);
        SubjectModel[] Model() => [new("first", setup), new("second", setup)];

        var (alerts, model) = (Build(), Model());
        var snapshot = new AlertServerSnapshot("seq", "seq", true, null, null, false, false, null);
        for (var i = 0; i < steps.Count; i++)
        {
            var (what, arg) = steps[i];
            switch (what)
            {
                case "sendfails": w.Failing = !w.Failing; continue;
                case "mute": w.Muted = !w.Muted; continue;
                case "secondstops": w.SecondStopped = !w.SecondStopped; continue;
                case "restart": (alerts, model) = (Build(), Model()); continue;
            }

            w.Now = w.Now.AddMinutes(what == "pass" ? arg : 1);
            if (what == "read")
            {
                (w.SampleAt, w.First) = (w.Now, arg % 3);
                if (!w.SecondStopped)
                {
                    (w.OwnSampleAt, w.Second) = (w.Now, arg / 3);
                }
            }
            else if (what == "limit")
            {
                (w.First, w.Second) = (arg % 3, arg / 3);
            }

            got.Clear();
            var answered = what != "nosample";
            var read = new PgStandingRead(
                answered ? PostgresReadStatus.Ok : PostgresReadStatus.NoSample, w.SampleAt,
                answered ? [.. Findings(("first", w.First), ("second", w.Second))] : [])
            {
                ReleasedBecause = what == "release" ? "another server raises it" : null,
            };
            await alerts.ApplyAsync(
                snapshot, Metric, "cleared", s => s, read, setup.CooldownMinutes, () => { }, CancellationToken.None,
                setup.Gate, s => s == "second" ? w.OwnSampleAt : null);

            string?[] expected = what switch
            {
                "nosample" => [],
                "release" => [model[0].Release(), model[1].Release()],
                _ => [model[0].Check(w, w.First, w.SampleAt), model[1].Check(w, w.Second, w.OwnSampleAt)],
            };
            var must = expected.OfType<string>().Where(e => !e.StartsWith(Untold, StringComparison.Ordinal)).Order(StringComparer.Ordinal).ToList();
            var may = expected.OfType<string>().Except(must).Select(e => e[Untold.Length..]).ToList();
            foreach (var allowed in may)
            {
                got.Remove(allowed);
            }

            if (!must.SequenceEqual(got.Order(StringComparer.Ordinal)))
            {
                return $"step {i} ({steps[i]}): expected [{string.Join(", ", must)}], sent [{string.Join(", ", got)}]";
            }
        }

        return null;
    }

    private static IEnumerable<PostgresAlertEvaluator.Finding> Findings(params (string Subject, int Tier)[] subjects) =>
        subjects.Where(s => s.Tier > 0).Select(s => new PostgresAlertEvaluator.Finding(
            Metric, s.Tier == 2 ? AlertSeverityLevel.Critical : AlertSeverityLevel.Warning, s.Subject, "1", "1", s.Subject, 1, 1));

    private static readonly AlertDelivery Failed = AlertDelivery.FromFanout(
        new EmailFanoutResult(
            EmailOutcome: AlertChannelOutcome.Failed, SendError: "SMTP: refused",
            WebhookOutcome: AlertChannelOutcome.NotAttempted, WebhookSendError: null, AnyChannelConfigured: true),
        muted: false, trayChannelPresent: false);

    private static async Task<string> ShrinkAsync(List<Step> steps, Setup setup)
    {
        for (var size = steps.Count / 2; size > 0;)
        {
            var cut = false;
            for (var at = 0; at + size <= steps.Count; at++)
            {
                var shorter = steps.Take(at).Concat(steps.Skip(at + size)).ToList();
                if (await RunAsync(shorter, setup) is not null)
                {
                    (steps, cut) = (shorter, true);
                    at--;
                }
            }

            size = cut ? Math.Min(size, steps.Count) : size / 2;
        }

        return $"{setup}: {string.Join(' ', steps)} => {await RunAsync(steps, setup)}";
    }

    [Fact]
    public async Task TheStandingAlertsAgreeWithTheRules_OverLongSequences()
    {
        (int, int)?[] gates =
        [
            null,
            (PostgresAlertEvaluator.PgBouncerBreachSamples, PostgresAlertEvaluator.PgBouncerClearSamples),
            (PostgresAlertEvaluator.StorageBreachSamples, PostgresAlertEvaluator.StorageClearSamples),
            (PostgresAlertEvaluator.PatroniMemberDownBreachSamples, PostgresAlertEvaluator.PatroniClearSamples),
        ];
        var differences = new List<string>();
        for (var seed = FirstSeed; seed < FirstSeed + Sequences && differences.Count < 8; seed++)
        {
            var setup = new Setup(seed % 2 == 0 ? 5 : 30, gates[seed / 2 % gates.Length]);
            var steps = Generate(seed);
            if (await RunAsync(steps, setup) is not null)
            {
                differences.Add($"seed {seed}, {await ShrinkAsync(steps, setup)}");
            }
        }

        Assert.True(differences.Count == 0, string.Join("\n", differences));
    }
}
