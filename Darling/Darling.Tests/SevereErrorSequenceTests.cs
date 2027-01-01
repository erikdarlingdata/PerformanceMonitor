using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Notifications;
using Xunit;
using Harness = Darling.Tests.AlertEngineTests.Harness;

namespace Darling.Tests;

/// <summary>
/// Runs long fixed-seed event sequences through the Severe Error check of the real <see cref="AlertEngine"/> and through a small
/// model of its rules in docs/alerts.md. A difference fails with the shortest sequence that still shows it.
/// </summary>
public sealed class SevereErrorSequenceTests
{
    private const int FirstSeed = 6101;
    private const int Sequences = 300;
    private const int Steps = 120;

    /* 823 and 824 come from system_health, 50000 from the default trace. */
    private static readonly int[] Numbers = [823, 824, 50000];

    private sealed class World
    {
        public DateTime Now;
        public bool Failing, Muted, Suppressed, Off, SystemHealthFails, TraceFails;
        public bool ReadFails(int number) => number == 50000 ? TraceFails : SystemHealthFails;

        /* The mute rule covers one number. */
        public string SendResult(int number) => Muted && number == Numbers[0] ? "muted" : Failing ? "failed" : "told";
    }

    /// <summary>The rules for one error number.</summary>
    private sealed class Model(int number, TimeSpan cooldown)
    {
        private readonly List<DateTime> _unread = [];
        private readonly List<DateTime> _held = [];
        private DateTime _next, _lastFailure;
        private int _failures;

        public void Arrives(DateTime at) => _unread.Add(at);

        public string? Check(World w)
        {
            if (w.Off || w.Suppressed)
            {
                /* The docs do not say it (#10179): errors that wait for a send are dropped, errors not read yet stay. */
                _held.Clear();
                return null;
            }

            if (!w.ReadFails(number))
            {
                _held.AddRange(_unread.Where(at => at >= w.Now.AddMinutes(-30)));
                _unread.Clear();
            }

            if (_held.Count == 0 || w.Now < _next)
            {
                return null;
            }

            var result = w.SendResult(number);
            var sent = $"{number} {result} x{_held.Count}";
            if (result == "failed")
            {
                /* A send that reaches nobody is tried again after 1, 2, 4 ... minutes, never later than the cooldown. */
                _failures = w.Now - _lastFailure > 2 * cooldown ? 1 : _failures + 1;
                var wait = TimeSpan.FromMinutes(Math.Pow(2, Math.Min(_failures - 1, 10)));
                (_next, _lastFailure) = (w.Now + (wait < cooldown ? wait : cooldown), w.Now);
                return sent;
            }

            _held.Clear();
            (_next, _failures) = (w.Now + cooldown, 0);
            return sent;
        }

        /* The cooldown is in memory. An error that was not sent is read again, one that was sent is not. */
        public void Restart()
        {
            _unread.InsertRange(0, _held);
            _held.Clear();
            (_next, _lastFailure, _failures) = (default, default, 0);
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
                case < 5: steps.Add(new Step("error", random.Next(Numbers.Length))); break;
                case 5: steps.Add(new Step("both")); break;
                case < 12: steps.Add(new Step("pass", Pick(1, 1, 2, 4, 5, 15, 29, 31, 61, 120))); break;
                case 12: steps.Add(new Step("readfails", random.Next(2))); break;
                case 13 or 14: steps.Add(new Step("sendfails")); break;
                case 15: steps.Add(new Step("mute")); break;
                case 16: steps.Add(new Step("suppress")); break;
                case 17: steps.Add(new Step("switch")); break;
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
        h.Settings.SevereErrorEnabled = true;
        h.IsMuted = c => w.Muted && c.DatabaseName == Database(Numbers[0]);
        h.Deliverer.Report = o => w.Failing && !o.Muted ? Failed : null;
        var models = Numbers.ToDictionary(n => n, n => new Model(n, TimeSpan.FromMinutes(cooldownMinutes)));
        var engine = h.Build();

        for (var i = 0; i < steps.Count; i++)
        {
            var (what, arg) = steps[i];
            switch (what)
            {
                case "sendfails": w.Failing = !w.Failing; continue;
                case "mute": w.Muted = !w.Muted; continue;
                case "suppress": w.Suppressed = !w.Suppressed; continue;
                case "switch": h.Settings.SevereErrorEnabled = w.Off; w.Off = !w.Off; continue;
                case "restart":
                    engine = h.Build();
                    foreach (var model in models.Values)
                    {
                        model.Restart();
                    }

                    break;
            }

            /* The first check after a start is part of the restart step. */
            h.Now = w.Now += what switch { "pass" => TimeSpan.FromMinutes(arg), "restart" => TimeSpan.FromSeconds(1), _ => TimeSpan.FromMinutes(1) };
            foreach (var number in what switch { "error" => [Numbers[arg]], "both" => Numbers[..2], _ => Array.Empty<int>() })
            {
                h.Adapter.SevereErrors.Add(Error(number, w.Now));
                models[number].Arrives(w.Now);
            }

            w.SystemHealthFails = h.Adapter.ThrowOnSevereErrors = what == "readfails" && arg == 0;
            w.TraceFails = h.Adapter.ThrowOnSevereTraceErrors = what == "readfails" && arg == 1;

            var before = h.Deliverer.Outcomes.Count;
            await engine.EvaluateServerAsync(Harness.Snapshot(suppressed: w.Suppressed));

            var got = h.Deliverer.Outcomes.Skip(before).Where(o => o.MetricName == AlertEngine.SevereErrorMetric)
                .Select(o => $"{NumberOf(o)} {(o.Muted ? "muted" : w.Failing ? "failed" : "told")} x{o.NumericCurrentValue}");
            var expected = models.Values.Select(m => m.Check(w)).OfType<string>();
            var (want, sent) = (string.Join(", ", expected.Order(StringComparer.Ordinal)), string.Join(", ", got.Order(StringComparer.Ordinal)));
            if (want != sent)
            {
                return $"step {i} ({steps[i]}): expected [{want}], engine sent [{sent}]";
            }
        }

        return null;
    }

    private static string Database(int number) => "Db" + number.ToString(CultureInfo.InvariantCulture);

    private static SevereErrorEventInfo Error(int number, DateTime at) => number == 50000
        ? new(at, number, 19, 1, "message", Database(number), at) { Source = SevereErrorSources.DefaultTrace }
        : new(at, number, 24, 2, "message", Database(number), at);

    private static string NumberOf(AlertOutcome outcome) =>
        outcome.Context!.Details[0].Fields.First(f => f.Item1 == "Error Number").Item2;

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

    /// <summary>A restart while one number waits in its cooldown sends that number again, and not another number that was already sent.</summary>
    [Fact]
    public async Task ARestartWhileOneNumberIsHeld_DoesNotRepeatAnotherNumber()
    {
        var h = new Harness();
        h.Settings.SevereErrorEnabled = true;
        h.Settings.CooldownMinutes = 30;
        var engine = h.Build();
        foreach (var number in new[] { 823, 823, 824 })
        {
            h.Now = h.Now.AddMinutes(1);
            h.Adapter.SevereErrors.Add(Error(number, h.Now));
            await engine.EvaluateServerAsync(Harness.Snapshot());
        }

        h.Now = h.Now.AddMinutes(1);
        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        Assert.Equal(["823", "824", "823"], h.Deliverer.Outcomes.Where(o => o.MetricName == AlertEngine.SevereErrorMetric).Select(NumberOf));
    }

    /// <summary>After a restart the notification cooldown can still hold the channels. That cooldown can end soon, so the waiting error is tried again after a minute.</summary>
    [Fact]
    public async Task AnErrorThatTheNotificationCooldownHolds_IsSentLater()
    {
        var h = new Harness();
        h.Settings.SevereErrorEnabled = true;
        h.Settings.CooldownMinutes = 10;
        var engine = h.Build();
        for (var i = 0; i < 2; i++)
        {
            h.Now = h.Now.AddMinutes(1);
            h.Adapter.SevereErrors.Add(Error(823, h.Now));
            await engine.EvaluateServerAsync(Harness.Snapshot());
        }

        h.Deliverer.Report = _ => Throttled;
        h.Now = h.Now.AddMinutes(1);
        engine = h.Build();
        await engine.EvaluateServerAsync(Harness.Snapshot());

        h.Deliverer.Report = _ => null;
        for (var i = 0; i < 2; i++)
        {
            h.Now = h.Now.AddMinutes(1);
            await engine.EvaluateServerAsync(Harness.Snapshot());
        }

        Assert.Equal(3, h.Deliverer.Outcomes.Count(o => o.MetricName == AlertEngine.SevereErrorMetric));
    }
}
