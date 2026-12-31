using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Runs fixed-seed event sequences through <see cref="DarlingSelfAlertEvaluator"/> and through small models of the documented
/// rules for the alerts about Darling's own store. A difference fails with the shortest sequence that still shows it.
/// </summary>
public sealed class StoreAlertSequenceModelTests
{
    private const int FirstSeed = 901;
    private const int Sequences = 300;
    private const int Steps = 100;

    /* An alert that reached nobody may report its end or stay silent. */
    private const string UntoldClear = "untold clear";

    /// <summary>The retry waits after a send that reached nobody: 1, 2, 4 ... minutes, never longer than the cooldown.</summary>
    private sealed class Backoff(TimeSpan cooldown)
    {
        private DateTime _lastFailure;
        private int _failures;

        public bool Pending => _failures > 0;

        public TimeSpan Next(DateTime now)
        {
            _failures = now - _lastFailure > 2 * cooldown ? 1 : _failures + 1;
            _lastFailure = now;
            var wait = TimeSpan.FromMinutes(Math.Pow(2, Math.Min(_failures - 1, 10)));
            return wait < cooldown ? wait : cooldown;
        }

        public void Reset() => _failures = 0;
    }

    private sealed class World
    {
        public DateTime Now;
        public bool Failing, Muted, Off, Unread, RearmFails;
        public int Percent = 30, PercentLimit = 10, FloorGb = 50;
        public double Warn = 2, Critical = 4;
        public Job[] Jobs = [new(71), new(72)];
        public string SendResult => Muted ? "muted" : Failing ? "failed" : "told";
    }

    /// <summary>One policy or job: hung, held by the coverage gate, and its failure counter. Ratio is in tenths of the horizon.</summary>
    private sealed class Job(long id)
    {
        public long Id { get; } = id;
        public bool Hung, Held, LastFailed, Unjudged;
        public long Failures = 7;
        public int Ratio = 10;
    }

    /// <summary>Store Disk Pressure: one alert at the start, another when free space fell a whole point more and the cooldown passed,
    /// one clear. Not in the docs: the cooldown also spaces two incidents, so a short second one can end untold. A restart keeps the
    /// cooldown only while the incident still stands.</summary>
    private sealed class DiskModel(TimeSpan cooldown)
    {
        private readonly Backoff _backoff = new(cooldown);
        private DateTime _next;
        private bool _open, _told, _restarted;
        private (DateTime At, int Percent)? _reported;

        public string? Check(World w)
        {
            if (!(w.Percent < w.PercentLimit && (w.FloorGb == 0 || w.Percent < w.FloorGb)))
            {
                var ended = !_open ? null : _told ? "clear" : UntoldClear;
                (_open, _told, _reported) = (false, false, null);
                _next = _restarted ? default : _next;
                _restarted = false;
                return ended;
            }

            _open = true;
            _restarted = false;
            if (w.Now < _next || (_reported is { } last && w.Percent > last.Percent - 1))
            {
                return null;
            }

            if (w.SendResult == "failed")
            {
                _next = w.Now + _backoff.Next(w.Now);
                return "failed 1";
            }

            _backoff.Reset();
            _next = w.Now + cooldown;
            _reported = (w.Now, w.Percent);
            _told |= w.SendResult == "told";
            return $"{w.SendResult} 1";
        }

        public void Restart()
        {
            _backoff.Reset();
            _restarted = true;
            _open = _reported is not null;
            _next = _reported?.At + cooldown ?? default;
        }
    }

    /// <summary>A state alert with tiers: one alert at the start, one for each rise past what was told, a repeat only on the re-fire
    /// setting, one clear. Not in the docs: a failed rise that fell back is retried at the lower tier.</summary>
    private sealed class StateModel(TimeSpan cooldown, TimeSpan? refire)
    {
        private readonly Backoff _backoff = new(cooldown);
        private DateTime _next;
        private bool _open, _told;
        private int _tried, _reached;
        private (DateTime At, int Tier)? _row;

        public bool HasRow => _row is not null;

        public string? Check(World w, int tier)
        {
            if (tier == 0)
            {
                var ended = !_open ? null : _told ? "clear" : UntoldClear;
                (_open, _told, _tried, _reached, _row) = (false, false, 0, 0, null);
                _backoff.Reset();
                return ended;
            }

            _open = true;
            if (tier > _tried)
            {
                _backoff.Reset();
            }
            else if (w.Now < _next)
            {
                return null;
            }

            if (w.SendResult == "failed")
            {
                _tried = Math.Max(_reached, tier);
                var wait = _backoff.Next(w.Now);
                _next = w.Now + (refire < wait ? refire.Value : wait);
                return $"failed {tier}";
            }

            _backoff.Reset();
            _tried = _reached = Math.Max(_reached, tier);
            _row = (w.Now, tier);
            _next = refire is { } every ? w.Now + every : DateTime.MaxValue;
            _told |= w.SendResult == "told";
            return $"{w.SendResult} {tier}";
        }

        public void Restart()
        {
            _backoff.Reset();
            _open = _row is not null;
            _tried = _reached = _row?.Tier ?? 0;
            _next = _row is { } row && refire is { } every ? row.At + every : _row is null ? default : DateTime.MaxValue;
        }
    }

    /// <summary>One hung policy job: re-armed once (tier 1), escalated (tier 2) on a re-hang or a failed re-arm. The store's reader leaves
    /// a held job out of the hung ones, so a hold ends the incident.</summary>
    private sealed class StuckModel(TimeSpan cooldown, TimeSpan? refire)
    {
        private readonly StateModel _alert = new(cooldown, refire);
        private bool _seen;

        public (bool Rearm, string? Sent) Check(World w, Job job)
        {
            if (job.Hung && !job.Held && job.Unjudged)
            {
                return (false, null);
            }

            if (!job.Hung || job.Held)
            {
                _seen = false;
                return (false, _alert.Check(w, 0));
            }

            var rearm = !_seen;
            _seen = true;
            return (rearm, _alert.Check(w, rearm && !w.RearmFails ? 1 : 2));
        }

        public void Restart()
        {
            _alert.Restart();
            _seen = _alert.HasRow;
        }
    }

    /// <summary>One failing policy job: a grown count with a failed last run. The first pass and a pass with the alerts off only set the
    /// baseline. Not in the docs: failures inside the cooldown of an alert that arrived are not reported later.</summary>
    private sealed class FailureModel(TimeSpan cooldown)
    {
        private readonly Backoff _backoff = new(cooldown);
        private DateTime _next;
        private long? _baseline;

        public void Rebase(long failures) => _baseline = failures;

        public string? Check(World w, Job job)
        {
            if (_backoff.Pending && w.Now < _next)
            {
                return null;
            }

            var grew = job.Failures > _baseline;
            var before = _baseline;
            _baseline = job.Failures;
            if (!grew || !job.LastFailed || job.Held || w.Now < _next)
            {
                return null;
            }

            if (w.SendResult == "failed")
            {
                _baseline = before;
                _next = w.Now + _backoff.Next(w.Now);
                return "failed 1";
            }

            _backoff.Reset();
            _next = w.Now + cooldown;
            return $"{w.SendResult} 1";
        }

        public void Restart()
        {
            _backoff.Reset();
            (_baseline, _next) = (null, default);
        }
    }

    private readonly record struct Step(string Do, int Arg = 0, int Job = 0)
    {
        public override string ToString() => $"{Do}:{Arg}:{Job}";
    }

    private static List<Step> Generate(int seed, string alert)
    {
        var random = new Random(seed);
        int Pick(params int[] values) => values[random.Next(values.Length)];
        var steps = new List<Step>();
        while (steps.Count < Steps)
        {
            var job = random.Next(2);
            switch (random.Next(20))
            {
                case < 8:
                    var step = alert switch
                    {
                        "disk" => new Step("percent", Pick(2, 3, 5, 6, 9, 12, 30, 30)),
                        "holds" => new Step("ratio", Pick(10, 19, 20, 30, 40, 60), job),
                        _ => new Step(new[] { "hang", "hang", "heal", "fail", "fail", "worked" }[random.Next(6)], Pick(1, 1, 3), job),
                    };
                    steps.Add(step);
                    steps.AddRange(Enumerable.Repeat(new Step("pass", 1), Pick(0, 0, 1, 3)));
                    break;
                case < 12: steps.Add(new Step("pass", Pick(1, 4, 5, 15, 31, 61, 120))); break;
                case 12: steps.Add(new Step("unread")); break;
                case 13:
                    steps.Add(alert switch
                    {
                        "disk" => new Step("limit", Pick(0, 5, 10)),
                        "holds" => new Step("limit", Pick(2, 3)),
                        _ => new Step("rearmfails"),
                    });
                    break;
                case 14: steps.Add(alert == "disk" ? new Step("floor", Pick(0, 4, 50)) : new Step("held", 0, job)); break;
                case 15: steps.Add(alert == "jobs" ? new Step("unjudged", 0, job) : new Step("sendfails")); break;
                case 16: steps.Add(new Step("sendfails")); break;
                case 17: steps.Add(new Step("mute")); break;
                case 18: steps.Add(new Step("off")); break;
                default: steps.Add(new Step("restart")); break;
            }
        }

        return steps;
    }

    /// <summary>Applies a step. Returns false for a switch, which is not followed by a check.</summary>
    private static bool Apply(World w, Step step)
    {
        var job = w.Jobs[step.Job];
        (w.Unread, w.Jobs[0].Unjudged, w.Jobs[1].Unjudged) = (step.Do == "unread", false, false);
        switch (step.Do)
        {
            case "sendfails": w.Failing = !w.Failing; return false;
            case "mute": w.Muted = !w.Muted; return false;
            case "off": w.Off = !w.Off; return false;
            case "rearmfails": w.RearmFails = !w.RearmFails; return false;
            case "floor": w.FloorGb = step.Arg; return false;
            case "limit": (w.PercentLimit, w.Warn, w.Critical) = (step.Arg, step.Arg, step.Arg * 2); return false;
            case "percent": w.Percent = step.Arg; break;
            case "ratio": job.Ratio = step.Arg; break;
            case "held": job.Held = !job.Held; break;
            case "hang": job.Hung = true; break;
            case "heal": job.Hung = false; break;
            case "unjudged": job.Unjudged = true; break;
            case "fail": (job.Failures, job.LastFailed) = (job.Failures + step.Arg, true); break;
            case "worked": (job.Failures, job.LastFailed) = (job.Failures + step.Arg - 1, false); break;
        }

        w.Now += step.Do == "restart" ? TimeSpan.FromSeconds(1) : TimeSpan.FromMinutes(step.Do == "pass" ? step.Arg : 1);
        return true;
    }

    private static async Task CheckAsync(DarlingSelfAlertEvaluator evaluator, World w, string alert, Func<long, Task<bool>> rearm)
    {
        const long gib = 1024L * 1024 * 1024;
        var ct = CancellationToken.None;
        switch (alert)
        {
            case "disk":
                await evaluator.ApplyDiskPressureAsync(w.Unread ? null : w.Percent * gib, 100 * gib, null, ct);
                break;
            case "holds":
                /* A policy that is not held is armed. */
                await evaluator.ApplyRetentionHoldsAsync(
                    w.Jobs.Select(j => new RetentionHoldReading(
                        j.Id, "wait_stats", !j.Held, "10 days", 3, w.Unread ? null : j.Ratio * 86400L, 10 * 86400L)).ToList(), ct);
                break;
            default:
                await evaluator.ApplyPolicyJobsStuckAsync(
                    w.Unread
                        ? StorePolicyJobHealth.Unread
                        : new StorePolicyJobHealth(
                            w.Jobs.Where(j => j.Hung && !j.Held && !j.Unjudged).Select(j => new StuckPolicyJob(j.Id, "wait_stats", "hung")).ToList(),
                            w.Jobs.Select(j => new PolicyJobRunReading(
                                j.Id, TimescaleSupport.StorePolicyJobFamily.Compression, "wait_stats", j.Held,
                                j.LastFailed ? "Failed" : "Success", j.Failures)).ToList())
                        { Unjudged = w.Jobs.Where(j => j.Hung && !j.Held && j.Unjudged).Select(j => j.Id).ToList() },
                    rearm, ct);
                break;
        }
    }

    /// <summary>Runs both and returns the first difference, or null.</summary>
    private static async Task<string?> RunAsync(IReadOnlyList<Step> steps, string alert, int refireMinutes)
    {
        var cooldown = TimeSpan.FromMinutes(30);
        TimeSpan? refire = refireMinutes > 0 ? TimeSpan.FromMinutes(refireMinutes) : null;
        var h = new DarlingSelfAlertTests.Harness { ConnectionRefireMinutes = refireMinutes };
        h.Settings.CooldownMinutes = (int)cooldown.TotalMinutes;
        var w = new World { Now = h.Now };
        foreach (var job in w.Jobs)
        {
            job.Held = alert == "holds";
        }

        h.Deliverer.Inner = new Channel(() => w.Failing);
        var rows = new Dictionary<(string, string), AlertHistoryFire>();
        h.History.OpenFireFor = (key, metric) => rows.GetValueOrDefault((key, metric));

        var disk = new DiskModel(cooldown);
        var holds = w.Jobs.Select(_ => new StateModel(cooldown, refire)).ToArray();
        var stuck = w.Jobs.Select(_ => new StuckModel(cooldown, refire)).ToArray();
        var failures = w.Jobs.Select(_ => new FailureModel(cooldown)).ToArray();
        var evaluator = h.Build();
        for (var i = 0; i < steps.Count; i++)
        {
            var isCheck = Apply(w, steps[i]);
            h.Now = w.Now;
            h.Muted = w.Muted;
            h.Settings.AlertsEnabled = !w.Off;
            (h.Settings.SelfDiskFreeWarnPercent, h.Settings.SelfDiskFreeWarnGb) = (w.PercentLimit, w.FloorGb);
            (h.RetentionHoldWarnRatio, h.RetentionHoldCriticalRatio) = (w.Warn, w.Critical);
            if (!isCheck)
            {
                continue;
            }

            if (steps[i].Do == "restart")
            {
                evaluator = h.Build();
                disk.Restart();
                Array.ForEach(holds, m => m.Restart());
                Array.ForEach(stuck, m => m.Restart());
                Array.ForEach(failures, m => m.Restart());
            }

            var expected = new SortedDictionary<string, string>(StringComparer.Ordinal);
            void Expect(string subject, string? sent)
            {
                if (sent is not null)
                {
                    expected[subject] = sent;
                }
            }

            for (var j = 0; j < w.Jobs.Length; j++)
            {
                var job = w.Jobs[j];
                if (alert == "holds" && !w.Off && !(w.Unread && job.Held))
                {
                    Expect($"hold{job.Id}", holds[j].Check(w, !job.Held || job.Ratio < w.Warn * 10 ? 0 : job.Ratio < w.Critical * 10 ? 1 : 2));
                }
                else if (alert == "jobs" && !w.Unread && w.Off)
                {
                    failures[j].Rebase(job.Failures);
                }
                else if (alert == "jobs" && !w.Unread)
                {
                    var (rearm, sent) = stuck[j].Check(w, job);
                    Expect($"rearm{job.Id}", rearm ? "called" : null);
                    Expect($"stuck{job.Id}", sent);
                    Expect($"fail{job.Id}", failures[j].Check(w, job));
                }
            }

            if (alert == "disk" && !w.Off && !w.Unread)
            {
                Expect("disk", disk.Check(w));
            }

            var actual = new SortedDictionary<string, string>(StringComparer.Ordinal);
            void See(string subject, string sent) =>
                actual[subject] = actual.TryGetValue(subject, out var earlier) ? $"{earlier}+{sent}" : sent;
            var (outcomes, records) = (h.Deliverer.Outcomes.Count, h.History.Records.Count);
            await CheckAsync(evaluator, w, alert, id =>
            {
                See($"rearm{id}", "called");
                return Task.FromResult(!w.RearmFails);
            });

            string Subject(string key, string kind) => alert == "disk" ? "disk" : kind + key[^2..];
            foreach (var o in h.Deliverer.Outcomes.Skip(outcomes))
            {
                var kind = o.MetricName == DarlingSelfAlertEvaluator.PolicyJobFailingMetric ? "fail" : alert == "holds" ? "hold" : "stuck";
                var tier = kind == "hold" ? (o.Severity == AlertSeverityLevel.Critical ? 2 : 1)
                    : kind == "stuck" && alert == "jobs" && o.Context?.PolicyJobStep != AlertContextSerializer.PolicyJobStepReArmed ? 2 : 1;
                var result = o.Muted ? "muted" : w.Failing ? "failed" : "told";
                See(Subject(o.ServerKey, kind), $"{result} {tier}");
                if (result != "failed")
                {
                    rows[(o.ServerKey, o.MetricName)] = new AlertHistoryFire(
                        w.Now, o.NumericCurrentValue ?? 0,
                        AlertContextSerializer.Serialize(new AlertContext { SeverityOverride = o.Severity, PolicyJobStep = o.Context?.PolicyJobStep }));
                }
            }

            var (firedMetric, recoveryTitle) = alert switch
            {
                "disk" => (DarlingSelfAlertEvaluator.DiskPressureMetric, DarlingSelfAlertEvaluator.DiskPressureResolvedMetric),
                "holds" => (DarlingSelfAlertEvaluator.RetentionHoldMetric, DarlingSelfAlertEvaluator.RetentionHoldClearedMetric),
                _ => (DarlingSelfAlertEvaluator.CompressionJobMetric, "Compression Job Recovered"),
            };
            foreach (var r in h.History.Records.Skip(records))
            {
                var isClear = r.MetricName == recoveryTitle;
                See(Subject(r.ServerId, alert == "holds" ? "hold" : "stuck"), isClear ? "clear" : $"record {r.MetricName}");
                if (isClear)
                {
                    rows.Remove((r.ServerId, firedMetric));
                }
            }

            foreach (var subject in expected.Keys.Union(actual.Keys).ToList())
            {
                var (want, got) = (expected.GetValueOrDefault(subject), actual.GetValueOrDefault(subject));
                if (want != got && !(want == UntoldClear && (got is null or "clear")))
                {
                    return $"step {i} ({steps[i]}) {subject}: expected {want ?? "nothing"}, evaluator sent {got ?? "nothing"}";
                }
            }
        }

        return null;
    }

    internal sealed class Channel(Func<bool> failing) : IAlertDeliverer
    {
        public Task DeliverAsync(AlertOutcome outcome, CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task<AlertDelivery?> DeliverAndReportAsync(AlertOutcome outcome, CancellationToken cancellationToken = default) =>
            Task.FromResult(failing() && !outcome.Muted ? Failed : null);

        private static readonly AlertDelivery? Failed = AlertDelivery.FromFanout(
            new EmailFanoutResult(
                EmailOutcome: AlertChannelOutcome.Failed, SendError: "SMTP: refused",
                WebhookOutcome: AlertChannelOutcome.NotAttempted, WebhookSendError: null, AnyChannelConfigured: true),
            muted: false, trayChannelPresent: false);
    }

    private static async Task<string> ShrinkAsync(List<Step> steps, string alert, int refire)
    {
        for (var size = steps.Count / 2; size > 0;)
        {
            var cut = false;
            for (var at = 0; at + size <= steps.Count; at++)
            {
                var shorter = steps.Take(at).Concat(steps.Skip(at + size)).ToList();
                if (await RunAsync(shorter, alert, refire) is not null)
                {
                    (steps, cut) = (shorter, true);
                    at--;
                }
            }

            size = cut ? Math.Min(size, steps.Count) : size / 2;
        }

        return $"refire {refire}: {string.Join(' ', steps)} => {await RunAsync(steps, alert, refire)}";
    }

    [Theory]
    [InlineData("disk")]
    [InlineData("jobs")]
    [InlineData("holds")]
    public async Task TheEvaluatorAgreesWithTheRules_OverLongSequences(string alert)
    {
        var differences = new List<string>();
        for (var seed = FirstSeed; seed < FirstSeed + Sequences && differences.Count < 6; seed++)
        {
            var steps = Generate(seed, alert);
            var refire = seed % 2 == 0 ? 0 : 45;
            if (await RunAsync(steps, alert, refire) is not null)
            {
                differences.Add($"seed {seed}, {await ShrinkAsync(steps, alert, refire)}");
            }
        }

        Assert.True(differences.Count == 0, string.Join("\n", differences));
    }

    private static List<Step> Parse(string steps) =>
        steps.Split(' ').Select(s => s.Split(':').Concat(["0", "0"]).ToArray())
            .Select(p => new Step(p[0], int.Parse(p[1]), int.Parse(p[2]))).ToList();

    [Theory]
    /* A disk alert that was sent clears after a restart, and is not sent twice by one. */
    [InlineData("disk", "percent:5 restart percent:30")]
    [InlineData("disk", "percent:5 restart pass:61")]
    /* Failures while the alerts were off are not reported when they come back on. */
    [InlineData("jobs", "pass:1 off fail:3 off pass:1")]
    /* A Critical alert that reached nobody is still owed after the hold fell back to Warning for a while. */
    [InlineData("holds", "ratio:20 sendfails ratio:40 sendfails ratio:20 ratio:40")]
    public async Task AShortSequence_AgreesWithTheRules(string alert, string steps) =>
        Assert.Null(await RunAsync(Parse(steps), alert, refireMinutes: 0));
}
