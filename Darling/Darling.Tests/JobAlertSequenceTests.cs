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
/// Runs long fixed-seed event sequences through the Long-Running Job and Failed Agent Job checks of the real
/// <see cref="AlertEngine"/> and through a small model of their rules. A difference fails with the shortest sequence that shows it.
/// </summary>
public sealed class JobAlertSequenceTests
{
    private const string SlowMetric = "Long-Running Job";
    private const int FirstSeed = 7301;
    private const int Sequences = 300;
    private const int Steps = 120;

    /* In rank order: the first is the furthest over its average. */
    private static readonly string[] Names = ["Alpha", "Beta", "Gamma", "Delta"];
    private static readonly string[] SendResults = ["told", "failed", "partial"];
    private static readonly int[] Cooldowns = [5, 30, 90];

    private readonly record struct Step(string Do, int Arg = 0)
    {
        public override string ToString() => $"{Do}:{Arg}";
    }

    private sealed class World
    {
        public DateTime Now;
        public int Send;
        public bool Suppressed, Off;
        public HashSet<string> Muted { get; } = [];

        /* An alert is muted when a mute covers every job it is about. */
        public string Result(IEnumerable<string> jobs) => jobs.All(Muted.Contains) ? "muted" : SendResults[Send];
    }

    /// <summary>When an alert may go out again. The cooldowns are in memory, so a restart makes a new one.</summary>
    private sealed class Cooldown(TimeSpan length)
    {
        private DateTime _next, _lastFailure;
        private int _failures;

        public bool Open(DateTime now) => now >= _next;

        /* A send that reaches nobody is tried again after 1, 2, 4 ... minutes, never later than the cooldown. */
        public DateTime Sent(DateTime now, string result)
        {
            _failures = result != "failed" ? 0 : now - _lastFailure > 2 * length ? 1 : _failures + 1;
            _lastFailure = result == "failed" ? now : _lastFailure;
            var wait = result == "failed" ? TimeSpan.FromMinutes(Math.Pow(2, Math.Min(_failures - 1, 10))) : length;
            return _next = now + (wait < length ? wait : length);
        }

        public void WaitUntil(DateTime next) => _next = next;
    }

    private sealed class SlowJobModel(TimeSpan cooldown)
    {
        private readonly Dictionary<DateTime, Cooldown> _runs = [];
        private bool _told, _owed;

        /// <summary>What a check must send. <paramref name="over"/> holds the runs over the limit in rank order, null is no evidence.</summary>
        public IEnumerable<string> Check(World w, List<(string Name, DateTime Start)>? over)
        {
            if (_owed && !w.Suppressed)
            {
                _owed = false;
                yield return "clear";
            }

            if (over is null)
            {
                yield break;
            }

            if (over.Count == 0)
            {
                /* One clear when no job is over the limit, and only for an alert that reached somebody. It waits for the end of a silence. */
                if (_told && !w.Suppressed)
                {
                    yield return "clear";
                }

                (_owed, _told) = (_owed || (_told && w.Suppressed), false);
                yield break;
            }

            var about = over.Exists(r => !w.Muted.Contains(r.Name)) ? over.FindAll(r => !w.Muted.Contains(r.Name)) : over;
            /* The docs do not say it: a run that is due makes an alert, which covers every run, the due ones first, and has room for 3. */
            about = about.OrderByDescending(r => Of(r.Start).Open(w.Now)).ToList();
            if (w.Suppressed || !Of(about[0].Start).Open(w.Now))
            {
                yield break;
            }

            var shown = about.Take(3).ToList();
            var result = w.Result(about.Select(r => r.Name));
            var next = Of(shown[0].Start).Sent(w.Now, result);
            about.ForEach(r => Of(r.Start).WaitUntil(next));
            _told |= result is "told" or "partial";
            yield return $"{string.Join('+', shown.Select(r => r.Name))} of {about.Count} {result}";
        }

        public void Restart() => _runs.Clear();

        private Cooldown Of(DateTime run) => _runs.TryGetValue(run, out var c) ? c : _runs[run] = new Cooldown(cooldown);
    }

    private sealed class FailedRunModel(int cooldownMinutes)
    {
        private readonly List<(string Name, DateTime At)> _waiting = [];
        private Cooldown _cooldown = new(TimeSpan.FromMinutes(cooldownMinutes));
        private bool _anyHandled;

        public void Fail(string name, DateTime at) => _waiting.Add((name, at));

        /// <summary>What a check with a verdict must send, or null. Each failed run is in one alert that was sent or muted.</summary>
        public string? Check(World w)
        {
            /* The docs do not say it: after the first alert the lookback covers the cooldown too, plus a minute for the next check. */
            var window = _anyHandled ? Math.Max(60, cooldownMinutes) + 1 : 60;
            var runs = _waiting.Where(r => r.At >= w.Now.AddMinutes(-window)).OrderByDescending(r => r.At).ToList();
            if (w.Suppressed || runs.Count == 0 || !_cooldown.Open(w.Now))
            {
                return null;
            }

            var result = w.Result(runs.Select(r => r.Name));
            _cooldown.Sent(w.Now, result);
            if (result != "failed")
            {
                _waiting.Clear();
                _anyHandled = true;
            }

            return $"{runs.Count} job {(runs.Count == 1 ? "failure" : "failures")}: {string.Join(", ", runs.Select(r => r.Name).Distinct())} {result}";
        }

        public void Restart() => _cooldown = new Cooldown(TimeSpan.FromMinutes(cooldownMinutes));
    }

    private static List<Step> Generate(int seed, bool slow)
    {
        var random = new Random(seed);
        int Pick(params int[] values) => values[random.Next(values.Length)];
        var steps = new List<Step>();
        while (steps.Count < Steps)
        {
            steps.Add(random.Next(20) switch
            {
                < 4 => slow ? new Step("start", Pick(0, 0, 1, 1, 2, 3)) : new Step("fail", random.Next(2) + 10 * random.Next(4)),
                < 8 => slow ? new Step("end", Pick(0, 0, 1, 1, 2, 3)) : new Step("pass", 1),
                < 12 => new Step("pass", Pick(1, 1, 2, 4, 5, 15, 31, 61, 120)),
                12 => new Step(slow ? "stale" : "azure"),
                13 => new Step("readfails"),
                14 => new Step("send", random.Next(3)),
                15 => new Step("mute", random.Next(slow ? 4 : 2)),
                16 => new Step("suppress"),
                17 => new Step("switch"),
                _ => new Step("restart", Pick(0, 0, 1)),
            });
        }

        return steps;
    }

    /// <summary>A harness whose mutes and send results come from <paramref name="w"/>.</summary>
    private static Harness Connect(World w, int cooldownMinutes)
    {
        var h = new Harness();
        w.Now = h.Now;
        h.Settings.CooldownMinutes = cooldownMinutes;
        h.IsMuted = c => c.Events is { Count: > 0 } events ? events.All(e => w.Muted.Contains(e.JobName!)) : w.Muted.Contains(c.JobName!);
        h.Deliverer.Report = o => o.Muted ? null : SendResults[w.Send] switch
        {
            "failed" => Delivery(AlertChannelOutcome.Failed, AlertChannelOutcome.NotAttempted),
            "partial" => Delivery(AlertChannelOutcome.Failed, AlertChannelOutcome.Delivered),
            _ => null,
        };
        return h;
    }

    private static AlertDelivery Delivery(AlertChannelOutcome email, AlertChannelOutcome webhook) => AlertDelivery.FromFanout(
        new EmailFanoutResult(EmailOutcome: email, SendError: "SMTP: refused", WebhookOutcome: webhook, WebhookSendError: null, AnyChannelConfigured: true),
        muted: false, trayChannelPresent: false);

    /// <summary>Applies a step that changes the surroundings only. False for a step that also runs a check.</summary>
    private static bool Applied(World w, Step step)
    {
        switch (step.Do)
        {
            case "send": w.Send = step.Arg; return true;
            case "suppress": w.Suppressed = !w.Suppressed; return true;
            case "switch": w.Off = !w.Off; return true;
            case "mute":
                if (!w.Muted.Remove(Names[step.Arg]))
                {
                    w.Muted.Add(Names[step.Arg]);
                }

                return true;
            default: return false;
        }
    }

    /* The first check after a start is part of the restart step. */
    private static TimeSpan Passed(Step step) =>
        step.Do switch { "pass" => TimeSpan.FromMinutes(step.Arg), "restart" => TimeSpan.FromSeconds(1), _ => TimeSpan.FromMinutes(1) };

    private static string? Difference(int i, Step step, IEnumerable<string> expected, IEnumerable<string> got)
    {
        var (want, sent) = (string.Join(", ", expected), string.Join(", ", got));
        return want == sent ? null : $"step {i} ({step}): expected [{want}], engine sent [{sent}]";
    }

    /// <summary>Runs both and returns the first difference, or null.</summary>
    private static async Task<string?> RunSlowJobsAsync(IReadOnlyList<Step> steps, int cooldownMinutes)
    {
        var w = new World();
        var h = Connect(w, cooldownMinutes);
        var history = new SequenceAlertHistory(lite: false);
        h.OpenFireReader = (q, _) => Task.FromResult(q.MetricName == SlowMetric ? history.Answer(q) : AlertHistoryStanding.Empty);
        var model = new SlowJobModel(TimeSpan.FromMinutes(cooldownMinutes));
        var running = new Dictionary<string, DateTime>();
        var engine = h.Build();

        for (var i = 0; i < steps.Count; i++)
        {
            var step = steps[i];
            if (Applied(w, step))
            {
                continue;
            }

            h.Now = w.Now += Passed(step);
            switch (step.Do)
            {
                case "start": running[Names[step.Arg]] = w.Now.AddHours(-1); break;
                case "end": running.Remove(Names[step.Arg]); break;
                case "restart": engine = h.Build(); model.Restart(); break;
            }

            h.Settings.LongRunningJobEnabled = !w.Off;
            h.Adapter.SnapshotIsStale = step.Do == "stale";
            h.Adapter.AnomalousJobsReadFails = step.Do == "readfails";
            var over = Names.Where(running.ContainsKey).Select(n => (Name: n, Start: running[n])).ToList();
            h.Adapter.AnomalousJobs.Clear();
            h.Adapter.AnomalousJobs.AddRange(over.Select(r => SlowJob(r.Name, r.Start)));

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

            foreach (var o in h.Deliverer.Outcomes.Skip(outcomes))
            {
                var result = o.Muted ? "muted" : SendResults[w.Send];
                got.Add($"{string.Join('+', Shown(o))} of {o.CurrentValue.Split(' ')[0]} {result}");
                /* A row after the clear of the same check, as in the stores. */
                history.Fires.Add(new SequenceAlertRow(w.Now.AddMilliseconds(1), Sent: result is "told" or "partial",
                    Failed: result is "failed" or "partial", Muted: o.Muted));
            }

            var verdict = !w.Off && step.Do is not ("stale" or "readfails");
            if (Difference(i, step, model.Check(w, verdict ? over : null), got) is { } difference)
            {
                return difference;
            }
        }

        return null;
    }

    /// <summary>Runs both and returns the first difference, or null.</summary>
    private static async Task<string?> RunFailedRunsAsync(IReadOnlyList<Step> steps, int cooldownMinutes)
    {
        var w = new World();
        var h = Connect(w, cooldownMinutes);
        h.FailedJobsHonourWindow = true;
        var model = new FailedRunModel(cooldownMinutes);
        var azure = false;
        var engine = h.Build(withFailedJobsFetcher: true);

        void Fail(string name, DateTime at)
        {
            model.Fail(name, at);
            h.FailedJobs.Add(FailedRun(name, at, h.FailedJobs.Count + 1));
        }

        for (var i = 0; i < steps.Count; i++)
        {
            var step = steps[i];
            if (step.Do == "azure")
            {
                azure = !azure;
                continue;
            }

            if (Applied(w, step))
            {
                continue;
            }

            var lastCheck = w.Now;
            h.Now = w.Now += Passed(step);
            if (step.Do == "fail")
            {
                var name = Names[step.Arg % 10];
                switch (step.Arg / 10)
                {
                    case 0: Fail(name, w.Now); break;
                    case 1: Fail(name, w.Now); Fail(name, w.Now); break;
                    case 2: Fail(name, w.Now.AddSeconds(-1)); Fail(Names[1 - step.Arg % 10], w.Now); break;
                    /* A run that ended in the second of the last check, and whose row came after that check. */
                    default: Fail(name, lastCheck); break;
                }
            }
            else if (step.Do == "restart")
            {
                engine = h.Build(withFailedJobsFetcher: true);
                h.StateStore.FailFailedJobLoads = step.Arg;
                model.Restart();
            }

            h.Settings.FailedJobEnabled = !w.Off;
            h.FailedJobReadFails = step.Do == "readfails";
            var outcomes = h.Deliverer.Outcomes.Count;
            await engine.EvaluateServerAsync(Harness.Snapshot(isAzureSqlDb: azure, suppressed: w.Suppressed));

            var got = h.Deliverer.Outcomes.Skip(outcomes).Select(o => $"{o.ShortMessage} {(o.Muted ? "muted" : SendResults[w.Send])}")
                .Concat(h.Resolutions.Select(r => $"clear {r.MetricName}"));
            /* A check that could not load what was announced before the restart says nothing. */
            var verdict = !w.Off && !azure && step is not ({ Do: "readfails" } or { Do: "restart", Arg: 1 });
            var due = verdict ? model.Check(w) : null;
            string[] expected = due is null ? [] : [due];
            if (Difference(i, step, expected, got) is { } difference)
            {
                return difference;
            }
        }

        return null;
    }

    private static AnomalousJobInfo SlowJob(string name, DateTime start) => new()
    {
        JobName = name, JobId = name, StartTime = start, CurrentDurationSeconds = 3600, AvgDurationSeconds = 400,
        PercentOfAverage = 900 - 100 * Array.IndexOf(Names, name),
    };

    private static FailedJobInfo FailedRun(string name, DateTime failedAt, int instanceId) => new()
    {
        JobName = name, JobId = name, InstanceId = instanceId, RunDateTime = failedAt.AddMinutes(-10), RunDurationSeconds = 600, UtcOffsetMinutes = 0,
    };

    private static IEnumerable<string> Shown(AlertOutcome o) => o.Context!.Details.Select(d => d.Heading).Where(h => Names.Contains(h));

    private static async Task CompareAsync(bool slow, Func<IReadOnlyList<Step>, int, Task<string?>> run)
    {
        var differences = new List<string>();
        for (var seed = FirstSeed; seed < FirstSeed + Sequences && differences.Count < 5; seed++)
        {
            var steps = Generate(seed, slow);
            var cooldown = Cooldowns[seed % Cooldowns.Length];
            if (await run(steps, cooldown) is null)
            {
                continue;
            }

            for (var size = steps.Count / 2; size > 0;)
            {
                var cut = false;
                for (var at = 0; at + size <= steps.Count;)
                {
                    var shorter = steps.Take(at).Concat(steps.Skip(at + size)).ToList();
                    if (await run(shorter, cooldown) is null)
                    {
                        at++;
                        continue;
                    }

                    (steps, cut) = (shorter, true);
                }

                size = cut ? Math.Min(size, steps.Count) : size / 2;
            }

            differences.Add($"seed {seed}, cooldown {cooldown}: {string.Join(' ', steps)} => {await run(steps, cooldown)}");
        }

        Assert.True(differences.Count == 0, string.Join("\n", differences));
    }

    [Fact]
    public Task LongRunningJobs_AgreeWithTheRules_OverLongSequences() => CompareAsync(slow: true, RunSlowJobsAsync);

    [Fact]
    public Task FailedJobs_AgreeWithTheRules_OverLongSequences() => CompareAsync(slow: false, RunFailedRunsAsync);

    /// <summary>One alert showed both slow jobs. When the worse one ends, the other is not announced again inside the cooldown.</summary>
    [Fact]
    public async Task ASlowJobThatWasShownBelowAWorseOne_IsNotSentAgainWhenThatOneEnds()
    {
        var h = new Harness();
        h.Settings.LongRunningJobEnabled = true;
        h.Adapter.AnomalousJobs.AddRange([SlowJob("Alpha", h.Now.AddHours(-1)), SlowJob("Beta", h.Now.AddHours(-1))]);
        var engine = h.Build();
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(["Alpha", "Beta"], Shown(Assert.Single(h.Deliverer.Outcomes)));
        Assert.EndsWith(", and 1 more slow job", h.Deliverer.Outcomes[0].ShortMessage);

        h.Adapter.AnomalousJobs.RemoveAt(0);
        h.Now = h.Now.AddMinutes(1);
        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Single(h.Deliverer.Outcomes);
    }

    /// <summary>A job that goes over the limit while a worse one waits for its cooldown is announced at once, and named first.</summary>
    [Fact]
    public async Task ANewSlowJobBelowAWorseOne_IsSentInsideTheCooldownOfThatOne()
    {
        var h = new Harness();
        h.Settings.LongRunningJobEnabled = true;
        h.Adapter.AnomalousJobs.Add(SlowJob("Alpha", h.Now.AddHours(-1)));
        var engine = h.Build();
        await engine.EvaluateServerAsync(Harness.Snapshot());

        h.Adapter.AnomalousJobs.Add(SlowJob("Beta", h.Now.AddHours(-1)));
        h.Now = h.Now.AddMinutes(1);
        await engine.EvaluateServerAsync(Harness.Snapshot());

        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Equal(["Beta", "Alpha"], Shown(h.Deliverer.Outcomes[1]));
    }
}
