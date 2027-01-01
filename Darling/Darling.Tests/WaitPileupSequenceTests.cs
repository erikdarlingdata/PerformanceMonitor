using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Notifications;
using Xunit;
using Harness = Darling.Tests.AlertEngineTests.Harness;

namespace Darling.Tests;

/// <summary>
/// Runs long fixed-seed event sequences through the Wait pile-up check of the real <see cref="AlertEngine"/> and through a small
/// model of its row in docs/alerts.md. A difference fails with the shortest sequence that still shows it.
/// </summary>
public sealed class WaitPileupSequenceTests
{
    private const int FirstSeed = 1;
    private const int Sequences = 300;
    private const int Steps = 120;
    private const string A = "Archive";
    private const string B = "Billing";
    private const string Clr = "CLR_MANUAL_EVENT";
    private const string Io = "PAGEIOLATCH_SH";
    private static readonly string[] Waits = [Clr, Io];

    private static readonly TimeSpan OpenLimit = TimeSpan.FromMinutes(30);

    private sealed record Snapshot(DateTime At, Dictionary<(string Wait, string Db), int> Counts, string[] Missed);

    private readonly record struct Shape(int ClrA, int ClrB, int IoA, int IoB, string[] Missed);

    /* What one snapshot holds: requests on two wait types in two databases, and the databases it could not read. */
    private static readonly Shape[] Shapes =
    [
        new(0, 0, 0, 0, []),
        new(12, 0, 0, 0, []),
        new(12, 12, 0, 0, []),
        new(6, 6, 0, 0, []),
        new(0, 0, 0, 12, []),
        new(12, 0, 0, 25, []),
        new(3, 0, 4, 0, []),
        new(6, 0, 0, 0, [B]),
        new(0, 6, 0, 0, [A]),
        new(12, 0, 0, 0, [B]),
        new(0, 0, 0, 0, [A]),
        new(0, 0, 0, 0, [B]),
        new(0, 0, 0, 0, [A, B]),
        new(0, 12, 0, 0, [A]),
    ];

    private static readonly (int Warning, int Critical)[] Limits = [(10, 20), (5, 12), (15, 30)];

    private sealed class World
    {
        public DateTime Now;
        public bool Failing, Muted, Suppressed, Off, ReadFails;
        public (int Warning, int Critical) Limit = Limits[0];
        public readonly List<Snapshot> Snapshots = [];
        public string SendResult => Muted ? "muted" : Failing ? "failed" : "told";
    }

    private sealed record Unread(string Db, Dictionary<string, int>? Fewest);

    private sealed record Reading(DateTime Newest, Dictionary<string, int> Fewest, Dictionary<(string Wait, string Db), int> Latest, List<Unread> Unread);

    private sealed record Share(int Requests, DateTime JudgedAt);

    private sealed class Model(TimeSpan cooldown, bool lite)
    {
        private readonly Dictionary<(string Wait, string Db), Share> _held = [];
        private bool _open, _starting, _reached;
        private DateTime? _fromBeforeSince;      /* an alert from before the restart, until one window read every database */
        private DateTime? _toldAt;               /* the last alert of this incident that was sent, kept by the store */
        private DateTime _firedOn, _nextUtc, _lastFailure;
        private int _failures;

        public void Restart()
        {
            _held.Clear();
            (_open, _starting, _fromBeforeSince) = (false, true, null);
            (_firedOn, _nextUtc, _lastFailure, _failures) = (default, default, default, 0);
        }

        public string? Check(World w)
        {
            if (w.Off)
            {
                /* The docs do not say what switching off does to an open alert: it is forgotten without a clear. */
                _held.Clear();
                (_open, _starting, _fromBeforeSince, _firedOn) = (false, false, null, default);
                return null;
            }

            if (_starting)
            {
                _starting = false;
                if (_toldAt is { } told)
                {
                    (_fromBeforeSince, _firedOn, _nextUtc) = (w.Now, told, told + cooldown);
                }
            }

            /* The docs do not name a read that throws: it changes nothing, and the next read applies the 30 minutes. */
            if (w.ReadFails)
            {
                return null;
            }

            var reading = Judge(w);
            if (reading is null)
            {
                return (_open || _fromBeforeSince is not null) && !(w.Now - _fromBeforeSince < OpenLimit)
                    && _held.Values.All(s => w.Now - s.JudgedAt >= OpenLimit) ? End() : null;
            }

            var over = reading.Fewest.Where(f => f.Value >= w.Limit.Warning).ToDictionary(f => f.Key, f => f.Value);
            var holds = Hold(w, reading, over.Keys.ToHashSet());
            if (over.Count == 0)
            {
                holds |= reading.Unread.Count > 0 && w.Now - _fromBeforeSince < OpenLimit;
                return (_open || _fromBeforeSince is not null) && !holds ? End() : null;
            }

            (_open, _fromBeforeSince) = (true, reading.Unread.Count == 0 ? null : _fromBeforeSince);
            if (w.Suppressed || reading.Newest <= _firedOn || w.Now < _nextUtc)
            {
                return null;
            }

            var result = w.SendResult;
            /* Lite shows a toast beside a failed send, so the end of the alert is told too. */
            _reached |= result == "told" || (lite && result == "failed");
            if (result == "failed")
            {
                /* A send that reached nobody is tried again after 1, 2, 4 ... minutes, never later than the cooldown. */
                _failures = w.Now - _lastFailure > 2 * cooldown ? 1 : _failures + 1;
                var wait = TimeSpan.FromMinutes(Math.Pow(2, Math.Min(_failures - 1, 10)));
                (_lastFailure, _firedOn, _nextUtc) = (w.Now, default, w.Now + (wait < cooldown ? wait : cooldown));
            }
            else
            {
                (_failures, _firedOn, _nextUtc) = (0, reading.Newest, w.Now + cooldown);
                _toldAt = result == "told" ? w.Now.AddMilliseconds(1) : _toldAt;
            }

            return $"{result} {(over.Values.Max() >= w.Limit.Critical ? 2 : 1)}";
        }

        private string? End()
        {
            var reached = _reached;
            _held.Clear();
            (_open, _fromBeforeSince, _toldAt, _reached) = (false, null, null, false);
            return reached ? "clear" : null;
        }

        /* Keeps the part of each wait type that sits in a database too few snapshots read, and says whether that part holds the alert open. */
        private bool Hold(World w, Reading reading, HashSet<string> over)
        {
            var before = new Dictionary<(string Wait, string Db), Share>(_held);
            var latest = reading.Latest.Where(l => l.Value > 0).ToDictionary(l => l.Key, l => l.Value);
            _held.Clear();
            foreach (var (part, requests) in latest.Where(l => over.Contains(l.Key.Wait)))
            {
                _held[part] = new Share(requests, w.Now);
            }

            var holds = false;
            foreach (var wait in before.Keys.Select(k => k.Wait).Distinct())
            {
                var kept = new Dictionary<(string Wait, string Db), Share>();
                foreach (var unread in reading.Unread)
                {
                    if (!_held.ContainsKey((wait, unread.Db)) && before.TryGetValue((wait, unread.Db), out var share))
                    {
                        var requests = unread.Fewest is null ? share.Requests : unread.Fewest.GetValueOrDefault(wait);
                        if (requests > 0)
                        {
                            kept[(wait, unread.Db)] = share with { Requests = requests };
                        }
                    }
                }

                var rest = reading.Fewest.GetValueOrDefault(wait);
                if (kept.Count == 0 || (!over.Contains(wait) && kept.Values.Sum(s => s.Requests) + rest < w.Limit.Warning))
                {
                    continue;
                }

                holds |= kept.Values.Where(s => w.Now - s.JudgedAt < OpenLimit).Sum(s => s.Requests) + rest >= w.Limit.Warning
                    && kept.Values.Any(s => w.Now - s.JudgedAt < OpenLimit);
                foreach (var (part, share) in kept)
                {
                    _held[part] = share;
                }

                if (!over.Contains(wait))
                {
                    foreach (var (part, requests) in latest.Where(l => l.Key.Wait == wait && !reading.Unread.Any(u => u.Db == l.Key.Db)))
                    {
                        _held[part] = new Share(requests, before.TryGetValue(part, out var own) ? own.JudgedAt : kept.Values.Max(s => s.JudgedAt));
                    }
                }
            }

            return holds;
        }

        /* Null when there are too few snapshots, which changes nothing. */
        private static Reading? Judge(World w)
        {
            var all = w.Snapshots.Where(s => s.At >= w.Now.AddMinutes(-60)).OrderByDescending(s => s.At).ToList();
            var judged = all.Where(s => s.At >= w.Now.AddMinutes(-5)).ToList();
            if (judged.Count < 3)
            {
                judged = all.Take(3).ToList();
                if (judged.Count < 3)
                {
                    return null;
                }

                /* Close enough: 10 minutes, or 4 times the usual gap when that is longer. */
                var spacing = all.Zip(all.Skip(1), (newer, older) => (newer.At - older.At).TotalMinutes).Take(5).Order().ToList();
                if (judged[^1].At < w.Now.AddMinutes(-Math.Min(60, Math.Max(10, 4 * spacing[(spacing.Count - 1) / 2]))))
                {
                    return null;
                }
            }

            var counts = judged.Select(s => new Dictionary<(string Wait, string Db), int>(s.Counts)).ToList();
            var latest = new Dictionary<(string Wait, string Db), int>(judged[0].Counts);
            var unread = new List<Unread>();
            foreach (var db in new[] { A, B }.Where(d => judged.Any(s => s.Missed.Contains(d))))
            {
                /* Three snapshots at most 10 minutes away stand in, with their fewest requests, for the ones that missed the database. */
                var read = judged.Where(s => !s.Missed.Contains(db)).ToList();
                read.AddRange(all.Where(s => s.At < judged[^1].At && s.At >= judged[^1].At.AddMinutes(-10) && !s.Missed.Contains(db))
                    .Take(Math.Max(0, 3 - read.Count)));
                if (read.Count == 0)
                {
                    unread.Add(new Unread(db, null));
                    continue;
                }

                var fewest = Waits.ToDictionary(x => x, x => read.Min(s => s.Counts.GetValueOrDefault((x, db))));
                var gaps = judged.Where(s => s.Missed.Contains(db)).ToList();
                var filled = read.Count < 3 ? [] : gaps.Where(g => read.Any(s => (s.At - g.At).Duration() <= TimeSpan.FromMinutes(10))).ToList();
                foreach (var gap in filled)
                {
                    foreach (var wait in Waits.Where(x => fewest[x] > 0))
                    {
                        counts[judged.IndexOf(gap)][(wait, db)] = fewest[wait];
                        if (gap == judged[0])
                        {
                            latest[(wait, db)] = read[0].Counts[(wait, db)];
                        }
                    }
                }

                if (read.Count < 3 || (filled.Count < gaps.Count && fewest.Values.Any(v => v > 0)))
                {
                    unread.Add(new Unread(db, fewest));
                }
            }

            var graded = Waits.ToDictionary(
                x => x, x => counts.Min(c => c.GetValueOrDefault((x, A)) + c.GetValueOrDefault((x, B))));
            return new Reading(judged[0].At, graded, latest, unread);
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
            switch (random.Next(24))
            {
                case < 8:
                    /* A run, so that a whole window holds the same waits. */
                    steps.AddRange(Enumerable.Repeat(new Step("snap", random.Next(Shapes.Length)), Pick(1, 3, 6, 8)));
                    break;
                case < 11: steps.AddRange(Enumerable.Repeat(new Step("snap", Pick(1, 2, 3, 4, 5)), Pick(5, 6, 8))); break;
                case 11: steps.AddRange(Enumerable.Repeat(new Step("snap", Pick(7, 8, 9, 10, 11, 12, 13)), Pick(12, 35))); break;
                case < 15: steps.Add(new Step("pass", Pick(1, 1, 3, 6, 15, 31, 61, 120))); break;
                case 15: steps.Add(new Step("readfails")); break;
                case < 18: steps.Add(new Step("sendfails")); break;
                case 18: steps.Add(new Step("mute")); break;
                case 19: steps.Add(new Step("suppress")); break;
                case 20: steps.Add(new Step("limit", random.Next(Limits.Length))); break;
                case 21: steps.Add(new Step("off")); break;
                default: steps.Add(new Step("restart")); break;
            }
        }

        return steps;
    }

    /// <summary>Runs both and returns the first difference, or null.</summary>
    private static async Task<string?> RunAsync(IReadOnlyList<Step> steps, int cooldownMinutes, bool lite)
    {
        var h = new Harness();
        var w = new World { Now = h.Now };
        h.Settings.CooldownMinutes = cooldownMinutes;
        h.Settings.WaitPileupEnabled = true;
        (h.Settings.WaitPileupWarningRequests, h.Settings.WaitPileupCriticalRequests) = w.Limit;
        h.IsMuted = _ => w.Muted;
        h.Deliverer.Report = o => w.Failing && !o.Muted ? Failed with { ReachedSomebody = lite } : null;

        var history = new SequenceAlertHistory(lite);
        var historyFails = false;
        h.OpenFireReader = (q, _) => historyFails ? throw new InvalidOperationException("history is down") : Task.FromResult(history.Answer(q));

        var model = new Model(TimeSpan.FromMinutes(cooldownMinutes), lite);
        var engine = h.Build();
        DateTime? owed = null;

        for (var i = 0; i < steps.Count; i++)
        {
            var (what, arg) = steps[i];
            switch (what)
            {
                case "sendfails": w.Failing = !w.Failing; continue;
                case "historyfails": historyFails = !historyFails; continue;
                case "mute": w.Muted = !w.Muted; continue;
                case "suppress": w.Suppressed = !w.Suppressed; continue;
                case "off":
                    w.Off = !w.Off;
                    h.Settings.WaitPileupEnabled = !w.Off;
                    continue;
                case "limit":
                    (h.Settings.WaitPileupWarningRequests, h.Settings.WaitPileupCriticalRequests) = w.Limit = Limits[arg];
                    continue;
                case "restart":
                    h.Now = w.Now = w.Now.AddSeconds(1);
                    engine = h.Build();
                    model.Restart();
                    break;
                default:
                    h.Now = w.Now = w.Now.AddMinutes(what == "pass" ? arg : 1);
                    break;
            }

            w.ReadFails = h.Adapter.ThrowOnWaitPileup = what == "readfails";
            if (what == "snap")
            {
                var s = Shapes[arg];
                var counts = new Dictionary<(string Wait, string Db), int>
                {
                    [(Clr, A)] = s.ClrA, [(Clr, B)] = s.ClrB, [(Io, A)] = s.IoA, [(Io, B)] = s.IoB,
                };
                w.Snapshots.Add(new Snapshot(w.Now, counts.Where(c => c.Value > 0).ToDictionary(c => c.Key, c => c.Value), s.Missed));
            }

            w.Snapshots.RemoveAll(s => s.At < w.Now.AddMinutes(-WaitPileupEvaluator.ReadLookbackMinutes));
            h.Adapter.WaitPileup = new WaitPileupWindow(
                w.Snapshots.Select(s => s.At).ToList(),
                w.Snapshots.SelectMany(s => s.Counts.Select(c => new WaitPileupCount(s.At, c.Key.Wait, c.Key.Db, c.Value))).ToList(),
                w.Snapshots.Where(s => s.Missed.Length > 0).Select(s => new SnapshotPassReach.PartialPass(s.At, s.Missed)).ToList());

            var (outcomes, resolutions) = (h.Deliverer.Outcomes.Count, h.Resolutions.Count);
            await engine.EvaluateServerAsync(new AlertServerSnapshot("seq", "seq", true, null, null, false, w.Suppressed, w.Now));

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
                var result = o.Muted ? "muted" : w.Failing ? "failed" : "told";
                got.Add($"{result} {(o.Severity == AlertSeverityLevel.Critical ? 2 : 1)}");
                /* A row after the clear of the same pass, as in the stores. */
                history.Fire(w.Now.AddMilliseconds(1), result, 12);
            }

            var expected = model.Check(w);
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

    [Theory]
    [InlineData("snap:1 snap:1 snap:1 pass:15 restart snap:0 snap:0 snap:0")]
    [InlineData("snap:1 snap:1 snap:1 restart snap:1 pass:1")]
    [InlineData("snap:1 snap:1 snap:1 restart snap:10 snap:10 snap:10 snap:10 snap:10 snap:10 snap:0 snap:0 snap:0")]
    [InlineData("snap:1 snap:1 snap:1 restart pass:15 pass:31")]
    [InlineData("snap:1 snap:1 snap:1 suppress snap:0 restart suppress snap:0")]
    /* A second pile-up in another database starts and ends while the first database is unread, then that one is read. */
    [InlineData("snap:1 snap:1 snap:1 pass:15 restart snap:13 snap:13 snap:13 snap:10 snap:10 snap:10 snap:10 snap:10 snap:10 snap:10")]
    [InlineData("snap:1 snap:1 snap:1 pass:15 restart snap:13 snap:13 snap:13 snap:10 snap:10 snap:10 snap:10 snap:10 snap:10 pass:31")]
    [InlineData("snap:1 snap:1 snap:1 pass:15 restart snap:13 snap:13 snap:13 snap:10 snap:10 snap:10 snap:10 snap:10 snap:10 snap:0 snap:0 snap:0 snap:0 snap:0 snap:0")]
    /* The first history read after the restart fails and the second one answers. */
    [InlineData("snap:1 snap:1 snap:1 pass:15 historyfails restart historyfails snap:0 snap:0 snap:0")]
    public async Task AnAlertFromBeforeARestart_IsNotSentTwice_AndStillClears(string steps)
    {
        Assert.Null(await RunAsync(Parse(steps), cooldownMinutes: 30, lite: false));
        Assert.Null(await RunAsync(Parse(steps), cooldownMinutes: 30, lite: true));
    }
}
