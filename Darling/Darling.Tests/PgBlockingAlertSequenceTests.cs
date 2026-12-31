using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Runs long fixed-seed event sequences through the real <see cref="PgBlockingAlert"/> and through a small model of the
/// Blocking Detected rules in docs/alerts.md and docs/darling/alerts-and-notifications.md. A difference fails with the
/// shortest sequence that still shows it.
/// </summary>
public sealed class PgBlockingAlertSequenceTests
{
    private const int FirstSeed = 1;
    private const int Sequences = 300;
    private const int Steps = 120;
    private const int WindowMinutes = 60;

    /* A clean read that no collector run backs ends the alert this long after the window has emptied. */
    private const int UncheckedMinutes = 30;

    /* The end of an alert that reached nobody may be reported. The host sends that to no channel. */
    private const string Untold = "untold ";

    /// <summary>One root blocker: when its worst wait began and the newest capture that saw it.</summary>
    private sealed class Root
    {
        public required long Id { get; init; }
        public required DateTime Start { get; init; }
        public DateTime CapturedAt { get; set; }
        public double WaitSeconds => (CapturedAt - Start).TotalSeconds;
    }

    private sealed class World
    {
        public DateTime Now, RanAt;
        public bool Failing, Muted;
        public int CountBar = 3, WaitBar = 60;
        public readonly List<Root> Roots = [];
        /* The root that the newest capture saw, so that it can go on blocking. */
        public Root? Standing;
        private long _nextId = 1;
        public List<Root> Window => [.. Roots.Where(r => r.CapturedAt >= Now.AddMinutes(-WindowMinutes))];

        public void Capture(int newRoots, int waitSeconds)
        {
            (RanAt, Standing) = (Now, null);
            for (var i = 0; i < newRoots; i++)
            {
                Roots.Add(Standing = new Root { Id = _nextId++, Start = Now.AddSeconds(-waitSeconds), CapturedAt = Now });
            }
        }

        public void CaptureStanding()
        {
            RanAt = Now;
            if (Standing is not null)
            {
                Standing.CapturedAt = Now;
            }
        }
    }

    private sealed class Model(TimeSpan cooldown)
    {
        /* The roots a page covered, by the bar they reached. */
        private readonly HashSet<long> _pagedForCount = [], _pagedForWait = [];
        private int _countAtLastPage, _failures;
        private DateTime _nextSend, _lastFailure, _counted, _heldAt, _heldCapture;
        private readonly Dictionary<long, DateTime> _sentAt = [];
        private bool _open, _told, _handled, _restarted;

        /* Unclear in the docs: a restart forgets the cooldown, the last held row and an alert that no page carried. */
        public void Restart()
        {
            (_nextSend, _lastFailure, _failures, _heldAt, _heldCapture) = (default, default, 0, default, default);
            (_open, _restarted) = (_handled, true);
        }

        public string? Check(World w)
        {
            var roots = w.Window;
            var count = roots.Count;
            var newest = roots.Select(r => r.CapturedAt).DefaultIfEmpty().Max();
            var worst = roots.Select(r => r.WaitSeconds).DefaultIfEmpty().Max();
            if (_restarted)
            {
                /* The readings the open alert counted are not saved, so its clear needs a run after the restart. */
                (_restarted, _counted) = (false, _open ? w.Now : default);
            }

            /* Unclear in the docs: a wait that goes on after a window without a capture is paged again. */
            if (count == 0)
            {
                _pagedForCount.Clear();
                _pagedForWait.Clear();
            }

            var longWaits = roots.Where(r => w.WaitBar > 0 && r.WaitSeconds >= w.WaitBar).Select(r => r.Id).ToList();
            var countWaits = roots.Where(r => r.WaitSeconds >= 15).Select(r => r.Id).ToList();
            var overCount = count >= w.CountBar && worst >= 15;
            if (count < w.CountBar && longWaits.Count == 0)
            {
                _countAtLastPage = 0;
                return End(w);
            }

            /* Unclear in the docs: the count at the last page follows the window down, so a later rise is new again. */
            _countAtLastPage = Math.Min(_countAtLastPage, count);
            var newWait = overCount && countWaits.Exists(id => !_pagedForCount.Contains(id));
            var newLongWait = longWaits.Exists(id => !_pagedForWait.Contains(id));
            _open |= newWait || newLongWait;
            if (_open && newest > _counted)
            {
                _counted = newest;
            }

            if (!overCount && longWaits.Count == 0)
            {
                _countAtLastPage = _open ? _countAtLastPage : 0;
                return Hold(w, count, newest);
            }

            /* Unclear in the docs: a wait that reaches the wait bar after a page for the count is a page of its own. */
            if (!(newWait && count > _countAtLastPage) && !newLongWait || w.Now < _nextSend)
            {
                return null;
            }

            /* The message names the first ten roots, and the channel's cooldown is kept for those. */
            var shown = roots.Take(10).ToList();
            var isHeld = shown.TrueForAll(r => _sentAt.TryGetValue(r.Id, out var at) && w.Now - at < cooldown);
            var result = w.Muted ? "muted" : isHeld ? "throttled" : w.Failing ? "failed" : "told";
            if (result == "throttled")
            {
                /* A page that the channel's cooldown held told nobody. It is tried again after a full cooldown. */
                (_failures, _nextSend) = (0, w.Now + cooldown);
            }
            else if (result == "failed")
            {
                /* A send that reaches nobody is tried again after 1, 2, 4 ... minutes, never later than the cooldown. */
                _failures = w.Now - _lastFailure > 2 * cooldown ? 1 : _failures + 1;
                _lastFailure = w.Now;
                var wait = TimeSpan.FromMinutes(Math.Pow(2, Math.Min(_failures - 1, 10)));
                _nextSend = w.Now + (wait < cooldown ? wait : cooldown);
            }
            else
            {
                (_failures, _nextSend, _countAtLastPage, _handled) = (0, w.Now + cooldown, count, true);
                _pagedForCount.UnionWith(countWaits);
                /* Unclear in the docs: a page for a long wait covers every wait that began before it, also when the wait bar is lowered later. */
                var newestLongStart = roots.Where(r => longWaits.Contains(r.Id)).Select(r => r.Start).DefaultIfEmpty().Max();
                _pagedForWait.UnionWith(roots.Where(r => r.Start <= newestLongStart).Select(r => r.Id));
                if (result == "told")
                {
                    _told = true;
                    shown.ForEach(r => _sentAt[r.Id] = w.Now);
                }
            }

            return $"{result} {count}";
        }

        /* A count at the bar with every wait under 15 seconds ends nothing and pages no one. */
        private string? Hold(World w, int count, DateTime newest)
        {
            if (_open || w.Muted || w.Now - _heldAt < cooldown || newest <= _heldCapture)
            {
                return null;
            }

            (_heldAt, _heldCapture) = (w.Now, newest);
            return $"held {count}";
        }

        private string? End(World w)
        {
            if (!_open || (w.RanAt <= _counted && w.Now - _counted < TimeSpan.FromMinutes(WindowMinutes + UncheckedMinutes)))
            {
                return null;
            }

            var sent = (_told ? "" : Untold) + "clear";
            (_open, _told, _handled, _counted) = (false, false, false, default);
            return sent;
        }
    }

    private readonly record struct Step(string Do, int Arg = 0, int Seconds = 0)
    {
        public override string ToString() => $"{Do}:{Arg}{(Seconds > 0 ? $"x{Seconds}s" : "")}";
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
                case < 7: steps.AddRange(Enumerable.Repeat(new Step("blocked", Pick(1, 1, 2), Pick(9, 9, 20, 70)), Pick(1, 2, 3))); break;
                case < 9: steps.AddRange(Enumerable.Repeat(new Step("goeson"), Pick(1, 2, 3))); break;
                case < 11: steps.AddRange(Enumerable.Repeat(new Step("clean"), Pick(1, 2, 5))); break;
                case < 14: steps.Add(new Step("pass", Pick(4, 6, 15, 31, 61, 120))); break;
                case 14: steps.Add(new Step("norun", Pick(1, 4, 31, 61, 95))); break;
                case 15: steps.Add(new Step("noanswer")); break;
                case 16: steps.Add(new Step("countbar", Pick(1, 3, 5))); break;
                case 17: steps.Add(new Step("waitbar", Pick(0, 60, 120))); break;
                case < 20: steps.Add(new Step("sendfails")); break;
                case 20: steps.Add(new Step("mute")); break;
                case 21: steps.Add(new Step("removed", Pick(5, 45, 90))); break;
                default: steps.Add(new Step("restart")); break;
            }
        }

        return steps;
    }

    /// <summary>Runs both and returns the first difference, or null.</summary>
    private static async Task<string?> RunAsync(IReadOnlyList<Step> steps, int cooldownMinutes)
    {
        var w = new World { Now = new DateTime(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc) };
        w.RanAt = w.Now;
        var got = new List<string>();
        Task ResolveAsync(
            ConcurrentDictionary<string, bool> active, ConcurrentDictionary<string, DateTime> newestReading,
            AlertServerSnapshot server, int serverId, string message, DateTime now, CancellationToken ct)
        {
            if (!newestReading.TryGetValue(server.ServerKey, out var reading) || w.RanAt > reading
                || now - reading >= TimeSpan.FromMinutes(WindowMinutes + UncheckedMinutes))
            {
                active[server.ServerKey] = false;
                newestReading.TryRemove(server.ServerKey, out _);
                got.Add("clear");
            }

            return Task.CompletedTask;
        }

        var cooldown = TimeSpan.FromMinutes(cooldownMinutes);
        /* The channel's cooldown is saved, so a restart does not end it. It holds a send when every incident was sent inside it. */
        var sentAt = new Dictionary<string, DateTime>();
        PgBlockingAlert Build() => new(
            (o, _) =>
            {
                var sends = !o.Muted && o.Hold is null;
                var incidents = o.Context!.Incidents!.Select(incident => incident.DedupKey).ToList();
                var isHeld = incidents.TrueForAll(id => sentAt.TryGetValue(id, out var at) && w.Now - at < cooldown);
                var answer = !sends ? null : isHeld ? Throttled : w.Failing ? Failed : null;
                var result = o.Muted ? "muted" : !sends ? "held" : answer is null ? "told" : answer == Failed ? "failed" : "throttled";
                if (result == "told")
                {
                    incidents.ForEach(id => sentAt[id] = w.Now);
                }

                got.Add($"{result} {o.NumericCurrentValue}");
                return Task.FromResult<AlertDelivery?>(answer);
            },
            ResolveAsync, _ => new MuteJudgment(w.Muted, null), new FailedSendBackoff(), NullLogger.Instance);

        var (alert, model, store) = (Build(), new Model(cooldown), new AlertEngineTests.FakeStateStore());
        var snapshot = new AlertServerSnapshot("seq", "seq", true, null, null, false, false, null);
        for (var i = 0; i < steps.Count; i++)
        {
            var (what, arg, seconds) = steps[i];
            switch (what)
            {
                case "sendfails": w.Failing = !w.Failing; continue;
                case "mute": w.Muted = !w.Muted; continue;
                case "restart": alert = Build(); model.Restart(); continue;
                /* Unclear in the docs: an alert that is open when its server is removed waits, and ends when the server is back. */
                case "removed": (w.Now, w.Standing) = (w.Now.AddMinutes(arg), null); continue;
                case "noanswer": w.Now = w.Now.AddMinutes(2); continue;
                case "countbar": w.CountBar = arg; break;
                case "waitbar": w.WaitBar = arg; break;
            }

            w.Now = w.Now.AddMinutes(what is "pass" or "norun" ? arg : 2);
            switch (what)
            {
                case "blocked": w.Capture(arg, seconds); break;
                case "goeson": w.CaptureStanding(); break;
                case "clean" or "pass": w.Capture(0, 0); break;
            }

            got.Clear();
            if (!alert.IsSeeded(snapshot.ServerKey))
            {
                alert.Seed(snapshot.ServerKey, await alert.LoadSeedAsync(store, snapshot.ServerKey, () => { }), w.Now);
            }

            await alert.ApplyAsync(
                snapshot, 1, [.. w.Window.Select(Row)], w.CountBar, w.WaitBar, cooldown, w.Now, store, () => { }, CancellationToken.None);

            var expected = model.Check(w);
            if (expected?.StartsWith(Untold, StringComparison.Ordinal) == true)
            {
                got.Remove(expected[Untold.Length..]);
                expected = null;
            }

            if (string.Join(", ", got) != (expected ?? ""))
            {
                return $"step {i} ({steps[i]}): expected [{expected}], sent [{string.Join(", ", got)}]";
            }
        }

        return null;
    }

    private static DarlingPgBlockingReader.PgBlockingChainRow Row(Root r) =>
        new(r.CapturedAt, r.Id, (int)r.Id, ["db"], "app", "app", "active", "SELECT 1", false, 5_000, 5_000, 1, 1, 1,
            (long)(r.WaitSeconds * 1000), "SELECT 2", 1, false, false);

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

    private static async Task<string> ShrinkAsync(List<Step> steps, int cooldownMinutes)
    {
        for (var size = steps.Count / 2; size > 0;)
        {
            var cut = false;
            for (var at = 0; at + size <= steps.Count; at++)
            {
                var shorter = steps.Take(at).Concat(steps.Skip(at + size)).ToList();
                if (await RunAsync(shorter, cooldownMinutes) is not null)
                {
                    (steps, cut) = (shorter, true);
                    at--;
                }
            }

            size = cut ? Math.Min(size, steps.Count) : size / 2;
        }

        return $"cooldown {cooldownMinutes}: {string.Join(' ', steps)} => {await RunAsync(steps, cooldownMinutes)}";
    }

    [Fact]
    public async Task TheBlockingAlertAgreesWithTheRules_OverLongSequences()
    {
        var differences = new List<string>();
        for (var seed = FirstSeed; seed < FirstSeed + Sequences && differences.Count < 8; seed++)
        {
            var cooldownMinutes = seed % 2 == 0 ? 5 : 30;
            var steps = Generate(seed);
            if (await RunAsync(steps, cooldownMinutes) is not null)
            {
                differences.Add($"seed {seed}, {await ShrinkAsync(steps, cooldownMinutes)}");
            }
        }

        Assert.True(differences.Count == 0, string.Join("\n", differences));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AnAlertThatIsOpenAtARestart_StillClears(bool shortWaitsFirst)
    {
        /* With short waits first, the long wait leaves the window and three short ones keep the count at the bar. */
        Step[] steps = shortWaitsFirst
            ? [new("blocked", 1, 70), new("pass", 31), new("blocked", 2, 9), new("blocked", 1, 9), new("restart"), new("pass", 31), new("pass", 61)]
            : [new("blocked", 1, 70), new("restart"), new("pass", 61), new("clean")];
        Assert.Null(await RunAsync(steps, 5));
    }

    /// <summary>Paged for the count, then the same root reaches the wait bar after a restart, inside the channel's cooldown.</summary>
    [Fact]
    public async Task ALongWaitWhosePageTheChannelCooldownHeld_IsPagedAfterTheCooldown() =>
        Assert.Null(await RunAsync(
            [new("blocked", 3, 20), new("restart"), new("goeson"), new("goeson"), new("goeson"), new("goeson")], 5));

    [Fact]
    public async Task AClearThatWaitsForACollectorRun_IsSentAfterARestart() =>
        Assert.Null(await RunAsync([new("blocked", 1, 70), new("norun", 61), new("restart"), new("clean"), new("clean")], 5));
}
