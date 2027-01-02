using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Runs long fixed-seed event sequences through the real <see cref="PgDeadlockAlert"/> and through a small model of the
/// PostgreSQL Deadlocks Detected rules in docs/alerts.md and docs/darling/alerts-and-notifications.md. A difference fails with the
/// shortest sequence that still shows it.
/// </summary>
public sealed class PgDeadlockAlertSequenceTests
{
    private const string Key = "seq";
    private const int FirstSeed = 1;
    private const int Sequences = 300;
    private const int Steps = 120;
    private const int WindowMinutes = 60;

    /* A clean read that no collector run backs ends the alert this long after the window has emptied. */
    private const int UncheckedMinutes = 30;

    /* The end of an alert that reached nobody may be reported. The host sends that to no channel. */
    private const string Untold = "untold ";

    /// <summary>One deadlock report: when it occurred and the statement pair it holds.</summary>
    private sealed record Report(long Id, DateTime At, string Pair);

    private sealed class World
    {
        public DateTime Now, RanAt;
        public bool Failing, Muted, StoreFails;

        /* The server log holds no report: every deadlock is a rise of the counter, and no statement pair is known. */
        public bool LogUnreadable;
        public int CountBar = 1;
        private readonly List<Report> _reports = [];
        public List<Report> Window => [.. _reports.Where(r => r.At > Now.AddMinutes(-WindowMinutes))];

        /* A new pair is one that no earlier report holds. */
        public void Deadlock(bool newPair) =>
            _reports.Add(new Report(_reports.Count + 1, Now, newPair ? $"pair {_reports.Count + 1}" : "pair 0"));
    }

    private sealed class Model(TimeSpan cooldown)
    {
        private readonly HashSet<string> _seenPairs = [], _waitingPairs = [];
        private readonly HashSet<long> _stored = [], _pagedUnread = [];
        private int _countAtLastFire, _failures;
        private DateTime _nextPage, _lastFailure, _counted;
        private readonly Dictionary<long, DateTime> _sentAt = [];
        private bool _open, _told, _handled, _restarted;

        /* Unclear in the docs: a restart forgets the cooldown and an alert that no page or digest row carried. */
        public void Restart()
        {
            (_nextPage, _lastFailure, _failures) = (default, default, 0);
            (_open, _restarted) = (_handled, true);
            _stored.Clear();
            _pagedUnread.Clear();
        }

        public string? Check(World w)
        {
            var reports = w.Window;
            var count = reports.Count;
            if (_restarted)
            {
                /* The readings the open alert counted are not saved, so its clear needs a run after the restart. */
                (_restarted, _counted) = (false, _open ? w.Now : default);
            }

            /* A report the store has not taken cannot be judged new or known while the store fails, so the alert pages on its count. */
            var unread = !w.LogUnreadable && w.StoreFails && reports.Any(r => !_stored.Contains(r.Id));
            if (!unread && !w.LogUnreadable)
            {
                _waitingPairs.UnionWith(reports.Select(r => r.Pair).Where(_seenPairs.Add));
                _stored.UnionWith(reports.Select(r => r.Id));
            }

            /* A pair waits only while one of its reports was not in such a page. */
            _waitingPairs.IntersectWith(reports.Where(r => !_pagedUnread.Contains(r.Id)).Select(r => r.Pair));
            if (count < w.CountBar)
            {
                _countAtLastFire = 0;
                return End(w);
            }

            _open = true;
            var newest = reports.Max(r => r.At);
            _counted = newest > _counted ? newest : _counted;

            /* Unclear in the docs: a rise inside an open alert pages again, and the count of the last fire follows the window down. */
            _countAtLastFire = Math.Min(_countAtLastFire, count);
            if (_waitingPairs.Count == 0 && count <= _countAtLastFire)
            {
                return null;
            }

            /* Without the log the first deadlock after a quiet hour pages in the place of a new pair. */
            var firstRise = w.LogUnreadable && _countAtLastFire == 0;
            if (_waitingPairs.Count == 0 && count < 5 && !unread && !firstRise)
            {
                /* A known pair at a low rate is one digest row for each rise. It neither waits for the cooldown nor starts it. */
                (_countAtLastFire, _handled) = (count, true);
                return $"{(w.Muted ? "muted" : "held")} {count}";
            }

            if (w.Now < _nextPage)
            {
                return null;
            }

            /* A rise of the counter is one event: the channel knows it by its time. */
            var events = w.LogUnreadable ? reports.FindAll(r => r.At == newest) : reports;
            var isHeld = events.TrueForAll(r => _sentAt.TryGetValue(r.Id, out var at) && w.Now - at < cooldown);
            var result = w.Muted ? "muted" : isHeld ? "throttled" : w.Failing ? "failed" : "told";
            if (result == "failed")
            {
                /* A send that reaches nobody is tried again after 1, 2, 4 ... minutes, never later than the cooldown. */
                _failures = w.Now - _lastFailure > 2 * cooldown ? 1 : _failures + 1;
                _lastFailure = w.Now;
                var wait = TimeSpan.FromMinutes(Math.Pow(2, Math.Min(_failures - 1, 10)));
                _nextPage = w.Now + (wait < cooldown ? wait : cooldown);
            }
            else
            {
                /* A page that the channel's cooldown held has only reports that were already sent, so it counts as announced. */
                (_failures, _nextPage, _countAtLastFire, _handled) = (0, w.Now + cooldown, count, true);
                _waitingPairs.Clear();
                if (unread)
                {
                    _pagedUnread.Clear();
                    _pagedUnread.UnionWith(reports.Select(r => r.Id));
                }

                if (result == "told")
                {
                    _told = true;
                    reports.ForEach(r => _sentAt[r.Id] = w.Now);
                }
            }

            return $"{result} {count}";
        }

        private string? End(World w)
        {
            if (!_open || (w.RanAt <= _counted && w.Now - _counted < TimeSpan.FromMinutes(WindowMinutes + UncheckedMinutes)))
            {
                return null;
            }

            var sent = (_told ? "" : Untold) + "clear";
            (_open, _told, _handled, _counted) = (false, false, false, default);
            _pagedUnread.Clear();
            return sent;
        }
    }

    /// <summary>The 30-day signature store and the saved waiting pairs, as the worker's count keeps them.</summary>
    private sealed class PairStore
    {
        private readonly HashSet<string> _seen = [];
        public HashSet<string> Saved { get; } = [];

        public DarlingWorker.PgDeadlockPatterns Count(PgDeadlockAlert alert, List<Report> window, bool storeFails)
        {
            var (unannounced, counted) = (alert.UnannouncedNew(Key), alert.Counted(Key));
            var storeOk = !storeFails || window.All(r => counted.ContainsKey(Hash(r)));
            var pairs = window.Select(r => r.Pair).ToHashSet();
            if (storeOk)
            {
                unannounced.UnionWith(pairs.Where(_seen.Add));
                window.ForEach(r => counted[Hash(r)] = r.At);
            }

            unannounced.IntersectWith(pairs);
            Saved.Clear();
            Saved.UnionWith(unannounced);
            var patterns = new DarlingWorker.PgDeadlockPatterns { NewKeys = [.. unannounced], StoreOk = storeOk };
            window.ForEach(r => patterns.ByReport[Hash(r)] = new PgDeadlockSignature.Key(r.Pair, [r.Pair]));
            return patterns;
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
            switch (random.Next(26))
            {
                case < 5: steps.AddRange(Enumerable.Repeat(new Step("known"), Pick(1, 1, 2, 5))); break;
                case < 8: steps.AddRange(Enumerable.Repeat(new Step("newpair"), Pick(1, 1, 2))); break;
                case < 10: steps.AddRange(Enumerable.Repeat(new Step("clean"), Pick(1, 2, 5))); break;
                case < 14: steps.Add(new Step("pass", Pick(4, 6, 15, 31, 61, 120))); break;
                case 14: steps.Add(new Step("norun", Pick(1, 4, 31, 61, 95))); break;
                case 15: steps.Add(new Step("noanswer", 2)); break;
                case 16: steps.Add(new Step("countbar", Pick(1, 1, 3, 5))); break;
                case < 19: steps.Add(new Step("sendfails")); break;
                case 19: steps.Add(new Step("mute")); break;
                case 20: steps.Add(new Step("removed", Pick(5, 45, 90))); break;
                case 21: steps.AddRange([new Step("restart"), new Step("seedfails")]); break;
                case < 24: steps.Add(new Step("storefails")); break;
                default: steps.Add(new Step("restart")); break;
            }
        }

        return steps;
    }

    /// <summary>Runs both and returns the first difference, or null.</summary>
    private static async Task<string?> RunAsync(IReadOnlyList<Step> steps, int cooldownMinutes, bool logUnreadable = false)
    {
        var w = new World { Now = new DateTime(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc), LogUnreadable = logUnreadable };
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
                /* The text names the reports that are still in the hour. */
                got.Add(w.Window.Count == 0 || message.Contains($" {w.Window.Count} ", StringComparison.Ordinal) ? "clear" : $"clear, wrong count: {message}");
            }

            return Task.CompletedTask;
        }

        var cooldown = TimeSpan.FromMinutes(cooldownMinutes);
        /* The channel's cooldown is saved, so a restart does not end it. It holds a send when every incident was sent inside it. */
        var sentAt = new Dictionary<string, DateTime>();
        PgDeadlockAlert Build() => new(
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
            ResolveAsync, ResolveAsync, _ => new MuteJudgment(w.Muted, null), new FailedSendBackoff(), NullLogger.Instance);

        var (alert, model, store) = (Build(), new Model(cooldown), new AlertEngineTests.FakeStateStore());
        var pairs = new PairStore();
        var snapshot = new AlertServerSnapshot(Key, "seq", true, null, null, false, false, null);
        for (var i = 0; i < steps.Count; i++)
        {
            var (what, arg) = steps[i];
            switch (what)
            {
                case "sendfails": w.Failing = !w.Failing; continue;
                case "mute": w.Muted = !w.Muted; continue;
                case "storefails": w.StoreFails = !w.StoreFails; continue;
                case "restart": alert = Build(); model.Restart(); continue;
                /* Unclear in the docs: an alert that is open when its server is removed waits, and ends when the server is back. */
                case "removed" or "noanswer": w.Now = w.Now.AddMinutes(arg); continue;
                case "seedfails": store.FailEdgeLoads = 1; break;
                case "countbar": w.CountBar = arg; break;
            }

            w.Now = w.Now.AddMinutes(what is "pass" or "norun" ? arg : 2);
            if (what is "known" or "newpair")
            {
                w.Deadlock(what == "newpair");
            }

            if (what is "known" or "newpair" or "clean" or "pass")
            {
                w.RanAt = w.Now;
            }

            got.Clear();
            if (!alert.IsWatermarkSeeded(Key))
            {
                try
                {
                    await alert.LoadSavedStateAsync(store, Key);
                    alert.Seed(Key, new DarlingWorker.PgDeadlockSeed(
                        await store.LoadEdgeTriggerWatermarkAsync(Key, OpenEngineAlerts.DeadlocksDetectedMetric), PairsRead: true), w.Now);
                }
                catch (InvalidOperationException)
                {
                    continue;
                }

                alert.UnannouncedNew(Key).UnionWith(pairs.Saved);
            }

            store.FailEdgeLoads = 0;
            await alert.ApplyAsync(
                snapshot, 1, logUnreadable ? [] : [.. w.Window.Select(Row)],
                logUnreadable ? new DarlingWorker.PgDeadlockPatterns() : pairs.Count(alert, w.Window, w.StoreFails),
                logUnreadable ? Rises(w.Window) : null,
                risesOfHour: null, () => Task.FromResult<IReadOnlyList<DarlingPgDeadlockReader.CounterRise>>([]), w.CountBar, DeadlockRateThresholds.Default, cooldown, w.Now, store,
                (_, waiting) => { pairs.Saved.Clear(); pairs.Saved.UnionWith(waiting); return Task.CompletedTask; }, () => { }, CancellationToken.None);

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

    private static PgDeadlockCounter Rises(List<Report> window) =>
        new(window.Count == 0 ? [] : [new("appdb", window.Count, window.Max(r => r.At))], LogWasRead: false, "the log is off");

    private static string Hash(Report r) => $"report {r.Id}";

    private static DarlingPgDeadlockReader.PgDeadlockRow Row(Report r) =>
        new(r.At, (int)r.Id, 2, Hash(r), "ShareLock", "transaction", r.Pair, 1);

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

    private static async Task<string> ShrinkAsync(List<Step> steps, int cooldownMinutes, bool logUnreadable)
    {
        for (var size = steps.Count / 2; size > 0;)
        {
            var cut = false;
            for (var at = 0; at + size <= steps.Count; at++)
            {
                var shorter = steps.Take(at).Concat(steps.Skip(at + size)).ToList();
                if (await RunAsync(shorter, cooldownMinutes, logUnreadable) is not null)
                {
                    (steps, cut) = (shorter, true);
                    at--;
                }
            }

            size = cut ? Math.Min(size, steps.Count) : size / 2;
        }

        return $"cooldown {cooldownMinutes}: {string.Join(' ', steps)} => {await RunAsync(steps, cooldownMinutes, logUnreadable)}";
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheDeadlockAlertAgreesWithTheRules_OverLongSequences(bool logUnreadable)
    {
        var differences = new List<string>();
        for (var seed = FirstSeed; seed < FirstSeed + Sequences && differences.Count < 8; seed++)
        {
            var cooldownMinutes = seed % 2 == 0 ? 5 : 30;
            var steps = Generate(seed);
            if (await RunAsync(steps, cooldownMinutes, logUnreadable) is not null)
            {
                differences.Add($"seed {seed}, {await ShrinkAsync(steps, cooldownMinutes, logUnreadable)}");
            }
        }

        Assert.True(differences.Count == 0, string.Join("\n", differences));
    }

    [Fact]
    public async Task AnAlertThatIsOpenAtARestart_StillClears() =>
        Assert.Null(await RunAsync([new("newpair"), new("restart"), new("pass", 61), new("clean")], 5));

    [Fact]
    public async Task AClearBelowTheThreshold_NamesTheReportsStillInTheHour() =>
        Assert.Null(await RunAsync(
            [new("countbar", 3), new("newpair"), new("pass", 31), new("newpair"), new("newpair"), new("pass", 31), new("clean")], 5));

    [Fact]
    public async Task AClearThatWaitsForACollectorRun_IsSentAfterARestart() =>
        Assert.Null(await RunAsync([new("newpair"), new("norun", 61), new("restart"), new("clean"), new("clean")], 5));

    [Fact]
    public async Task AReportPagedWhileTheSignatureStoreFails_IsNotPagedAgainWhenTheStoreAnswers() =>
        Assert.Null(await RunAsync([new("storefails"), new("newpair"), new("storefails"), new("pass", 6), new("pass", 6)], 5));

    /// <summary>The channel's cooldown outlives a restart. It is kept for each report, so it does not hold the new pair.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ANewPairAfterARestartInsideTheChannelCooldown_IsPagedAtOnce(bool storeFails)
    {
        Step[] steps = [new("newpair"), new("restart"), new("newpair"), new("pass", 6)];
        Assert.Null(await RunAsync(storeFails ? [new("storefails"), .. steps] : steps, 5));
    }

    /// <summary>The new pair comes inside the cooldown, and an older report leaves the hour before the cooldown ends.</summary>
    [Fact]
    public async Task ANewPairThatWaitsForTheCooldown_IsPagedWhenAnOlderReportLeavesTheHour() =>
        Assert.Null(await RunAsync(
            [new("known"), new("pass", 15), new("known"), new("pass", 31), new("newpair"), new("pass", 15), new("newpair"), new("pass", 15)], 30));
}
