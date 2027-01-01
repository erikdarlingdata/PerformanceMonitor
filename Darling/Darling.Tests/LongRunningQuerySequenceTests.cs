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
/// Runs long fixed-seed event sequences through the Long-Running Query check of the real <see cref="AlertEngine"/> and through a
/// small model of its rules in docs/alerts.md. A difference fails with the shortest sequence that still shows it.
/// </summary>
public sealed class LongRunningQuerySequenceTests
{
    private const int FirstSeed = 1301;
    private const int Sequences = 300;
    private const int Steps = 120;

    /// <summary>One successful snapshot: the minutes the longest query ran in databases A and B. Null: that database was not read.</summary>
    private sealed record Snap(DateTime At, DateTime End, int? A, int? B, bool StoredRows);

    private sealed class World(bool perDatabase)
    {
        public bool PerDatabase => perDatabase;
        public DateTime Now;
        public bool Failing, Muted, Suppressed, ReadFails, LastCapturesFail, HistoryFails;
        public int Limit = 30;
        public List<Snap> Snaps { get; } = [];
        public string SendResult => Muted ? "muted" : Failing ? "failed" : "told";
    }

    /// <summary>The stores write an alert's row after the clear of the same check.</summary>
    private static DateTime RowTime(DateTime check) => check.AddMilliseconds(1);

    private sealed class Model(TimeSpan cooldown)
    {
        private bool _open, _told, _handled, _openInHistory, _openAtStart, _historyRead = true, _endedBeforeStart;
        private DateTime _openedAt, _lastFire, _nextSend, _lastFailure, _endedSnapshot;
        private int _failures;

        /// <summary>What must be recorded or sent for this check, or null. A clear is due whether the server is silenced or not.</summary>
        public string? Check(World w)
        {
            if (w.ReadFails)
            {
                return null;
            }

            /* The docs do not say it: a snapshot older than 10 minutes does not fire. */
            var found = LastFound(w);
            var over = found.Exists(f => f.Minutes > w.Limit && f.At >= w.Now.AddMinutes(-10) && f.At > _endedSnapshot);
            if (!_historyRead)
            {
                /* When the history cannot be read, a query over the limit is announced again, but not on a silenced server. */
                if (w.HistoryFails && !_endedBeforeStart && (!over || w.Suppressed))
                {
                    return null;
                }

                _historyRead = true;
                if (_openAtStart && !_endedBeforeStart && !w.HistoryFails)
                {
                    (_open, _handled, _openedAt, _nextSend) = (true, true, _lastFire, _lastFire + cooldown);
                }
            }

            if (over)
            {
                if (!_open)
                {
                    (_open, _openedAt) = (true, w.Now);
                }

                if (w.Suppressed || w.Now < _nextSend)
                {
                    return null;
                }

                /* An open alert does not repeat once a later collection found the query gone. The first alert never asks. */
                if (_handled && w.LastCapturesFail)
                {
                    return null;
                }

                if (_handled && found.TrueForAll(f => f.Minutes <= w.Limit || f.ReadPast))
                {
                    _endedSnapshot = found.Max(f => f.At);
                    return Close("clear");
                }

                return Send(w);
            }

            if (!_open || w.LastCapturesFail)
            {
                return null;
            }

            /* A capture from before the alert is not about it. */
            var unread = found.Where(f => f.Minutes > w.Limit && !f.ReadPast && f.At >= _openedAt.AddMinutes(-10)).ToList();
            if (unread.Exists(f => w.Now - f.At < TimeSpan.FromMinutes(30)))
            {
                return null;
            }

            /* The docs do not say it: with no snapshot in the last hour the end always gives a reason. */
            return Close(unread.Count > 0 || !w.Snaps.Exists(s => s.End >= w.Now.AddMinutes(-60)) ? "ended" : "clear");
        }

        public void Restart(bool clearOwed)
        {
            (_open, _historyRead, _openAtStart, _endedBeforeStart) = (false, false, _openInHistory, clearOwed);
            (_failures, _nextSend, _handled, _endedSnapshot) = (0, default, false, default);
        }

        /// <summary>The store holds a clear row for the newest alert.</summary>
        public void ClearRecorded() => _openInHistory = false;

        /// <summary>The newest result for each database, and whether a later snapshot read past it.</summary>
        private static List<(DateTime At, int Minutes, bool ReadPast)> LastFound(World w)
        {
            if (w.PerDatabase)
            {
                return new Func<Snap, int?>[] { s => s.A, s => s.B }
                    .Select(minutes => (Snap: w.Snaps.FindLast(s => minutes(s) is not null), minutes))
                    .Where(d => d.Snap is not null)
                    .Select(d => (d.Snap!.At, d.minutes(d.Snap)!.Value, false)).ToList();
            }

            /* A snapshot that found no request at all stores no row, so only its run is known. */
            var last = w.Snaps.FindLast(s => s.StoredRows);
            return last is null ? [] : [(last.At, Math.Max(last.A ?? 0, last.B ?? 0), w.Snaps[^1] != last)];
        }

        private string Send(World w)
        {
            if (w.SendResult == "failed")
            {
                /* A failed send is tried again after 1, 2, 4 ... minutes. */
                _failures = w.Now - _lastFailure > 2 * cooldown ? 1 : _failures + 1;
                _lastFailure = w.Now;
                var wait = TimeSpan.FromMinutes(Math.Pow(2, Math.Min(_failures - 1, 10)));
                _nextSend = w.Now + (wait < cooldown ? wait : cooldown);
                return "failed";
            }

            (_failures, _lastFire, _nextSend, _openInHistory) = (0, RowTime(w.Now), w.Now + cooldown, true);
            _told |= w.SendResult == "told";
            _handled = true;
            return w.SendResult;
        }

        private string? Close(string how)
        {
            var told = _told;
            (_open, _told, _handled) = (false, false, false);
            return told ? how : null;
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
                case < 5: steps.AddRange(Enumerable.Repeat(new Step(random.Next(2) == 0 ? "longA" : "longB", Pick(45, 45, 90)), Pick(1, 2, 4))); break;
                case < 8: steps.AddRange(Enumerable.Repeat(new Step("quiet"), Pick(1, 2, 4))); break;
                case 8: steps.AddRange(Enumerable.Repeat(new Step("empty"), Pick(1, 3))); break;
                case < 11: steps.AddRange(Enumerable.Repeat(new Step("skipA", Pick(0, 0, 45)), Pick(1, 5, 12))); break;
                case < 16: steps.Add(new Step("pass", Pick(1, 2, 5, 9, 15, 31, 61, 120))); break;
                case 16: steps.Add(new Step("readfails")); break;
                case 17: steps.Add(new Step("lastfails")); break;
                case 18: steps.Add(new Step("sendfails")); break;
                case 19: steps.Add(new Step("mute")); break;
                case 20: steps.Add(new Step("suppress")); break;
                case 21: steps.Add(new Step("limit", Pick(30, 30, 60, 100))); break;
                case 22: steps.Add(new Step("historyfails")); break;
                default: steps.Add(new Step("restart")); break;
            }
        }

        return steps;
    }

    private static (Harness H, World W) Start(int cooldownMinutes, bool perDatabase)
    {
        var h = new Harness();
        var w = new World(perDatabase) { Now = h.Now };
        h.Settings.CooldownMinutes = cooldownMinutes;
        h.Settings.CpuEnabled = false;
        h.Settings.BlockingEnabled = false;
        h.Settings.LongRunningQueryEnabled = true;
        h.Settings.LongRunningQueryThresholdMinutes = w.Limit;
        return (h, w);
    }

    /// <summary>Runs both and returns the first difference, or null.</summary>
    private static async Task<string?> RunAsync(IReadOnlyList<Step> steps, int cooldownMinutes, bool perDatabase)
    {
        var (h, w) = Start(cooldownMinutes, perDatabase);
        h.IsMuted = _ => w.Muted;
        h.Deliverer.Report = o => w.Failing && !o.Muted ? Failed : null;

        /* The history as both stores answer it: an alert that every channel failed is not read. */
        var fires = new List<(DateTime At, bool Muted)>();
        var clears = new List<DateTime>();
        h.OpenFireReader = (q, _) => w.HistoryFails && !q.OnlyReached
            ? throw new InvalidOperationException("history read failed")
            : Task.FromResult(new AlertHistoryStanding(
                fires.Where(f => f.At < q.UntilUtc && (!f.Muted || (q.CountMuted && !q.OnlyReached))).Reverse()
                    .Select(f => new AlertHistoryFire(f.At, 45, null)).ToList(),
                clears.Where(c => c < q.UntilUtc).Reverse().Select(c => new AlertHistoryClear(c, null, null)).ToList()));

        var model = new Model(TimeSpan.FromMinutes(cooldownMinutes));
        var engine = h.Build();
        string? owed = null;

        for (var i = 0; i < steps.Count; i++)
        {
            var (what, arg) = steps[i];
            switch (what)
            {
                case "sendfails": w.Failing = !w.Failing; continue;
                case "mute": w.Muted = !w.Muted; continue;
                case "suppress": w.Suppressed = !w.Suppressed; continue;
                case "readfails": w.ReadFails = !w.ReadFails; continue;
                case "lastfails": w.LastCapturesFail = !w.LastCapturesFail; continue;
                case "historyfails": w.HistoryFails = !w.HistoryFails; continue;
                case "limit": h.Settings.LongRunningQueryThresholdMinutes = w.Limit = arg; continue;
                case "restart":
                    h.Now = w.Now = w.Now.AddSeconds(1);
                    engine = h.Build();
                    model.Restart(owed is not null);
                    /* The first check after the start loads the saved state, so it is part of the restart. */
                    break;
                default:
                    h.Now = w.Now = w.Now.AddMinutes(what == "pass" ? arg : 1);
                    break;
            }

            /* A server that is read as a whole has no snapshot that leaves a database out: there the step is a minute without one. */
            (int? A, int? B)? read = what switch
            {
                "longA" => (arg, 0),
                "longB" => (0, arg),
                "quiet" or "empty" => (0, 0),
                "skipA" when perDatabase => (null, arg),
                _ => null,
            };
            if (read is { } r)
            {
                w.Snaps.Add(new Snap(w.Now.AddSeconds(-20), w.Now.AddSeconds(-5), r.A, r.B, what != "empty"));
            }

            StoreAnswers(h, w);
            var (outcomes, resolutions) = (h.Deliverer.Outcomes.Count, h.Resolutions.Count);
            await engine.EvaluateServerAsync(new AlertServerSnapshot("seq", "seq", true, null, null, false, w.Suppressed, w.Now));

            var got = new List<string>();
            foreach (var clear in h.Resolutions.Skip(resolutions))
            {
                clears.Add(w.Now);
                model.ClearRecorded();
                if (!clear.ReachedNobody)
                {
                    got.Add(clear.NotRechecked ? "ended" : "clear");
                }
            }

            foreach (var o in h.Deliverer.Outcomes.Skip(outcomes))
            {
                got.Add(o.Muted ? "muted" : w.Failing ? "failed" : "told");
                if (got[^1] != "failed")
                {
                    fires.Add((RowTime(w.Now), o.Muted));
                }
            }

            var expected = model.Check(w);
            if (w.Suppressed)
            {
                /* The clear waits for the end of the silence. */
                owed ??= expected;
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

    /// <summary>Answers the two reads as the stores do: each database's own last capture, or the newest capture that stored a row.</summary>
    private static void StoreAnswers(Harness h, World w)
    {
        var rows = new List<LongRunningQueryInfo>();
        void Add(string database, Snap? snap, int? minutes)
        {
            if (snap is not null && minutes > w.Limit)
            {
                rows.Add(new LongRunningQueryInfo
                {
                    SessionId = 71, DatabaseName = database, QueryText = "EXEC dbo.usp_Calc", QueryHash = "0xAA",
                    ElapsedSeconds = minutes.Value * 60, NewestSampleUtc = snap.At,
                });
            }
        }

        var newest = w.Snaps.LastOrDefault(s => s.StoredRows);
        var (a, b) = w.PerDatabase ? (w.Snaps.LastOrDefault(s => s.A is not null), w.Snaps.LastOrDefault(s => s.B is not null)) : (newest, newest);
        Add("A", a, a?.A);
        Add("B", b, b?.B);

        var hour = w.Now.AddMinutes(-60);
        h.Adapter.ThrowOnLongRunningRead = w.ReadFails;
        h.Adapter.ThrowOnLongRunningLastCaptures = w.LastCapturesFail;
        h.Adapter.LongRunning.Clear();
        h.Adapter.LongRunning.AddRange(rows.Where(r => r.NewestSampleUtc >= w.Now.AddMinutes(-10)));
        h.Adapter.LongRunningLastCaptures = new LongRunningQueryLastCaptures(
            w.Snaps.Where(s => s.End >= hour).Select(s => s.End).Reverse().ToList(),
            w.PerDatabase,
            rows.Where(r => w.PerDatabase || r.NewestSampleUtc >= hour).ToList());
    }

    private static readonly AlertDelivery Held = AlertDelivery.FromFanout(
        new EmailFanoutResult(
            EmailOutcome: AlertChannelOutcome.Throttled, SendError: null,
            WebhookOutcome: AlertChannelOutcome.NotAttempted, WebhookSendError: null, AnyChannelConfigured: true),
        muted: false, trayChannelPresent: false);

    private static readonly AlertDelivery Failed = AlertDelivery.FromFanout(
        new EmailFanoutResult(
            EmailOutcome: AlertChannelOutcome.Failed, SendError: "SMTP: refused",
            WebhookOutcome: AlertChannelOutcome.NotAttempted, WebhookSendError: null, AnyChannelConfigured: true),
        muted: false, trayChannelPresent: false);

    private static async Task<string> ShrinkAsync(List<Step> steps, int cooldown, bool perDatabase)
    {
        for (var size = steps.Count / 2; size > 0;)
        {
            var cut = false;
            for (var at = 0; at + size <= steps.Count; at++)
            {
                var shorter = steps.Take(at).Concat(steps.Skip(at + size)).ToList();
                if (await RunAsync(shorter, cooldown, perDatabase) is not null)
                {
                    (steps, cut) = (shorter, true);
                    at--;
                }
            }

            size = cut ? Math.Min(size, steps.Count) : size / 2;
        }

        return $"cooldown {cooldown}, per database {perDatabase}: {string.Join(' ', steps)} => {await RunAsync(steps, cooldown, perDatabase)}";
    }

    [Fact]
    public async Task TheEngineAgreesWithTheRules_OverLongSequences()
    {
        var differences = new List<string>();
        for (var seed = FirstSeed; seed < FirstSeed + Sequences && differences.Count < 8; seed++)
        {
            var steps = Generate(seed);
            var cooldown = seed % 2 == 0 ? 5 : 30;
            var perDatabase = seed % 4 < 2;
            if (await RunAsync(steps, cooldown, perDatabase) is not null)
            {
                differences.Add($"seed {seed}, {await ShrinkAsync(steps, cooldown, perDatabase)}");
            }
        }

        Assert.True(differences.Count == 0, string.Join("\n", differences));
    }

    /// <summary>Checks the server this many minutes later and returns the alerts and the clears sent so far.</summary>
    private static async Task<(int Alerts, int Clears)> CheckAsync(Harness h, World w, AlertEngine engine, int minutes)
    {
        h.Now = w.Now = w.Now.AddMinutes(minutes);
        StoreAnswers(h, w);
        await engine.EvaluateServerAsync(new AlertServerSnapshot("seq", "seq", true, null, null, false, false, w.Now));
        return (h.Deliverer.Outcomes.Count, h.Resolutions.Count);
    }

    /// <summary>A snapshot that ends in the next minute. One that found no request stores no row.</summary>
    private static Snap NextSnap(World w, int minutes) => new(w.Now.AddSeconds(10), w.Now.AddSeconds(25), minutes, 0, minutes > 0);

    [Fact]
    public async Task ARepeat_BecomesTheClear_OnceALaterRunFoundTheQueryGone()
    {
        var (h, w) = Start(cooldownMinutes: 3, perDatabase: false);
        var engine = h.Build();
        w.Snaps.Add(NextSnap(w, 45));
        Assert.Equal((1, 0), await CheckAsync(h, w, engine, 1));

        /* No later run: the repeat goes out. */
        Assert.Equal((2, 0), await CheckAsync(h, w, engine, 3));

        /* While no repeat is due, nothing extra is read. */
        var reads = h.Adapter.LongRunningLastCaptureReads;
        w.Snaps.Add(NextSnap(w, 0));
        Assert.Equal((2, 0), await CheckAsync(h, w, engine, 1));
        Assert.Equal(reads, h.Adapter.LongRunningLastCaptureReads);

        /* The repeat is due and the alert read still returns the query. */
        Assert.Equal((2, 1), await CheckAsync(h, w, engine, 2));
        Assert.NotEmpty(h.Adapter.LongRunning);
        Assert.Equal((2, 1), await CheckAsync(h, w, engine, 1));

        w.Snaps.Add(NextSnap(w, 50));
        Assert.Equal((3, 1), await CheckAsync(h, w, engine, 1));
    }

    [Fact]
    public async Task AnAlertHeldByAChannelsCooldown_IsTriedAgain_WhenALaterRunFoundTheQueryGone()
    {
        var (h, w) = Start(cooldownMinutes: 3, perDatabase: false);
        h.Deliverer.Report = _ => Held;
        var engine = h.Build();
        w.Snaps.Add(NextSnap(w, 45));
        Assert.Equal((1, 0), await CheckAsync(h, w, engine, 1));

        h.Deliverer.Report = _ => null;
        w.Snaps.Add(NextSnap(w, 0));
        Assert.Equal((2, 0), await CheckAsync(h, w, engine, 3));
        Assert.Equal((2, 1), await CheckAsync(h, w, engine, 3));
    }

    /// <summary>After a restart, a pass that read only other databases says nothing about the query's database, which the last captures then leave out.</summary>
    [Fact]
    public async Task ARepeat_IsSent_WhenTheLaterRunDidNotReadTheQuerysDatabase()
    {
        var (h, w) = Start(cooldownMinutes: 3, perDatabase: false);
        var engine = h.Build();
        w.Snaps.Add(NextSnap(w, 45));
        Assert.Equal((1, 0), await CheckAsync(h, w, engine, 1));

        w.Snaps.Add(NextSnap(w, 0));
        h.Now = w.Now = w.Now.AddMinutes(3);
        StoreAnswers(h, w);
        h.Adapter.LongRunningLastCaptures = new LongRunningQueryLastCaptures(h.Adapter.LongRunningLastCaptures!.RunEnds, true, []);
        await engine.EvaluateServerAsync(new AlertServerSnapshot("seq", "seq", true, null, null, false, false, w.Now));
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Empty(h.Resolutions);
    }

    [Fact]
    public async Task ARepeat_IsSent_WhenARunThatStillSeesTheQueryEndsBetweenTheTwoReads()
    {
        var (h, w) = Start(cooldownMinutes: 3, perDatabase: false);
        var engine = h.Build();
        w.Snaps.Add(NextSnap(w, 45));
        Assert.Equal((1, 0), await CheckAsync(h, w, engine, 1));
        var firstRead = h.Adapter.LongRunning.ToList();

        h.Now = w.Now = w.Now.AddMinutes(3);
        w.Snaps.Add(new Snap(w.Now.AddSeconds(-5), w.Now, 48, 0, true));
        StoreAnswers(h, w);
        h.Adapter.LongRunning.Clear();
        h.Adapter.LongRunning.AddRange(firstRead);
        await engine.EvaluateServerAsync(new AlertServerSnapshot("seq", "seq", true, null, null, false, false, w.Now));
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Empty(h.Resolutions);
    }

    [Fact]
    public async Task AFirstAlert_IsSent_WhenALaterRunAlreadyFoundTheQueryGone()
    {
        var (h, w) = Start(cooldownMinutes: 5, perDatabase: false);
        w.Snaps.Add(NextSnap(w, 45));
        w.Now = w.Now.AddMinutes(1);
        w.Snaps.Add(NextSnap(w, 0));
        Assert.Equal((1, 0), await CheckAsync(h, w, h.Build(), 1));
        Assert.Equal(0, h.Adapter.LongRunningLastCaptureReads);
    }

    private static List<Step> Parse(string steps) =>
        steps.Split(' ').Select(s => s.Split(':')).Select(p => new Step(p[0], p.Length > 1 ? int.Parse(p[1]) : 0)).ToList();

    /// <summary>A PostgreSQL server's own check writes the same alert under the same key. The engine must not end it.</summary>
    [Theory]
    [InlineData(true, 0)]
    [InlineData(false, 1)]
    public async Task AnOpenAlertOfAPostgreSqlServer_IsLeftToItsOwnCheck(bool postgreSql, int clears)
    {
        var h = new Harness();
        h.Settings.LongRunningQueryEnabled = true;
        var history = new SequenceAlertHistory(lite: false);
        history.Fire(h.Now.AddMinutes(-5), "told", 45);
        h.Adapter.LongRunningLastCaptures = new LongRunningQueryLastCaptures([], false, []);
        h.OpenFireReader = (q, _) => Task.FromResult(q.MetricName == "Long-Running Query" ? history.Answer(q) : AlertHistoryStanding.Empty);
        var engine = h.Build();
        foreach (var minutes in new[] { 1, 31, 31 })
        {
            h.Now = h.Now.AddMinutes(minutes);
            await engine.EvaluateServerAsync(Harness.Snapshot() with { IsPostgreSql = postgreSql });
        }

        Assert.Equal(clears, h.Resolutions.Count);
    }

    [Theory]
    /* The alert ends after a restart: a later snapshot, or no snapshot for 30 minutes. */
    [InlineData("longA:45 pass:12 restart quiet")]
    [InlineData("longA:45 pass:12 restart pass:20")]
    /* The first history read after the restart fails. */
    [InlineData("longA:45 pass:12 historyfails restart historyfails quiet")]
    /* The first history read after the restart fails while the server is silenced and the query still runs. */
    [InlineData("longA:45 historyfails suppress restart longA:45 suppress historyfails longA:45")]
    /* The query still runs after the restart, inside the cooldown. */
    [InlineData("longA:45 restart longA:45 quiet")]
    public async Task AnAlertFromBeforeTheRestart_AgreesWithTheRules(string steps)
    {
        Assert.Null(await RunAsync(Parse(steps), cooldownMinutes: 30, perDatabase: false));
        Assert.Null(await RunAsync(Parse(steps), cooldownMinutes: 30, perDatabase: true));
    }
}
