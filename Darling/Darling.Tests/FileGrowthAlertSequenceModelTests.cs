using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Notifications;
using Xunit;
using Harness = Darling.Tests.AlertEngineTests.Harness;

namespace Darling.Tests;

/// <summary>
/// Runs fixed-seed event sequences through the real <see cref="AlertEngine"/> and through a model of the Database file growth rule in
/// docs/alerts.md. A difference fails with the shortest sequence that still shows it.
/// </summary>
public sealed class FileGrowthAlertSequenceModelTests
{
    private const int FirstSeed = 5201;
    private const int Sequences = 300;
    private const int Steps = 120;

    private enum Kind
    {
        Quiet,
        Growing,
        OverShare,
    }

    /* A "files" step carries both files in one number: the kind of file A plus three times the kind of file B. */
    private static Kind[] KindsOf(int arg) => [(Kind)(arg % 3), (Kind)(arg / 3)];

    private static DatabaseFileGrowthInfo File(string name, Kind kind, DateTime collectedAt) => new()
    {
        DatabaseName = "Db" + name, FileName = name, PhysicalName = $@"D:\data\{name}.mdf", FileTypeDesc = "ROWS",
        TotalSizeMb = kind == Kind.OverShare ? 800_000 : 20_000, GrowthMb = kind == Kind.Growing ? 20_480 : 0, GrowthWindowMinutes = 60,
        VolumeMountPoint = @"D:\", VolumeTotalMb = 1_000_000, VolumeFreeMb = 100_000, ObservedAtUtc = collectedAt,
    };

    private sealed class World
    {
        public DateTime Now;
        public bool Failing, Muted, Suppressed, Off, NoRateLimit, HighShareLimit, HistoryFails;
        public string SendResult => Muted ? "muted" : Failing ? "failed" : "told";

        public bool Over(Kind kind) => kind switch
        {
            Kind.Growing => !NoRateLimit,
            Kind.OverShare => !HighShareLimit,
            _ => false,
        };
    }

    /// <summary>A growing file is told once for each newer collection, a file over its share again after each cooldown.</summary>
    private sealed class Model(TimeSpan cooldown, bool lite)
    {
        private readonly Dictionary<int, DateTime> _handled = [], _rows = [];
        private Dictionary<int, DateTime> _rowsBefore = [];
        private int _failures;
        private bool _open, _told, _historyDue, _ended, _sent;
        private DateTime _next, _lastFailure;

        /// <summary>What is due for this check. Null kinds are a failed read or a switched off alert, no kinds are a read without rows.</summary>
        public string? Check(World w, Kind[]? kinds, DateTime collectedAt)
        {
            if (kinds is null)
            {
                return null;
            }

            var over = Enumerable.Range(0, kinds.Length).Where(f => w.Over(kinds[f])).ToList();
            /* The docs do not name this case: no rows end an alert, but right after a restart they say nothing about it. */
            if (_historyDue && kinds.Length > 0 && !w.HistoryFails)
            {
                /* The cooldown goes on for a file that was told or muted. One that reached nobody has no reason to wait. */
                var before = over.Where(_rowsBefore.ContainsKey).Select(f => _rowsBefore[f]).ToList();
                _next = _sent || before.Count == 0 ? _next : before.Max() + cooldown;
                _open |= _rowsBefore.Count > 0;
                _historyDue = false;
                foreach (var (file, at) in _rowsBefore)
                {
                    _handled.TryAdd(file, at);
                }
            }

            /* The docs do not name this case: a file that comes back under a bar and goes over it again is news. */
            foreach (var file in _handled.Keys.Except(over).ToList())
            {
                _handled.Remove(file);
            }

            if (over.Count == 0)
            {
                if (!_open)
                {
                    return null;
                }

                /* When the history cannot say whether the alert reached anyone, its end is sent. */
                var told = _told || (w.HistoryFails && !_ended);
                (_open, _told) = (false, false);
                HistoryIsOver();
                /* A silenced server writes no end for an alert that reached nobody, so its rows stay open. */
                if (told || !w.Suppressed)
                {
                    _rows.Clear();
                }

                return told ? "clear" : null;
            }

            _open = true;
            var news = over.Any(f => kinds[f] == Kind.OverShare || !_handled.TryGetValue(f, out var at) || collectedAt > at);
            if (!news || w.Suppressed || w.Now < _next)
            {
                return null;
            }

            var result = w.SendResult;
            Sent(w.Now, result == "failed");
            foreach (var file in over)
            {
                if (result != "failed")
                {
                    _handled[file] = _rows[file] = w.Now;
                }
            }

            /* Lite shows a toast beside a failed send. */
            _told |= result == "told" || (lite && result == "failed");
            return result;
        }

        /* A send that reaches nobody is tried again after 1, 2, 4 ... minutes, never later than the cooldown. */
        private void Sent(DateTime now, bool failed)
        {
            _failures = !failed ? 0 : now - _lastFailure > 2 * cooldown ? 1 : _failures + 1;
            _lastFailure = failed ? now : _lastFailure;
            var wait = failed ? TimeSpan.FromMinutes(Math.Pow(2, Math.Min(_failures - 1, 10))) : cooldown;
            _next = now + (wait < cooldown ? wait : cooldown);
            _sent = true;
        }

        /// <summary>An alert ended in this process, so the alerts from before the restart are over.</summary>
        public void HistoryIsOver() => (_historyDue, _ended) = (false, true);

        public void Restart()
        {
            (_open, _ended, _sent, _failures, _next) = (false, false, false, 0, default);
            _historyDue = true;
            _rowsBefore = new Dictionary<int, DateTime>(_rows);
            _handled.Clear();
        }
    }

    /// <summary>The fake adapter with a file size read that can fail.</summary>
    internal class FailingFileSizeRead : DispatchProxy
    {
        public IAlertReadAdapter Inner { get; set; } = null!;
        public bool Fails { get; set; }

        protected override object? Invoke(MethodInfo? method, object?[]? args) =>
            Fails && method!.Name == nameof(IAlertReadAdapter.GetDatabaseFileGrowthAsync)
                ? Task.FromException<List<DatabaseFileGrowthInfo>>(new InvalidOperationException("file size read failed"))
                : method!.Invoke(Inner, args);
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
                case < 9: steps.AddRange(Enumerable.Repeat(new Step("files", Pick(0, 0, 0, 1, 1, 2, 3, 4, 5, 6, 7, 8)), Pick(1, 1, 2, 3))); break;
                case < 13: steps.Add(new Step("again", Pick(1, 2, 4, 5, 15, 31, 61, 120))); break;
                case 13: steps.Add(new Step("norow")); break;
                case 14: steps.Add(new Step("readfails")); break;
                case < 17: steps.Add(new Step("sendfails")); break;
                case 17: steps.Add(new Step("mute")); break;
                case 18: steps.Add(new Step("suppress")); break;
                case 19: steps.Add(new Step("switch")); break;
                case 20: steps.Add(new Step("ratelimit")); break;
                case 21: steps.Add(new Step("sharelimit")); break;
                case < 24: steps.Add(new Step("historyfails")); break;
                default: steps.Add(new Step("restart", random.Next(3))); break;
            }
        }

        return steps;
    }

    private static Harness NewHarness(int cooldownMinutes)
    {
        var h = new Harness();
        h.Settings.CooldownMinutes = cooldownMinutes;
        h.Settings.FileGrowthEnabled = true;
        return h;
    }

    /// <summary>The history rows of one alert: one, or in Per-event mode one for each message.</summary>
    private static IEnumerable<SequenceAlertRow> Rows(DateTime at, AlertOutcome outcome, string result, bool perEvent) =>
        (perEvent ? PerEventNotification.Split(outcome.Context!, 5).Select(m => m.Context) : [outcome.Context!])
            .Select(c => new SequenceAlertRow(at, Sent: result == "told", Failed: result == "failed", Muted: result == "muted",
                Value: outcome.NumericCurrentValue ?? 0, ContextJson: AlertContextSerializer.Serialize(c)));

    /// <summary>Runs both and returns the first difference, or null.</summary>
    private static async Task<string?> RunAsync(IReadOnlyList<Step> steps, int cooldownMinutes, bool lite, bool perEvent)
    {
        var h = NewHarness(cooldownMinutes);
        var w = new World { Now = h.Now };
        h.IsMuted = _ => w.Muted;
        h.Deliverer.Report = o => w.Failing && !o.Muted && o.Hold is null ? Failed with { ReachedSomebody = lite } : null;
        h.LiveAdapter = DispatchProxy.Create<IAlertReadAdapter, FailingFileSizeRead>();
        var adapter = (FailingFileSizeRead)(object)h.LiveAdapter;
        adapter.Inner = h.Adapter;

        var history = new SequenceAlertHistory(lite);
        h.OpenFireReader = (q, _) => w.HistoryFails
            ? Task.FromException<AlertHistoryStanding>(new InvalidOperationException("alert history read failed"))
            : Task.FromResult(history.Answer(q));

        var model = new Model(TimeSpan.FromMinutes(cooldownMinutes), lite);
        var engine = h.Build();
        Kind[]? last = null;
        DateTime collectedAt = default;
        DateTime? owed = null;

        for (var i = 0; i < steps.Count; i++)
        {
            var (what, arg) = steps[i];
            switch (what)
            {
                case "sendfails": w.Failing = !w.Failing; continue;
                case "mute": w.Muted = !w.Muted; continue;
                case "historyfails": w.HistoryFails = !w.HistoryFails; continue;
                case "suppress": w.Suppressed = !w.Suppressed; continue;
                case "switch": h.Settings.FileGrowthEnabled = w.Off; w.Off = !w.Off; continue;
                case "ratelimit": h.Settings.FileGrowthRiseMb = w.NoRateLimit ? 10_240 : 0; w.NoRateLimit = !w.NoRateLimit; continue;
                case "sharelimit": h.Settings.FileGrowthVolumePercent = w.HighShareLimit ? 60 : 90; w.HighShareLimit = !w.HighShareLimit; continue;
                case "restart":
                    h.Now = w.Now = w.Now.AddSeconds(1);
                    engine = h.Build();
                    model.Restart();
                    /* The first check after the start loads the saved state, so it is part of the restart. */
                    break;
                default: h.Now = w.Now = w.Now.AddMinutes(what == "again" ? arg : 1); break;
            }

            /* The first check after a restart reads the same sizes (0), no rows (1) or a collection where both files are quiet (2). */
            if (what == "files" || (what == "restart" && arg == 2))
            {
                (last, collectedAt) = (KindsOf(what == "files" ? arg : 0), w.Now);
            }

            var kinds = what == "norow" || (what == "restart" && arg == 1) || last is null ? [] : last;
            adapter.Fails = what == "readfails";
            h.Adapter.Files.Clear();
            h.Adapter.Files.AddRange(kinds.Select((kind, f) => File(f == 0 ? "A" : "B", kind, collectedAt)));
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

            foreach (var o in h.Deliverer.Outcomes.Skip(outcomes).Where(o => o.Hold is null))
            {
                var result = o.Muted ? "muted" : w.Failing ? "failed" : "told";
                got.Add(result);
                /* A row after the clear of the same pass, as in the stores. */
                history.Fires.AddRange(Rows(w.Now.AddMilliseconds(1), o, result, perEvent));
            }

            if (owed is not null && !w.Suppressed)
            {
                model.HistoryIsOver();
            }

            var expected = model.Check(w, w.Off || what == "readfails" ? null : kinds, collectedAt);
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
                var stamp = $"{ended:yyyy-MM-dd HH:mm}";
                if (!h.Resolutions.Skip(resolutions).Any(r => r.Message.Contains(stamp, StringComparison.Ordinal)))
                {
                    return $"step {i} ({steps[i]}): no clear names {stamp}";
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

    private static readonly AlertDelivery Failed = AlertDelivery.FromFanout(
        new EmailFanoutResult(
            EmailOutcome: AlertChannelOutcome.Failed, SendError: "SMTP: refused",
            WebhookOutcome: AlertChannelOutcome.NotAttempted, WebhookSendError: null, AnyChannelConfigured: true),
        muted: false, trayChannelPresent: false);

    /// <summary>Runs the steps against the history of both apps, with one message per alert and with one per event.</summary>
    private static async Task<string?> RunAllAsync(IReadOnlyList<Step> steps, int cooldown)
    {
        foreach (var (lite, perEvent) in new[] { (false, false), (false, true), (true, false), (true, true) })
        {
            if (await RunAsync(steps, cooldown, lite, perEvent) is { } difference)
            {
                return $"lite {lite}, per event {perEvent}, {difference}";
            }
        }

        return null;
    }

    private static async Task<string> ShrinkAsync(List<Step> steps, int cooldown)
    {
        for (var size = steps.Count / 2; size > 0;)
        {
            var cut = false;
            for (var at = 0; at + size <= steps.Count; at++)
            {
                var shorter = steps.Take(at).Concat(steps.Skip(at + size)).ToList();
                if (await RunAllAsync(shorter, cooldown) is not null)
                {
                    (steps, cut) = (shorter, true);
                    at--;
                }
            }

            size = cut ? Math.Min(size, steps.Count) : size / 2;
        }

        return $"cooldown {cooldown}: {string.Join(' ', steps)} => {await RunAllAsync(steps, cooldown)}";
    }

    [Fact]
    public async Task TheEngineAgreesWithTheRules_OverLongSequences()
    {
        var differences = new List<string>();
        for (var seed = FirstSeed; seed < FirstSeed + Sequences && differences.Count < 8; seed++)
        {
            var steps = Generate(seed);
            var cooldown = seed % 2 == 0 ? 5 : 30;
            if (await RunAllAsync(steps, cooldown) is not null)
            {
                differences.Add($"seed {seed}, {await ShrinkAsync(steps, cooldown)}");
            }
        }

        Assert.True(differences.Count == 0, string.Join("\n", differences));
    }

    private static List<Step> Parse(string steps) =>
        steps.Split(' ').Select(s => s.Split(':')).Select(p => new Step(p[0], p.Length > 1 ? int.Parse(p[1]) : 0)).ToList();

    [Theory]
    [InlineData("sendfails files:1 sendfails restart")]
    [InlineData("mute files:1 mute restart again:61")]
    [InlineData("files:1 restart:2")]
    [InlineData("files:2 restart:1 files:0")]
    [InlineData("files:1 restart:1 again:61")]
    [InlineData("files:1 files:0 restart:2")]
    [InlineData("files:1 suppress files:0 restart suppress files:1")]
    [InlineData("files:1 historyfails restart:2 historyfails again:1")]
    [InlineData("files:1 historyfails restart historyfails again:1 files:0")]
    public async Task AfterARestart_NoAlertAndNoClearIsLostOrRepeated(string steps) =>
        Assert.Null(await RunAllAsync(Parse(steps), cooldown: 30));

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ADatabaseWithoutSizes_StaysInTheAlert_WhileAnotherOneStillGrows(bool restart)
    {
        var h = NewHarness(cooldownMinutes: 30);
        var history = new SequenceAlertHistory(lite: false);
        h.OpenFireReader = (q, _) => Task.FromResult(history.Answer(q));
        var engine = h.Build();
        var collectedAt = h.Now;

        await LookAsync(h, engine, File("A", Kind.Growing, collectedAt), File("B", Kind.Growing, collectedAt));
        history.Fires.AddRange(Rows(collectedAt, Assert.Single(h.Deliverer.Outcomes), "told", perEvent: false));
        engine = restart ? h.Build() : engine;
        await LookAsync(h, engine, File("B", Kind.Growing, collectedAt));
        await LookAsync(h, engine, File("B", Kind.Quiet, h.Now));

        AssertEndsWithoutCheckingA(h);
    }

    private static async Task LookAsync(Harness h, AlertEngine engine, params DatabaseFileGrowthInfo[] files)
    {
        h.Adapter.Files.Clear();
        h.Adapter.Files.AddRange(files);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        h.Now = h.Now.AddMinutes(1);
    }

    private static void AssertEndsWithoutCheckingA(Harness h)
    {
        var end = Assert.Single(h.Resolutions);
        Assert.True(end.NotRechecked);
        Assert.Contains("DbA", end.Message, StringComparison.Ordinal);
    }

    /// <summary>The process opens the alert with its own database before the history answers: the stored names join it.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AStoredDatabaseWithoutSizes_StaysInTheAlert_WhenTheFirstHistoryReadFails(bool perEvent)
    {
        var h = NewHarness(cooldownMinutes: 30);
        var history = new SequenceAlertHistory(lite: false);
        var historyFails = false;
        h.OpenFireReader = (q, _) => historyFails
            ? Task.FromException<AlertHistoryStanding>(new InvalidOperationException("alert history read failed"))
            : Task.FromResult(history.Answer(q));
        var collectedAt = h.Now;
        await LookAsync(h, h.Build(), File("A", Kind.Growing, collectedAt), File("B", Kind.Growing, collectedAt));
        history.Fires.AddRange(Rows(collectedAt, Assert.Single(h.Deliverer.Outcomes), "told", perEvent));

        var restarted = h.Build();
        historyFails = true;
        await LookAsync(h, restarted, File("B", Kind.Growing, collectedAt));
        historyFails = false;
        await LookAsync(h, restarted, File("B", Kind.Growing, collectedAt));
        await LookAsync(h, restarted, File("B", Kind.Quiet, h.Now));

        AssertEndsWithoutCheckingA(h);
    }

    /// <summary>The newest stored alert lists only B's files, and A is still open without sizes.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ADatabaseWithoutSizes_StaysInTheAlert_WhenAnotherOneIsSentBeforeTheRestart(bool perEvent)
    {
        var h = NewHarness(cooldownMinutes: 30);
        var history = new SequenceAlertHistory(lite: false);
        h.OpenFireReader = (q, _) => Task.FromResult(history.Answer(q));
        var engine = h.Build();
        await LookAsync(h, engine, File("A", Kind.Growing, h.Now), File("B", Kind.Growing, h.Now));
        h.Now = h.Now.AddMinutes(60);
        var sentAgainAt = h.Now;
        await LookAsync(h, engine, File("B", Kind.Growing, sentAgainAt));
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        history.Fires.AddRange(Rows(sentAgainAt.AddMinutes(-61), h.Deliverer.Outcomes[0], "told", perEvent));
        history.Fires.AddRange(Rows(sentAgainAt, h.Deliverer.Outcomes[1], "told", perEvent));

        await LookAsync(h, h.Build(), File("B", Kind.Quiet, h.Now));

        AssertEndsWithoutCheckingA(h);
    }

    /// <summary>The file's database is gone from the first sizes after the restart: the alert ends as not checked again.</summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task AnAlertWhoseDatabaseIsNotReadAfterARestart_EndsAsNotRechecked(bool muted, bool perEvent)
    {
        foreach (var lite in new[] { false, true })
        {
            var h = NewHarness(cooldownMinutes: 30);
            h.IsMuted = _ => muted;
            h.Adapter.Files.Add(File("A", Kind.Growing, h.Now));
            await h.Build().EvaluateServerAsync(Harness.Snapshot());

            var history = new SequenceAlertHistory(lite);
            history.Fires.AddRange(Rows(h.Now, Assert.Single(h.Deliverer.Outcomes), muted ? "muted" : "told", perEvent));
            h.OpenFireReader = (q, _) => Task.FromResult(history.Answer(q));
            h.Now = h.Now.AddMinutes(1);
            h.Adapter.Files.Clear();
            h.Adapter.Files.Add(File("B", Kind.Quiet, h.Now));
            await h.Build().EvaluateServerAsync(Harness.Snapshot());

            var end = Assert.Single(h.Resolutions);
            Assert.True(end.NotRechecked);
            Assert.Equal(muted, end.ReachedNobody);
        }
    }
}
