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
        public bool Failing, Muted, Suppressed, Off, NoRateLimit, HighShareLimit;
        public string SendResult => Muted ? "muted" : Failing ? "failed" : "told";

        public bool Over(Kind kind) => kind switch
        {
            Kind.Growing => !NoRateLimit,
            Kind.OverShare => !HighShareLimit,
            _ => false,
        };
    }

    /// <summary>A growing file is told once for each newer collection, a file over its share again after each cooldown.</summary>
    private sealed class Model(TimeSpan cooldown)
    {
        private readonly Dictionary<int, DateTime> _handled = [], _rows = [];
        private int _failures;
        private bool _told, _restarted;
        private DateTime _next, _lastFailure;

        /// <summary>What is due for this check. Null kinds are a failed read or a switched off alert, no kinds are a read without rows.</summary>
        public string? Check(World w, Kind[]? kinds, DateTime collectedAt)
        {
            /* The docs do not name this case: no rows end an alert, but right after a restart they say nothing about it. */
            if (kinds is null || (kinds.Length == 0 && _restarted))
            {
                return null;
            }

            var over = Enumerable.Range(0, kinds.Length).Where(f => w.Over(kinds[f])).ToList();
            if (_restarted)
            {
                /* The cooldown goes on for a file that was told or muted. One that reached nobody has no reason to wait. */
                var handled = over.Where(_rows.ContainsKey).Select(f => _rows[f]).ToList();
                (_restarted, _failures, _next) = (false, 0, handled.Count == 0 ? default : handled.Max() + cooldown);
                _handled.Clear();
                foreach (var (file, at) in _rows)
                {
                    _handled[file] = at;
                }
            }

            /* The docs do not name this case: a file that comes back under a bar and goes over it again is news. */
            foreach (var file in _handled.Keys.Except(over).ToList())
            {
                _handled.Remove(file);
            }

            if (over.Count == 0)
            {
                var told = _told;
                _told = false;
                /* A silenced server writes no end for an alert that reached nobody, so its rows stay open. */
                if (told || !w.Suppressed)
                {
                    _rows.Clear();
                }

                return told ? "clear" : null;
            }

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

            _told |= result == "told";
            return result;
        }

        /* A send that reaches nobody is tried again after 1, 2, 4 ... minutes, never later than the cooldown. */
        private void Sent(DateTime now, bool failed)
        {
            _failures = !failed ? 0 : now - _lastFailure > 2 * cooldown ? 1 : _failures + 1;
            _lastFailure = failed ? now : _lastFailure;
            var wait = failed ? TimeSpan.FromMinutes(Math.Pow(2, Math.Min(_failures - 1, 10))) : cooldown;
            _next = now + (wait < cooldown ? wait : cooldown);
        }

        public void Restart() => _restarted = true;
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
            switch (random.Next(24))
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

    private static AlertHistoryFire Row(DateTime at, AlertOutcome outcome) =>
        new(at, outcome.NumericCurrentValue ?? 0, AlertContextSerializer.Serialize(outcome.Context!));

    /// <summary>Runs both and returns the first difference, or null.</summary>
    private static async Task<string?> RunAsync(IReadOnlyList<Step> steps, int cooldownMinutes)
    {
        var h = NewHarness(cooldownMinutes);
        var w = new World { Now = h.Now };
        h.IsMuted = _ => w.Muted;
        h.Deliverer.Report = o => w.Failing && !o.Muted && o.Hold is null ? Failed : null;
        h.LiveAdapter = DispatchProxy.Create<IAlertReadAdapter, FailingFileSizeRead>();
        var adapter = (FailingFileSizeRead)(object)h.LiveAdapter;
        adapter.Inner = h.Adapter;

        var fires = new List<(AlertHistoryFire Row, string Result)>();
        var clears = new List<DateTime>();
        /* As in Darling's store: a fire whose every channel failed is in no read, a muted one only where muted fires count. */
        h.OpenFireReader = (q, _) => Task.FromResult(new AlertHistoryStanding(
            fires.Where(f => f.Row.FireAtUtc < q.UntilUtc && (f.Result == "told" || (f.Result == "muted" && !q.OnlyReached && q.CountMuted)))
                .Reverse().Select(f => f.Row).ToList(),
            clears.Where(c => c < q.UntilUtc).Reverse().Select(c => new AlertHistoryClear(c, null, null)).ToList()));

        var model = new Model(TimeSpan.FromMinutes(cooldownMinutes));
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
                clears.Add(w.Now);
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
                fires.Add((Row(w.Now.AddMilliseconds(1), o), result));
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
        for (var seed = FirstSeed; seed < FirstSeed + Sequences && differences.Count < 8; seed++)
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
    public async Task AfterARestart_NoAlertAndNoClearIsLostOrRepeated(string steps) =>
        Assert.Null(await RunAsync(Parse(steps), cooldownMinutes: 30));

    /// <summary>The file's database is gone from the first sizes after the restart: the alert ends as not checked again.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AnAlertWhoseDatabaseIsNotReadAfterARestart_EndsAsNotRechecked(bool muted)
    {
        var h = NewHarness(cooldownMinutes: 30);
        h.IsMuted = _ => muted;
        h.Adapter.Files.Add(File("A", Kind.Growing, h.Now));
        await h.Build().EvaluateServerAsync(Harness.Snapshot());
        var row = Row(h.Now, Assert.Single(h.Deliverer.Outcomes));

        h.OpenFireReader = (q, _) => Task.FromResult(new AlertHistoryStanding(muted && q.OnlyReached ? [] : [row], []));
        h.Now = h.Now.AddMinutes(1);
        h.Adapter.Files.Clear();
        h.Adapter.Files.Add(File("B", Kind.Quiet, h.Now));
        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        var end = Assert.Single(h.Resolutions);
        Assert.True(end.NotRechecked);
        Assert.Equal(muted, end.ReachedNobody);
    }
}
