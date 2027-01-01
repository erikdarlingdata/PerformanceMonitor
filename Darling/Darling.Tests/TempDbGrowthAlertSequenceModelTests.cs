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
/// Runs fixed-seed event sequences through the real <see cref="AlertEngine"/> and through a model of the TempDB growth fit rule in
/// docs/alerts.md. A difference fails with the shortest sequence that still shows it.
/// </summary>
public sealed class TempDbGrowthAlertSequenceModelTests
{
    private const int FirstSeed = 4201;
    private const int Sequences = 300;
    private const int Steps = 120;

    /* The file layouts of a "files" step, each with 1000 MB free on its volume. */
    private static readonly (bool? Fits, TempDbFileInfo[] Files)[] Layouts =
    [
        (true, [Data(1, 64), Data(2, 64), Log(64)]),
        (false, [Data(1, 4_096), Data(2, 64), Log(64)]),
        (false, [Data(1, 600, together: true), Data(2, 600, together: true)]),
        (true, [Data(1, 600), Data(2, 600)]),
        (false, [Data(1, 64), Log(4_096)]),
        (true, [Data(1, 4_096, max: 20_500)]),
        (true, [Data(1, 1_000)]),
        (false, [Data(1, 10, percent: true)]),
        (true, [Data(1, 0), Data(2, 4_096, max: 20_000)]),
        (null, [Data(1, 4_096, volume: false)]),
    ];

    private static TempDbFileInfo Data(int id, double step, bool together = false, double max = -1, bool percent = false, bool volume = true) => new()
    {
        FileId = id, FileName = $"tempdev{id}", FileTypeDesc = "ROWS", TotalSizeMb = 20_000, MaxSizeMb = max,
        AutoGrowthMb = percent ? null : step, IsPercentGrowth = percent, GrowthPct = percent ? step : null, IsAutogrowAllFiles = together,
        VolumeMountPoint = volume ? "T:\\" : null, VolumeTotalMb = volume ? 100_000 : null, VolumeFreeMb = volume ? 1_000 : null,
    };

    private static TempDbFileInfo Log(double step) => new()
    {
        FileId = 9, FileName = "templog", FileTypeDesc = "LOG", TotalSizeMb = 20_000, AutoGrowthMb = step, MaxSizeMb = -1,
        VolumeMountPoint = "L:\\", VolumeTotalMb = 100_000, VolumeFreeMb = 1_000,
    };

    private sealed class World
    {
        public DateTime Now;
        public bool Failing, Muted, Suppressed, Off;
        public string SendResult => Muted ? "muted" : Failing ? "failed" : "told";
    }

    /// <summary>The first collection where a growth does not fit opens the alert, and the first one where all fit ends it.</summary>
    private sealed class Model(TimeSpan cooldown, bool lite)
    {
        private int _failures;
        private bool _open, _told;
        private DateTime _next, _lastFailure, _seen, _handled;

        /// <summary>What is due for this check. Null is no row, a failed read, no volume figures or a switched off alert: nothing changes.</summary>
        public string? Check(World w, bool? fits, DateTime collectedAt)
        {
            if (fits is not { } fit)
            {
                return null;
            }

            var fresh = collectedAt > _seen;
            _seen = collectedAt;
            if (fresh && fit && _open)
            {
                var told = _told;
                (_open, _told, _handled) = (false, false, default);
                return told ? "clear" : null;
            }

            _open |= fresh && !fit;

            /* The docs do not name this rule (#8887): a collection is reported once, and a later one that does not fit is news. */
            if (!_open || w.Suppressed || w.Now < _next || collectedAt <= _handled)
            {
                return null;
            }

            Sent(w.Now, w.SendResult == "failed");
            _handled = w.SendResult == "failed" ? _handled : collectedAt;
            /* Lite shows a toast beside a failed send. */
            _told |= w.SendResult == "told" || (lite && w.SendResult == "failed");
            return w.SendResult;
        }

        /* A send that reaches nobody is tried again after 1, 2, 4 ... minutes, never later than the cooldown. */
        private void Sent(DateTime now, bool failed)
        {
            _failures = !failed ? 0 : now - _lastFailure > 2 * cooldown ? 1 : _failures + 1;
            _lastFailure = failed ? now : _lastFailure;
            var wait = failed ? TimeSpan.FromMinutes(Math.Pow(2, Math.Min(_failures - 1, 10))) : cooldown;
            _next = now + (wait < cooldown ? wait : cooldown);
        }

        /* A told or muted collection is not repeated by the restart. An alert that reached nobody has no reason to wait. */
        public void Restart(DateTime now) => (_failures, _next) = (0, _told ? now + cooldown : default);
    }

    /// <summary>The fake adapter with a TempDB file read that can fail.</summary>
    internal class FailingTempDbFileRead : DispatchProxy
    {
        public IAlertReadAdapter Inner { get; set; } = null!;
        public bool Fails { get; set; }

        protected override object? Invoke(MethodInfo? method, object?[]? args) =>
            Fails && method!.Name == nameof(IAlertReadAdapter.GetTempDbFilesAsync)
                ? Task.FromException<List<TempDbFileInfo>>(new InvalidOperationException("tempdb file read failed"))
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
            switch (random.Next(20))
            {
                case < 8:
                    /* Runs of layouts that do not fit, so that an open alert lives over many collections. */
                    var layout = random.Next(2) == 0 ? 1 : random.Next(Layouts.Length);
                    steps.AddRange(Enumerable.Repeat(new Step("files", layout), Pick(1, 1, 2, 3)));
                    break;
                case < 11: steps.Add(new Step("again", Pick(1, 2, 4, 5, 15, 31, 61, 120))); break;
                case 11: steps.Add(new Step("norow")); break;
                case 12: steps.Add(new Step("readfails")); break;
                case < 15: steps.Add(new Step("sendfails")); break;
                case 15: steps.Add(new Step("mute")); break;
                case 16: steps.Add(new Step("suppress")); break;
                case 17: steps.Add(new Step("switch")); break;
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
        h.Settings.TempDbSpaceEnabled = false;
        h.Settings.TempDbLogSpaceEnabled = false;
        h.IsMuted = _ => w.Muted;
        h.Deliverer.Report = o => w.Failing && !o.Muted && o.Hold is null ? Failed with { ReachedSomebody = lite } : null;
        h.LiveAdapter = DispatchProxy.Create<IAlertReadAdapter, FailingTempDbFileRead>();
        var adapter = (FailingTempDbFileRead)(object)h.LiveAdapter;
        adapter.Inner = h.Adapter;

        var history = new SequenceAlertHistory(lite);
        var historyFails = false;
        h.OpenFireReader = (q, _) => historyFails ? throw new InvalidOperationException("history is down") : Task.FromResult(history.Answer(q));

        var model = new Model(TimeSpan.FromMinutes(cooldownMinutes), lite);
        var engine = h.Build();
        List<TempDbFileInfo> last = [];
        bool? lastFits = null;
        DateTime collectedAt = default;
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
                case "switch": h.Settings.TempDbGrowthFitEnabled = w.Off; w.Off = !w.Off; continue;
                case "restart":
                    h.Now = w.Now = w.Now.AddSeconds(1);
                    engine = h.Build();
                    model.Restart(w.Now);
                    /* The first check after the start loads the saved state, so it is part of the restart. */
                    break;
                default: h.Now = w.Now = w.Now.AddMinutes(what == "again" ? arg : 1); break;
            }

            if (what == "files")
            {
                collectedAt = w.Now;
                (lastFits, last) = (Layouts[arg].Fits, Layouts[arg].Files.ToList());
                last.ForEach(f => f.CollectionTimeUtc = collectedAt);
            }

            adapter.Fails = what == "readfails";
            h.Adapter.TempDbFiles = what == "norow" ? [] : last;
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
                history.Fire(w.Now.AddMilliseconds(1), result, 1_000);
            }

            var expected = model.Check(w, w.Off || what is "norow" or "readfails" ? null : lastFits, collectedAt);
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
    [InlineData("sendfails files:1 sendfails restart")]
    [InlineData("suppress files:1 restart suppress again:1")]
    [InlineData("files:1 again:61 sendfails files:1 sendfails restart again:31")]
    public async Task AnOpenAlertThatReachedNobody_IsSentRightAfterARestart(string steps)
    {
        Assert.Null(await RunAsync(Parse(steps), cooldownMinutes: 30, lite: false));
        Assert.Null(await RunAsync(Parse(steps), cooldownMinutes: 30, lite: true));
    }

    /// <summary>The first history read after the restart fails and the second one answers: the told files are not news, and the alert clears.</summary>
    [Fact]
    public async Task AFailedHistoryRead_IsAskedAgain_SoTheOpenAlertIsNotRepeated_AndClears()
    {
        const string steps = "files:1 historyfails restart historyfails again:31 files:0 files:0 files:0";
        Assert.Null(await RunAsync(Parse(steps), cooldownMinutes: 30, lite: false));
        Assert.Null(await RunAsync(Parse(steps), cooldownMinutes: 30, lite: true));
    }

    /// <summary>A Blocking Wait Time alert that reached nobody is sent by the first check after a restart. A told one waits, and so does a
    /// failed one in Lite, where a toast showed.</summary>
    [Theory]
    [InlineData("failed", false, 1)]
    [InlineData("failed", true, 0)]
    [InlineData("silenced", false, 1)]
    [InlineData("silenced", true, 1)]
    [InlineData("told", false, 0)]
    [InlineData("told", true, 0)]
    public async Task AnOpenBlockingWaitAlert_AfterARestart_IsSentAtOnceOnlyWhenItReachedNobody(string before, bool lite, int sent)
    {
        var h = new Harness();
        h.Settings.CooldownMinutes = 30;
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = 60;
        h.Deliverer.Report = _ => before == "failed" ? Failed with { ReachedSomebody = lite } : null;
        h.Adapter.BlockingWait = new CurrentBlockingWaitResult(h.Now.AddSeconds(-5), 600_000, 2, true, 1);
        await h.Build().EvaluateServerAsync(Harness.Snapshot(suppressed: before == "silenced"));
        var earlier = h.Deliverer.Outcomes.Count;
        Assert.Equal(before == "silenced" ? 0 : 1, earlier);

        var history = new SequenceAlertHistory(lite);
        if (before != "silenced")
        {
            history.Fire(h.Now, before, 600);
        }

        h.OpenFireReader = (q, _) => Task.FromResult(history.Answer(q));
        before = "restarted";
        h.Now = h.Now.AddMinutes(1);
        h.Adapter.BlockingWait = h.Adapter.BlockingWait with { SnapshotTime = h.Now.AddSeconds(-5) };
        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        Assert.Equal(sent, h.Deliverer.Outcomes.Count - earlier);
    }
}
