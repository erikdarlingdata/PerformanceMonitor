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
/// Runs fixed-seed event sequences through the real <see cref="AlertEngine"/> and through a model of the TempDB space and TempDB
/// log space rules in docs/alerts.md. A difference fails with the shortest sequence that still shows it.
/// </summary>
public sealed class TempDbAlertSequenceModelTests
{
    private const int FirstSeed = 1201;
    private const int Sequences = 300;
    private const int Steps = 120;

    /* Added to the percent of a "read" step: the log reuse wait is NOTHING, without and with an open transaction. */
    private const int Reusable = 1000;
    private const int Held = 2000;

    private sealed class World
    {
        public DateTime Now;
        public bool Failing, Muted, Suppressed;
        public int Limit = 80;
        public string SendResult => Muted ? "muted" : Failing ? "failed" : "told";
    }

    /// <summary>3 collections in a row at or over the limit open the alert, and the first one under it ends it.</summary>
    private sealed class Model(TimeSpan cooldown, bool lite)
    {
        private int _streak, _failures;
        private bool _open, _told;
        private DateTime _next, _lastFailure;
        private DateTime? _reported;

        /// <summary>What is due for this check. A null reading is no row, a failed read or an unread log: nothing changes.</summary>
        public string? Check(World w, int? reading, DateTime collectedAt, bool fresh)
        {
            if (reading is not { } value)
            {
                return null;
            }

            /* The docs do not name this rule (#9247): a log that can be reused, with no open transaction, is not full. */
            var over = value % 1000 >= w.Limit && value / 1000 != Reusable / 1000;
            if (fresh)
            {
                _streak = over ? _streak + 1 : 0;
                _open |= _streak >= 3;
            }

            if (fresh && !over && _open)
            {
                var told = _told;
                (_open, _told, _reported) = (false, false, null);
                return told ? "clear" : null;
            }

            /* The cooldown belongs to the server and the alert, so an alert that opens again soon waits for it too. */
            if (!_open || !over || w.Suppressed || w.Now < _next)
            {
                return null;
            }

            /* A collection that was reported, muted or not, is not news. One whose send failed still is. */
            if (collectedAt <= _reported)
            {
                return null;
            }

            _reported = w.SendResult == "failed" ? _reported : collectedAt;
            Sent(w.Now, w.SendResult == "failed");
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

        /* A told alert is not repeated by the restart. One that reached nobody has no reason to wait. */
        public void Restart(DateTime now) => (_failures, _next) = (0, _told ? now + cooldown : default);
    }

    /// <summary>The fake adapter with a TempDB read that can fail.</summary>
    internal class FailingTempDbRead : DispatchProxy
    {
        public IAlertReadAdapter Inner { get; set; } = null!;
        public bool Fails { get; set; }

        protected override object? Invoke(MethodInfo? method, object?[]? args) =>
            Fails && method!.Name == nameof(IAlertReadAdapter.GetTempDbSpaceAsync)
                ? Task.FromException<TempDbSpaceInfo?>(new InvalidOperationException("tempdb read failed"))
                : method!.Invoke(Inner, args);
    }

    private readonly record struct Step(string Do, int Arg = 0)
    {
        public override string ToString() => $"{Do}:{Arg}";
    }

    private static List<Step> Generate(int seed, bool log)
    {
        var random = new Random(seed);
        int Pick(params int[] values) => values[random.Next(values.Length)];
        var steps = new List<Step>();
        while (steps.Count < Steps)
        {
            switch (random.Next(20))
            {
                case < 8:
                    /* Runs, so that the 3 collections are reached often. */
                    var percent = Pick(40, 79, 80, 85, 95, 95) + (log ? Pick(0, 0, 0, Reusable, Held) : 0);
                    steps.AddRange(Enumerable.Repeat(new Step("read", percent), Pick(1, 2, 3, 3, 4)));
                    break;
                case < 11: steps.Add(new Step("again", Pick(1, 2, 4, 5, 15, 31, 61, 120))); break;
                case 11: steps.Add(new Step(log && random.Next(2) == 0 ? "nolog" : "norow")); break;
                case 12: steps.Add(new Step("readfails")); break;
                case < 15: steps.Add(new Step("sendfails")); break;
                case 15: steps.Add(new Step("mute")); break;
                case 16: steps.Add(new Step("suppress")); break;
                case 17: steps.Add(new Step("limit", Pick(80, 90, 96))); break;
                default: steps.Add(new Step("restart")); break;
            }
        }

        return steps;
    }

    private static TempDbSpaceInfo Row(int? reading, DateTime at, bool log)
    {
        var percent = reading % 1000;
        var row = new TempDbSpaceInfo { TotalReservedMb = 10, UnallocatedMb = 90, CollectionTimeUtc = at };
        if (!log)
        {
            (row.TotalReservedMb, row.UnallocatedMb) = (percent!.Value, 100 - percent.Value);
            return row;
        }

        row.LogUsedPercent = percent;
        row.LogReuseWaitDesc = reading >= Reusable ? "NOTHING" : null;
        row.HolderSessionId = reading >= Held ? 71 : null;
        return row;
    }

    /// <summary>Runs both and returns the first difference, or null.</summary>
    private static async Task<string?> RunAsync(IReadOnlyList<Step> steps, bool log, int cooldownMinutes, bool lite)
    {
        var h = new Harness();
        var w = new World { Now = h.Now };
        h.Settings.CooldownMinutes = cooldownMinutes;
        h.Settings.TempDbSpaceEnabled = !log;
        h.Settings.TempDbLogSpaceEnabled = log;
        h.IsMuted = _ => w.Muted;
        h.Deliverer.Report = o => w.Failing && !o.Muted && o.Hold is null ? Failed with { ReachedSomebody = lite } : null;
        h.LiveAdapter = DispatchProxy.Create<IAlertReadAdapter, FailingTempDbRead>();
        var adapter = (FailingTempDbRead)(object)h.LiveAdapter;
        adapter.Inner = h.Adapter;

        var history = new SequenceAlertHistory(lite);
        h.OpenFireReader = (q, _) => Task.FromResult(history.Answer(q));

        var model = new Model(TimeSpan.FromMinutes(cooldownMinutes), lite);
        var engine = h.Build();
        TempDbSpaceInfo? last = null;
        int? lastReading = null;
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
                case "limit":
                    w.Limit = h.Settings.TempDbSpaceThresholdPercent = h.Settings.TempDbLogSpaceThresholdPercent = arg;
                    continue;
                case "restart":
                    h.Now = w.Now = w.Now.AddSeconds(1);
                    engine = h.Build();
                    model.Restart(w.Now);
                    /* The first check after the start loads the saved state, so it is part of the restart. */
                    break;
                default: h.Now = w.Now = w.Now.AddMinutes(what == "again" ? arg : 1); break;
            }

            var fresh = what is "read" or "nolog";
            if (fresh)
            {
                lastReading = what == "read" ? arg : null;
                collectedAt = w.Now;
                last = Row(lastReading, collectedAt, log);
            }

            adapter.Fails = what == "readfails";
            h.Adapter.TempDb = what == "norow" ? null : last;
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
                history.Fire(w.Now.AddMilliseconds(1), result, 90);
            }

            var expected = model.Check(w, what is "norow" or "readfails" ? null : lastReading, collectedAt, fresh);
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

    private static async Task<string> ShrinkAsync(List<Step> steps, bool log, int cooldown, bool lite)
    {
        for (var size = steps.Count / 2; size > 0;)
        {
            var cut = false;
            for (var at = 0; at + size <= steps.Count; at++)
            {
                var shorter = steps.Take(at).Concat(steps.Skip(at + size)).ToList();
                if (await RunAsync(shorter, log, cooldown, lite) is not null)
                {
                    (steps, cut) = (shorter, true);
                    at--;
                }
            }

            size = cut ? Math.Min(size, steps.Count) : size / 2;
        }

        return $"cooldown {cooldown}: {string.Join(' ', steps)} => {await RunAsync(steps, log, cooldown, lite)}";
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheEngineAgreesWithTheRules_OverLongSequences(bool log)
    {
        var differences = new List<string>();
        for (var seed = FirstSeed; seed < FirstSeed + Sequences && differences.Count < 8; seed++)
        {
            var steps = Generate(seed, log);
            var cooldown = seed % 2 == 0 ? 5 : 30;
            foreach (var lite in new[] { false, true })
            {
                if (await RunAsync(steps, log, cooldown, lite) is not null)
                {
                    differences.Add($"seed {seed}, lite {lite}, {await ShrinkAsync(steps, log, cooldown, lite)}");
                }
            }
        }

        Assert.True(differences.Count == 0, string.Join("\n", differences));
    }

    private static List<Step> Parse(string steps) =>
        steps.Split(' ').Select(s => s.Split(':')).Select(p => new Step(p[0], p.Length > 1 ? int.Parse(p[1]) : 0)).ToList();

    /* The last sequence has an earlier alert that was told and ended in the same silence. */
    [Theory]
    [InlineData(false, "sendfails read:95 read:95 read:95 sendfails restart")]
    [InlineData(true, "sendfails read:95 read:95 read:95 sendfails restart")]
    [InlineData(false, "suppress read:95 read:95 read:95 restart suppress read:95")]
    [InlineData(true, "suppress read:95 read:95 read:95 restart suppress read:95")]
    [InlineData(false, "read:95 read:95 read:95 suppress read:40 read:95 read:95 read:95 restart suppress read:95")]
    [InlineData(true, "read:95 read:95 read:95 suppress read:40 read:95 read:95 read:95 restart suppress read:95")]
    public async Task AnOpenAlertThatReachedNobody_IsSentRightAfterARestart(bool log, string steps)
    {
        Assert.Null(await RunAsync(Parse(steps), log, cooldownMinutes: 30, lite: false));
        Assert.Null(await RunAsync(Parse(steps), log, cooldownMinutes: 30, lite: true));
    }

    private static readonly AlertDelivery HeldByTheCooldown = AlertDelivery.FromFanout(
        new EmailFanoutResult(
            EmailOutcome: AlertChannelOutcome.Throttled, SendError: null,
            WebhookOutcome: AlertChannelOutcome.NotAttempted, WebhookSendError: null, AnyChannelConfigured: true),
        muted: false, trayChannelPresent: false);

    /// <summary>Stores a collection over the limit of the named alert.</summary>
    private static void Store(Harness h, string alert, DateTime collectedAt)
    {
        if (alert == "growth")
        {
            h.Adapter.TempDbFiles =
            [
                new TempDbFileInfo
                {
                    FileId = 1, FileName = "tempdev", FileTypeDesc = "ROWS", TotalSizeMb = 20_000, AutoGrowthMb = 4_096, MaxSizeMb = -1,
                    VolumeMountPoint = "T:\\", VolumeTotalMb = 100_000, VolumeFreeMb = 1_000, CollectionTimeUtc = collectedAt
                },
            ];
        }
        else
        {
            h.Adapter.TempDb = Row(95, collectedAt, log: alert == "log");
        }
    }

    private static async Task CollectAsync(AlertEngine engine, Harness h, string alert)
    {
        Store(h, alert, h.Now);
        await engine.EvaluateServerAsync(Harness.Snapshot());
    }

    /// <summary>An engine whose alert has just been sent for the first time.</summary>
    private static async Task<AlertEngine> OpenAsync(Harness h, string alert)
    {
        h.Settings.TempDbSpaceEnabled = alert == "space";
        h.Settings.TempDbLogSpaceEnabled = alert == "log";
        var engine = h.Build();
        for (var i = 0; i < (alert == "growth" ? 1 : 3); i++)
        {
            h.Now = h.Now.AddMinutes(1);
            await CollectAsync(engine, h, alert);
        }

        Assert.Single(h.Deliverer.Outcomes);
        return engine;
    }

    private static async Task ReadAgainAfterTheCooldownAsync(AlertEngine engine, Harness h)
    {
        h.Now = h.Now.AddMinutes(61);
        await engine.EvaluateServerAsync(Harness.Snapshot());
    }

    [Theory]
    [InlineData("space")]
    [InlineData("log")]
    public async Task AToldAlert_IsNotRepeatedOnTheSameCollection_ButOnTheNextOne(string alert)
    {
        var h = new Harness();
        var engine = await OpenAsync(h, alert);

        await ReadAgainAfterTheCooldownAsync(engine, h);
        await ReadAgainAfterTheCooldownAsync(engine, h);
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddMinutes(1);
        await CollectAsync(engine, h, alert);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    [Theory]
    [InlineData("space")]
    [InlineData("log")]
    [InlineData("growth")]
    public async Task ASendHeldByTheCooldown_IsTriedAgainOnTheSameCollection_UntilItIsTold(string alert)
    {
        var h = new Harness();
        h.Deliverer.Report = _ => HeldByTheCooldown;
        var engine = await OpenAsync(h, alert);

        h.Deliverer.Report = _ => null;
        await ReadAgainAfterTheCooldownAsync(engine, h);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);

        await ReadAgainAfterTheCooldownAsync(engine, h);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    /// <summary>A collection that started before the alert was sent can be stored after it. The alert did not report it.</summary>
    [Theory]
    [InlineData("space")]
    [InlineData("log")]
    [InlineData("growth")]
    public async Task AfterARestart_OnlyTheCollectionThatTheAlertRead_CountsAsReported(string alert)
    {
        var h = new Harness();
        var history = new SequenceAlertHistory(lite: false);
        h.OpenFireReader = (q, _) => Task.FromResult(history.Answer(q));
        await OpenAsync(h, alert);
        history.Fires.Add(new SequenceAlertRow(
            h.Now.AddSeconds(30), Sent: true, Value: 95, ContextJson: AlertContextSerializer.Serialize(h.Deliverer.Outcomes[0].Context!)));

        var startedBeforeTheSend = h.Now.AddSeconds(20);
        h.Now = h.Now.AddMinutes(1);
        await RestartAsync();
        Assert.Single(h.Deliverer.Outcomes);

        Store(h, alert, startedBeforeTheSend);
        await RestartAsync();
        Assert.Equal(2, h.Deliverer.Outcomes.Count);

        /* A start begins the cooldown of an open alert anew. */
        async Task RestartAsync()
        {
            var engine = h.Build();
            await engine.EvaluateServerAsync(Harness.Snapshot());
            await ReadAgainAfterTheCooldownAsync(engine, h);
        }
    }
}
