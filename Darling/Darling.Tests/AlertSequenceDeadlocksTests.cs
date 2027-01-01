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
/// Runs long fixed-seed event sequences through the Deadlocks check of the real <see cref="AlertEngine"/> and through a small model
/// of the rules in docs/alerts.md, with the alert history of each app. A difference fails with the shortest sequence that shows it.
/// </summary>
public sealed class AlertSequenceDeadlocksTests
{
    private const int FirstSeed = 1;
    private const int Sequences = 300;
    private const int Steps = 120;
    private const int CriticalPerHour = 20;

    /* A send that reaches nobody is tried again after 1, 2, 4 ... minutes, never later than the cooldown. */
    private sealed class SendClock(TimeSpan cooldown)
    {
        private DateTime _lastFailure;
        public DateTime NextUtc { get; private set; }
        public int Failures { get; private set; }

        public void Sent(DateTime now, string result)
        {
            if (result != "failed")
            {
                (Failures, NextUtc) = (0, now + cooldown);
                return;
            }

            Failures = now - _lastFailure > 2 * cooldown ? 1 : Failures + 1;
            _lastFailure = now;
            var wait = TimeSpan.FromMinutes(Math.Pow(2, Math.Min(Failures - 1, 10)));
            NextUtc = now + (wait < cooldown ? wait : cooldown);
        }

        public void Forget() => (Failures, NextUtc) = (0, default);
    }

    private sealed class World
    {
        public DateTime Now, LastRun;
        public bool Failing, Muted, Suppressed, CollectorStopped, ReadFails, Off;
        public int Limit = 1;
        public string SendResult => Muted ? "muted" : Failing ? "failed" : "told";
    }

    /// <summary>One page an episode, one more for a rise to Critical, and a clear that needs a later collector run.</summary>
    private sealed class Model(TimeSpan cooldown, bool lite)
    {
        private readonly SendClock _clock = new(cooldown);
        private readonly List<DateTime> _deadlocks = [];
        private bool _open, _paged, _told, _failedRow, _known;
        private int _tier, _seen, _lastCount, _savedCount, _countFromBefore;
        private DateTime _seenAt;
        private DateTime? _dueSince;

        public void Arrive(DateTime at) => _deadlocks.Add(at);

        /// <summary>What must be sent for this check, or null. A clear is due whether the server is silenced or not.</summary>
        public string? Check(World w)
        {
            if (w.Off)
            {
                /* No document says it: an alert that is switched off ends without a message, and starts new when it is switched on. */
                End();
                return null;
            }

            if (w.ReadFails)
            {
                return null;
            }

            var count = _deadlocks.Count(d => d > w.Now.AddHours(-1));
            if (count < w.Limit)
            {
                return Quiet(w);
            }

            /* Deadlocks that come while a clear waits are a new alert. Right after a restart old and new cannot be told apart. */
            if (_dueSince is not null && (!_known || _deadlocks.Count > _seen))
            {
                (_paged, _tier) = (false, 0);
            }

            _seenAt = !_known || _deadlocks.Count > _seen ? w.Now : _seenAt;
            (_open, _known, _dueSince, _seen, _lastCount) = (true, true, null, _deadlocks.Count, count);
            _savedCount = Math.Min(_savedCount, count);

            var tier = count >= CriticalPerHour ? 2 : 1;
            var rises = _paged && tier > _tier;
            var ready = w.Now >= _clock.NextUtc;
            if (w.Suppressed || !(ready || (rises && _clock.Failures == 0)))
            {
                return null;
            }

            if (_paged && !rises)
            {
                _savedCount = count;
                return null;
            }

            _clock.Sent(w.Now, w.SendResult);
            _failedRow |= w.SendResult == "failed";
            if (w.SendResult != "failed")
            {
                (_paged, _tier, _savedCount) = (true, tier, count);
                _told |= w.SendResult == "told";
            }

            return $"{w.SendResult} {tier}";
        }

        private string? Quiet(World w)
        {
            if (!_open)
            {
                return null;
            }

            /* A limit above the count of the alert ends it at once. */
            var expired = false;
            if ((_lastCount >= w.Limit || _countFromBefore >= w.Limit) && w.LastRun <= _seenAt)
            {
                _dueSince ??= w.Now;
                if (w.Now - _dueSince < TimeSpan.FromMinutes(30))
                {
                    return null;
                }

                expired = true;
            }

            var told = _told;
            End();
            _told = false;
            _failedRow &= w.Suppressed;
            return told ? expired ? "expired" : "clear" : null;
        }

        private void End() =>
            (_open, _paged, _tier, _dueSince, _lastCount, _savedCount, _countFromBefore) = (false, false, 0, null, 0, 0, 0);

        public void OwedClearSent() => (_told, _failedRow) = (false, false);

        public void Restart(DateTime now)
        {
            _clock.Forget();
            /* Only an alert that was handled is open after a restart. Lite cannot tell a failed row from one that was seen. */
            _open = _savedCount > 0;
            _told |= lite && _failedRow;
            _dueSince = _open && (_dueSince is not null || !_paged) ? now : null;
            (_known, _seenAt, _lastCount, _countFromBefore) = (false, now, 0, _savedCount);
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
            steps.Add(random.Next(26) switch
            {
                < 5 => new Step("deadlock", Pick(1, 1, 2, 3)),
                5 => new Step("deadlock", 20),
                6 => new Step("monitor", 1),
                7 => new Step("excluded", 1),
                < 10 => new Step("run"),
                10 => new Step("norun"),
                11 => new Step("collector"),
                12 => new Step("readfails"),
                < 18 => new Step("pass", Pick(1, 4, 6, 15, 31, 31, 61, 120)),
                < 20 => new Step("sendfails"),
                20 => new Step("mute"),
                21 => new Step("suppress"),
                22 => new Step("limit", Pick(1, 1, 2, 3)),
                23 => new Step("switch"),
                _ => new Step("restart"),
            });
        }

        return steps;
    }

    private static DeadlockAlertRow Row(string kind, DateTime collectedAt)
    {
        var row = AlertEngineTests.DeadlockRow(kind == "excluded" ? "Ignored" : "StackOverflow");
        row.NewestSampleUtc = collectedAt;
        if (kind == "monitor")
        {
            row.DeadlockGraphXml = row.DeadlockGraphXml.Replace(
                "spid=\"55\"", "spid=\"55\" clientapp=\"PerformanceMonitorDarling\"", StringComparison.Ordinal);
        }

        /* A counted row without its graph, so that a check does not parse each graph again. */
        row.DropGraph();
        return row;
    }

    /// <summary>Runs both and returns the first difference, or null.</summary>
    private static async Task<string?> RunAsync(IReadOnlyList<Step> steps, int cooldownMinutes, bool lite)
    {
        var h = new Harness();
        var w = new World { Now = h.Now, LastRun = h.Now };
        h.Settings.CooldownMinutes = cooldownMinutes;
        h.Settings.DeadlockEnabled = true;
        h.Settings.DeadlockCountThreshold = w.Limit;
        h.Settings.ExcludedDatabasesList.Add("Ignored");
        h.IsMuted = _ => w.Muted;
        h.Deliverer.Report = o => w.Failing && !o.Muted && o.Hold is null ? Failed : null;
        h.Adapter.CollectorReadsOf = c => new CollectorReads(c, w.LastRun, 1);

        var history = new SequenceAlertHistory(lite);
        h.OpenFireReader = (q, _) => Task.FromResult(history.Answer(q));
        h.EscalationSeedReader = (q, _) =>
        {
            var standing = history.Answer(new OpenFireQuery(q.ServerKey, q.MetricName, [q.ResolutionTitle], q.UntilUtc, q.CountMuted));
            var last = standing.Fires.FirstOrDefault(f => f.FireAtUtc >= q.SinceUtc);
            return Task.FromResult(last is null || standing.Clears.Any(c => c.AtUtc >= last.FireAtUtc)
                ? null
                : AlertContextSerializer.TryReadSeverity(last.ContextJson));
        };

        var model = new Model(TimeSpan.FromMinutes(cooldownMinutes), lite);
        var engine = h.Build();
        var rows = new List<(DateTime At, DeadlockAlertRow Row)>();
        (DateTime At, string What)? owed = null;

        for (var i = 0; i < steps.Count; i++)
        {
            var (what, arg) = steps[i];
            switch (what)
            {
                case "sendfails": w.Failing = !w.Failing; continue;
                case "mute": w.Muted = !w.Muted; continue;
                case "suppress": w.Suppressed = !w.Suppressed; continue;
                case "collector": w.CollectorStopped = !w.CollectorStopped; continue;
                case "limit": h.Settings.DeadlockCountThreshold = w.Limit = arg; continue;
                case "switch": h.Settings.DeadlockEnabled = w.Off; w.Off = !w.Off; continue;
                case "restart":
                    h.Now = w.Now = w.Now.AddSeconds(1);
                    engine = h.Build();
                    model.Restart(w.Now);
                    /* The first check after the start loads the saved state, so it is part of the restart. */
                    break;
                default: h.Now = w.Now = w.Now.AddMinutes(what == "pass" ? arg : 1); break;
            }

            w.ReadFails = h.Adapter.DeadlocksThrows = what == "readfails";
            if (!w.CollectorStopped && what != "norun")
            {
                w.LastRun = w.Now.AddSeconds(-5);
                for (var n = 0; what is "deadlock" or "monitor" or "excluded" && n < arg; n++)
                {
                    rows.Add((w.LastRun, Row(what, w.LastRun)));
                    if (what == "deadlock")
                    {
                        model.Arrive(w.LastRun);
                    }
                }
            }

            h.Adapter.Deadlocks.Clear();
            h.Adapter.Deadlocks.AddRange(rows.Where(r => r.At > w.Now.AddHours(-1)).Select(r => r.Row));

            var (outcomes, resolutions) = (h.Deliverer.Outcomes.Count, h.Resolutions.Count);
            await engine.EvaluateServerAsync(new AlertServerSnapshot("seq", "seq", true, null, null, false, w.Suppressed, w.Now));

            var got = new List<string>();
            foreach (var clear in h.Resolutions.Skip(resolutions))
            {
                history.Clears.Add(w.Now);
                if (!clear.ReachedNobody)
                {
                    got.Add(clear.NotRechecked ? "expired" : "clear");
                }
            }

            foreach (var o in h.Deliverer.Outcomes.Skip(outcomes).Where(o => o.Hold is null))
            {
                var result = o.Muted ? "muted" : w.Failing ? "failed" : "told";
                got.Add($"{result} {(o.Severity == AlertSeverityLevel.Critical ? 2 : 1)}");
                /* A row after the clear of the same pass, as in the stores. */
                history.Fires.Add(new SequenceAlertRow(
                    w.Now.AddMilliseconds(1), Sent: result == "told", Failed: result == "failed", Muted: result == "muted",
                    Value: o.NumericCurrentValue ?? 0, ContextJson: AlertContextSerializer.Serialize(o.Context!)));
            }

            if (!w.Suppressed && owed is not null)
            {
                model.OwedClearSent();
            }

            var expected = model.Check(w);
            if (w.Suppressed)
            {
                /* The clear waits for the end of the silence. */
                owed = expected is "clear" or "expired" ? owed ?? (w.Now, expected) : owed;
                expected = null;
            }
            else if (owed is { } ended)
            {
                expected = expected is null ? ended.What : $"{ended.What}+{expected}";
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

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheEngineAgreesWithTheRules_OverLongSequences(bool lite)
    {
        var differences = new List<string>();
        for (var seed = FirstSeed; seed < FirstSeed + Sequences && differences.Count < 8; seed++)
        {
            var steps = Generate(seed);
            var cooldown = seed % 2 == 0 ? 5 : 30;
            if (await RunAsync(steps, cooldown, lite) is not null)
            {
                differences.Add($"seed {seed}, {await ShrinkAsync(steps, cooldown, lite)}");
            }
        }

        Assert.True(differences.Count == 0, string.Join("\n", differences));
    }

    private static List<Step> Parse(string steps) =>
        steps.Split(' ').Select(s => s.Split(':')).Select(p => new Step(p[0], p.Length > 1 ? int.Parse(p[1]) : 0)).ToList();

    [Theory]
    [InlineData("deadlock:1 pass:31 restart deadlock:20", false)]
    [InlineData("deadlock:1 pass:31 restart deadlock:20", true)]
    [InlineData("deadlock:1 pass:31 sendfails deadlock:20 restart sendfails pass:1", false)]
    public async Task ARiseToCriticalAfterARestart_IsTold_WhenTheFirstPageIsOlderThanTheCooldown(string steps, bool lite) =>
        Assert.Null(await RunAsync(Parse(steps), 5, lite));

    [Fact]
    public async Task ALowerLimitWhileTheClearWaits_DoesNotTellTheOldDeadlocksAgain() =>
        Assert.Null(await RunAsync(Parse("limit:2 deadlock:1 pass:31 deadlock:1 collector pass:31 limit:1 pass:1"), 5, lite: false));
}
