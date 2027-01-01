using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;
using Xunit;
using Harness = Darling.Tests.AlertEngineTests.Harness;

namespace Darling.Tests;

/// <summary>
/// Runs long fixed-seed event sequences through the Volume free space check of the real <see cref="AlertEngine"/> and through a
/// small model of its rule in docs/alerts.md. A difference fails with the shortest sequence that still shows it.
/// </summary>
public sealed class AlertSequenceVolumeSpaceTests
{
    private const int FirstSeed = 2101;
    private const int Sequences = 300;
    private const int Steps = 120;
    private const int Gone = 9;

    /* The levels of D: are far apart, E: is small enough to reach the GB limits first, with two levels less than a point apart
       on both sides of the 2 GB limit, and F: has two levels a half point apart on both sides of the 3% limit. Level 0 is healthy. */
    private static readonly (string Mount, double TotalGb, double[] Percents)[] s_volumes =
    [
        ("D:\\", 100, [50, 8, 6, 2, 1]),
        ("E:\\", 45, [50, 11, 5, 4.2, 2]),
        ("F:\\", 1000, [50, 8, 3.4, 2.9, 1]),
    ];

    /* Warning percent and GB, then Critical percent and GB. 0 is off. */
    private static readonly (int Percent, int Gb, int CriticalPercent, int CriticalGb)[] s_limits =
        [(10, 5, 3, 2), (0, 5, 3, 2), (10, 0, 3, 0), (10, 5, 0, 2), (15, 5, 9, 2), (0, 0, 3, 2)];

    private readonly record struct Level(double Percent, double Gb);

    private sealed class World
    {
        public DateTime Now;
        public bool Failing, Muted, Suppressed, HistoryFails;
        public (int Percent, int Gb, int CriticalPercent, int CriticalGb) Limits = s_limits[0];
        public readonly int[] Levels = new int[s_volumes.Length];
        public readonly HashSet<int> Excluded = [];
        public string SendResult => Muted ? "muted" : Failing ? "failed" : "told";

        /// <summary>The volumes that the newest reading holds.</summary>
        public Dictionary<int, Level> Rows() => Enumerable.Range(0, s_volumes.Length).Where(v => Levels[v] != Gone)
            .ToDictionary(v => v, v => new Level(s_volumes[v].Percents[Levels[v]], s_volumes[v].Percents[Levels[v]] * s_volumes[v].TotalGb / 100));
    }

    /// <summary>
    /// One alert a server. A volume that is new, a point worse, or newly Critical since it was last told sends a message, after
    /// the cooldown. The first Critical of an open alert does not wait. The alert ends when no volume that was read is low.
    /// </summary>
    private sealed class Model(TimeSpan cooldown, AlertNotificationMode mode)
    {
        private Dictionary<int, Level> _told = [];
        private bool _open, _reached, _restarted;
        private int _tier;                    /* 0 none, 1 Warning, 2 Critical */
        private DateTime _nextUtc, _lastFailure;
        private int _failures;
        /// <summary>An alert ended since the start, so the history is not asked any more whether an alert reached anyone.</summary>
        public bool Cleared { get; set; }

        private (DateTime At, int Tier, Dictionary<int, Level> Volumes, List<int> All)? _row;    /* the newest alert row of the open alert */

        private static readonly Level s_unknown = new(double.NaN, double.NaN);

        private static int Grade(World w, Level v) =>
            (w.Limits.CriticalPercent > 0 && v.Percent <= w.Limits.CriticalPercent) || (w.Limits.CriticalGb > 0 && v.Gb <= w.Limits.CriticalGb) ? 2 : 1;

        public string? Check(World w, Dictionary<int, Level> rows)
        {
            var low = rows.Where(r => !w.Excluded.Contains(r.Key)
                && ((w.Limits.Percent > 0 && r.Value.Percent < w.Limits.Percent) || (w.Limits.Gb > 0 && r.Value.Gb < w.Limits.Gb))).ToDictionary();
            if (_restarted && w.HistoryFails)
            {
                if (low.Count == 0)
                {
                    /* Nothing is known yet: the next check reads the history again. */
                    return null;
                }

                (_restarted, _tier, _told) = (false, 0, []);
            }
            else if (_restarted)
            {
                Resume(low, rows);
            }

            if (low.Count == 0)
            {
                /* When the history cannot say whether the alert reached anyone, it counts as reached. */
                _reached |= _open && w.HistoryFails && !Cleared;
                Cleared |= _open;
                /* The docs do not name a volume that is not read any more: it does not keep the alert open. */
                var clears = _open && _reached;
                var unread = _told.Keys.Any(v => !rows.ContainsKey(v));
                /* Not documented: an alert that was only muted and ended in a silence leaves its row open. */
                _row = _open && (_reached || !w.Suppressed) ? null : _row;
                (_open, _reached, _tier, _told) = (false, false, 0, []);
                return !clears ? null : unread ? "clear, not read" : "clear";
            }

            _open = true;
            _told = _told.Where(t => low.ContainsKey(t.Key) || !rows.ContainsKey(t.Key))
                .ToDictionary(t => t.Key, t => t.Value == s_unknown && low.TryGetValue(t.Key, out var read) ? read : t.Value);
            var tier = low.Values.Max(v => Grade(w, v));
            var rise = _tier > 0 && tier > _tier;
            /* A told level is graded with the limits of today, so a limit change alone is no news for a second volume. */
            var news = low.Any(v => !_told.TryGetValue(v.Key, out var told)
                || v.Value.Percent <= told.Percent - 1 || Grade(w, v.Value) > Grade(w, told));
            if (w.Suppressed || !(rise || news) || (w.Now < _nextUtc && !(rise && _failures == 0)))
            {
                return null;
            }

            if (w.SendResult == "failed")
            {
                /* A send that reaches nobody is tried again after 1, 2, 4 ... minutes, never later than the cooldown. */
                _failures = w.Now - _lastFailure > 2 * cooldown ? 1 : _failures + 1;
                _lastFailure = w.Now;
                var wait = TimeSpan.FromMinutes(Math.Pow(2, Math.Min(_failures - 1, 10)));
                _nextUtc = w.Now + (wait < cooldown ? wait : cooldown);
                return $"failed {tier}";
            }

            (_failures, _nextUtc) = (0, w.Now + cooldown);
            _reached |= w.SendResult == "told";
            _tier = Math.Max(_tier, tier);
            _told = low.Concat(_told.Where(t => !low.ContainsKey(t.Key))).ToDictionary();
            _row = (w.Now, tier, mode == AlertNotificationMode.PerEvent ? [] : low, _told.Keys.ToList());
            return $"{w.SendResult} {tier}";
        }

        public void Restart() => (_restarted, _failures, _nextUtc, Cleared) = (true, 0, default, false);

        /* Not documented: after a restart the newest alert row is all that is known. It names every volume of the alert, with
           whole percents and tenths of a GB for those that its card lists. The others (all of them in Per-event mode) count as
           told at the first level that is read. The cooldown goes on when it names every low volume. */
        private void Resume(Dictionary<int, Level> low, Dictionary<int, Level> rows)
        {
            (_restarted, _open, _tier, _told) = (false, _row is not null, 0, []);
            if (_row is not { } row)
            {
                return;
            }

            _told = row.All.ToDictionary(v => v, _ => s_unknown);
            foreach (var (volume, level) in row.Volumes)
            {
                var percent = Math.Round(level.Percent);
                var gb = Math.Round(level.Gb, 1, MidpointRounding.AwayFromZero);
                _told[volume] = low.TryGetValue(volume, out var now)
                    ? new Level(Math.Abs(percent - now.Percent) > 0.5 ? percent : now.Percent, Math.Abs(gb - now.Gb) > 0.05 ? gb : now.Gb)
                    : new Level(percent, gb);
            }

            _tier = _told.Keys.Any(v => low.ContainsKey(v) || !rows.ContainsKey(v)) ? row.Tier : 0;
            _nextUtc = low.Count > 0 && low.Keys.All(row.All.Contains) ? row.At + cooldown : default;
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
            steps.Add(random.Next(22) switch
            {
                < 7 => new Step("volume", (random.Next(s_volumes.Length) * 10) + Pick(0, 0, 1, 2, 3, 4, Gone)),
                7 => new Step("healthy"),
                < 12 => new Step("pass", Pick(1, 1, 2, 4, 6, 29, 31, 120)),
                12 => new Step(random.Next(2) == 0 ? "norows" : "readfails"),
                < 15 => new Step("sendfails"),
                15 => new Step("mute"),
                16 => new Step("suppress"),
                17 => new Step("limit", random.Next(s_limits.Length)),
                18 => new Step("exclude", random.Next(s_volumes.Length)),
                19 => new Step("restart", Pick(0, 0, 0, 1)),
                _ => new Step("historyfails"),
            });
        }

        return steps;
    }

    /// <summary>Runs both and returns the first difference, or null.</summary>
    private static async Task<string?> RunAsync(IReadOnlyList<Step> steps, int cooldownMinutes, AlertNotificationMode mode)
    {
        var h = new Harness();
        var w = new World { Now = h.Now };
        h.Settings.LowDiskEnabled = true;
        h.Settings.CooldownMinutes = cooldownMinutes;
        h.IsMuted = _ => w.Muted;
        h.Deliverer.Report = o => w.Failing && !o.Muted && o.Hold is null ? Failed : null;

        /* The rows of the alert history: a muted alert has one, an alert that reached nobody has none here. */
        var fires = new List<(DateTime At, bool Muted, AlertOutcome Outcome, AlertContext Context)>();
        var clears = new List<DateTime>();
        h.OpenFireReader = (q, _) => w.HistoryFails ? throw new InvalidOperationException("history is down") : Task.FromResult(new AlertHistoryStanding(
            fires.Where(f => f.At < q.UntilUtc && (!f.Muted || (q.CountMuted && !q.OnlyReached))).Reverse()
                .Select(f => new AlertHistoryFire(f.At, f.Outcome.NumericCurrentValue ?? 0, AlertContextSerializer.Serialize(f.Context))).ToList(),
            clears.Where(c => c < q.UntilUtc).Reverse().Select(c => new AlertHistoryClear(c, null, null)).ToList()));
        h.EscalationSeedReader = (q, _) =>
        {
            var last = fires.LastOrDefault(f => f.At >= q.SinceUtc && f.At < q.UntilUtc && (!f.Muted || q.CountMuted));
            return Task.FromResult(last == default || clears.Any(c => c >= last.At)
                ? null
                : (AlertSeverityLevel?)(last.Outcome.Severity ?? AlertSeverityLevel.Warning));
        };

        var model = new Model(TimeSpan.FromMinutes(cooldownMinutes), mode);
        var engine = h.Build();
        (string Clear, DateTime Ended)? owed = null;
        for (var i = 0; i < steps.Count; i++)
        {
            var (what, arg) = steps[i];
            switch (what)
            {
                case "sendfails": w.Failing = !w.Failing; continue;
                case "historyfails": w.HistoryFails = true; continue;    /* until the end of the next check */
                case "mute": w.Muted = !w.Muted; continue;
                case "suppress": w.Suppressed = !w.Suppressed; continue;
                case "limit":
                    w.Limits = s_limits[arg];
                    (h.Settings.LowDiskThresholdPercent, h.Settings.LowDiskThresholdGb) = (w.Limits.Percent, w.Limits.Gb);
                    (h.Settings.DiskCriticalFreePercent, h.Settings.DiskCriticalFreeGb) = (w.Limits.CriticalPercent, w.Limits.CriticalGb);
                    continue;
                case "exclude":
                    _ = w.Excluded.Remove(arg) || w.Excluded.Add(arg);
                    h.Settings.ExcludedVolumesList.Clear();
                    h.Settings.ExcludedVolumesList.AddRange(w.Excluded.Select(v => s_volumes[v].Mount));
                    continue;
                case "volume": w.Levels[arg / 10] = arg % 10; break;
                case "healthy": Array.Clear(w.Levels); break;
                case "restart":
                    h.Now = w.Now = w.Now.AddSeconds(1);
                    engine = h.Build();
                    model.Restart();
                    break;
            }

            if (what != "restart")
            {
                h.Now = w.Now = w.Now.AddMinutes(what == "pass" ? arg : 1);
            }

            var rows = what == "norows" ? [] : w.Rows();
            var readFails = what == "readfails" || (what == "restart" && arg == 1);
            h.Adapter.Volumes.Clear();
            h.Adapter.Volumes.AddRange(rows.Select(r => new VolumeFreeSpaceInfo
            {
                MountPoint = s_volumes[r.Key].Mount, TotalMb = s_volumes[r.Key].TotalGb * 1024, FreeMb = r.Value.Gb * 1024,
            }));
            if (readFails)
            {
                /* A row that cannot be read ends the check in its error path, as a failed read does. */
                h.Adapter.Volumes.Add(null!);
            }

            var (outcomes, resolutions) = (h.Deliverer.Outcomes.Count, h.Resolutions.Count);
            await engine.EvaluateServerAsync(Harness.Snapshot(suppressed: w.Suppressed));

            var got = new List<string>();
            foreach (var clear in h.Resolutions.Skip(resolutions))
            {
                clears.Add(w.Now);
                if (!clear.ReachedNobody)
                {
                    got.Add(clear.NotRechecked ? "clear, not read" : "clear");
                }
            }

            foreach (var o in h.Deliverer.Outcomes.Skip(outcomes).Where(o => o.Hold is null))
            {
                var result = o.Muted ? "muted" : w.Failing ? "failed" : "told";
                got.Add($"{result} {(o.Severity == AlertSeverityLevel.Critical ? 2 : 1)}");
                if (result != "failed")
                {
                    /* A row after the clear of the same pass, as in the stores. Per-event mode writes one a message. */
                    var contexts = PerEventNotification.Splits(mode, o.Context)
                        ? PerEventNotification.Split(o.Context, AlertDefaults.PerEventMax).ConvertAll(m => m.Context)
                        : [o.Context!];
                    fires.AddRange(contexts.Select(c => (w.Now.AddMilliseconds(1), o.Muted, o, c)));
                }
            }

            model.Cleared |= owed is not null && !w.Suppressed;
            var expected = readFails ? null : model.Check(w, rows);
            w.HistoryFails = false;
            if (w.Suppressed)
            {
                /* The clear waits for the end of the silence. */
                owed = expected?.StartsWith("clear", StringComparison.Ordinal) == true ? owed ?? (expected, w.Now) : owed;
                expected = null;
            }
            else if (owed is { } held)
            {
                expected = expected is null ? held.Clear : $"{held.Clear}+{expected}";
                owed = null;
                var endedAt = $"ended at {held.Ended:yyyy-MM-dd HH:mm} UTC";
                if (!h.Resolutions.Skip(resolutions).Any(r => r.Message.Contains(endedAt, StringComparison.Ordinal)))
                {
                    return $"step {i} ({steps[i]}): no clear says {endedAt}";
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

    private static async Task<string?> RunInBothModesAsync(string steps) =>
        await RunAsync(Parse(steps), 5, AlertNotificationMode.Summary) ?? await RunAsync(Parse(steps), 5, AlertNotificationMode.PerEvent);

    private static async Task<string> ShrinkAsync(List<Step> steps, int cooldown, AlertNotificationMode mode)
    {
        for (var size = steps.Count / 2; size > 0;)
        {
            var cut = false;
            for (var at = 0; at + size <= steps.Count; at++)
            {
                var shorter = steps.Take(at).Concat(steps.Skip(at + size)).ToList();
                if (await RunAsync(shorter, cooldown, mode) is not null)
                {
                    (steps, cut) = (shorter, true);
                    at--;
                }
            }

            size = cut ? Math.Min(size, steps.Count) : size / 2;
        }

        return $"cooldown {cooldown}: {string.Join(' ', steps)} => {await RunAsync(steps, cooldown, mode)}";
    }

    [Theory]
    [InlineData(AlertNotificationMode.Summary)]
    [InlineData(AlertNotificationMode.PerEvent)]
    public async Task TheEngineAgreesWithTheRules_OverLongSequences(AlertNotificationMode mode)
    {
        var differences = new List<string>();
        for (var seed = FirstSeed; seed < FirstSeed + Sequences && differences.Count < 12; seed++)
        {
            var steps = Generate(seed);
            var cooldown = seed % 2 == 0 ? 5 : 30;
            if (await RunAsync(steps, cooldown, mode) is not null)
            {
                differences.Add($"seed {seed}, {await ShrinkAsync(steps, cooldown, mode)}");
            }
        }

        Assert.True(differences.Count == 0, string.Join("\n", differences));
    }

    private static List<Step> Parse(string steps) =>
        steps.Split(' ').Select(s => s.Split(':')).Select(p => new Step(p[0], p.Length > 1 ? int.Parse(p[1]) : 0)).ToList();

    [Theory]
    [InlineData("volume:1 restart:1 healthy")]
    [InlineData("volume:1 suppress restart:1 healthy suppress pass:1 pass:1")]
    [InlineData("volume:1 restart:1 norows pass:1")]
    [InlineData("volume:1 pass:6 volume:11 volume:9 restart:0 volume:10 pass:1")]
    public async Task AnAlertThatEndsOverARestart_ClearsOnce(string steps) => Assert.Null(await RunInBothModesAsync(steps));

    [Theory]
    [InlineData("volume:1 suppress healthy restart:1 volume:1 suppress pass:6")]
    [InlineData("volume:1 suppress healthy suppress restart:1 volume:1 pass:6")]
    public async Task AnAlertThatEndedWhileTheServerWasSilenced_DoesNotSwallowTheNextOneAfterARestart(string steps) =>
        Assert.Null(await RunInBothModesAsync(steps));

    /* E: is told at 5% of 45 GB, which is 2.25 GB, and is at 1.89 GB at the first check after the restart. */
    [Fact]
    public async Task AVolumeThatTurnsCriticalByGbOverARestart_IsTold() =>
        Assert.Null(await RunAsync(Parse("volume:23 pass:6 volume:12 pass:6 restart:1 volume:13 pass:6"), 5, AlertNotificationMode.Summary));

    /* 4.6% of 42 GB is 1.93 GB, which is Critical. The heading's 5% would be 2.10 GB, which is not. */
    [Fact]
    public async Task AVolumeToldAsCriticalByGb_IsNotToldAgainAfterARestart() =>
        Assert.Empty(await ToldAfterARestartAsync([Volume("E:\\", 42, 1.93)], [Volume("E:\\", 42, 1.85)]));

    /* 5.4% and 4.6% of 40 GB are both within the rounding of the heading's 5%, on both sides of the 2 GB limit. */
    [Fact]
    public async Task ASecondVolumeThatTurnsCriticalByGbWithinTheSamePercentOverARestart_IsTold()
    {
        var told = Assert.Single(await ToldAfterARestartAsync(
            [Volume("D:\\", 100, 1), Volume("E:\\", 40, 2.16)], [Volume("D:\\", 100, 1), Volume("E:\\", 40, 1.84)]));
        Assert.Equal(AlertSeverityLevel.Critical, told.Severity);

        /* The card lists five volumes. A sixth is new after a full card, unless the alert before the restart held it too. */
        VolumeFreeSpaceInfo[] six = [.. "DEFGHI".Select(d => Volume($"{d}:\\", 100, 1))];
        Assert.Single(await ToldAfterARestartAsync(six[..5], six));
        Assert.Empty(await ToldAfterARestartAsync(six, six));
    }

    private static VolumeFreeSpaceInfo Volume(string mount, double totalGb, double freeGb) =>
        new() { MountPoint = mount, TotalMb = totalGb * 1024, FreeMb = freeGb * 1024 };

    /// <summary>Alerts on <paramref name="before"/>, restarts, and returns what the check after the cooldown sends for
    /// <paramref name="after"/>.</summary>
    private static async Task<List<AlertOutcome>> ToldAfterARestartAsync(VolumeFreeSpaceInfo[] before, VolumeFreeSpaceInfo[] after)
    {
        var h = new Harness();
        h.Settings.LowDiskEnabled = true;
        h.Settings.CooldownMinutes = 5;
        (h.Settings.LowDiskThresholdPercent, h.Settings.LowDiskThresholdGb) = (10, 5);
        (h.Settings.DiskCriticalFreePercent, h.Settings.DiskCriticalFreeGb) = (3, 2);
        h.Adapter.Volumes.AddRange(before);
        await h.Build().EvaluateServerAsync(Harness.Snapshot());

        var first = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(AlertSeverityLevel.Critical, first.Severity);
        var fire = new AlertHistoryFire(h.Now, first.NumericCurrentValue ?? 0, AlertContextSerializer.Serialize(first.Context!));
        h.OpenFireReader = (_, _) => Task.FromResult(new AlertHistoryStanding([fire], []));
        h.EscalationSeedReader = (_, _) => Task.FromResult(first.Severity);

        h.Now = h.Now.AddMinutes(6);
        h.Adapter.Volumes.Clear();
        h.Adapter.Volumes.AddRange(after);
        await h.Build().EvaluateServerAsync(Harness.Snapshot());
        return h.Deliverer.Outcomes.Skip(1).ToList();
    }

    [Fact]
    public async Task AnAlertThatEndsOverARestart_ClearsAfterAFailedHistoryRead() =>
        Assert.Null(await RunInBothModesAsync("volume:1 restart:1 historyfails healthy pass:1 pass:1"));

    /* E: at 4.2% is under 2 GB while D: at 2% or F: at 3.4% has the lowest percent. */
    [Theory]
    [InlineData("volume:22 volume:13")]
    [InlineData("volume:3 pass:6 volume:22 pass:6 volume:23 pass:6")]
    public async Task AVolumeThatTurnsCritical_IsTold_WhateverTheOtherVolumesAre(string steps) =>
        Assert.Null(await RunInBothModesAsync(steps));
}
