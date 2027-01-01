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
/// Runs long fixed-seed event sequences through the Persistent version store check of the real <see cref="AlertEngine"/> and
/// through a small model of its rule in docs/alerts.md. A difference fails with the shortest sequence that still shows it.
/// </summary>
public sealed class AlertSequenceVersionStoreTests
{
    private const int FirstSeed = 3101;
    private const int Sequences = 300;
    private const int Steps = 120;
    private const int Unread = 8;
    private const int Gone = 9;

    /// <summary>The random sequences move these databases. The others are for more databases than the alert card lists.</summary>
    private const int Moving = 2;

    /* Level 0 is healthy. The levels of "ledger" are on both sides of the 1 GB floor. */
    private static readonly (string Name, double DataMb)[] s_databases =
        [("shop", 10_240), ("ledger", 2048), ("other1", 10_240), ("other2", 10_240), ("other3", 10_240), ("other4", 10_240), ("other5", 10_240)];
    private static readonly double[] s_percents = [5, 45, 48, 52.4, 57.2, 70];

    /* Percent, then GB floor. A floor of 0 is off. */
    private static readonly (int Percent, int FloorGb)[] s_limits = [(40, 1), (40, 0), (50, 1), (60, 1), (40, 6)];

    private readonly record struct Level(double Percent, double Gb);

    private sealed class World
    {
        public DateTime Now;
        public bool Failing, Muted, Suppressed;
        public (int Percent, int FloorGb) Limits = s_limits[0];
        public readonly int[] Levels = new int[s_databases.Length];

        /// <summary>The rows of the newest collection, and when it ran.</summary>
        public Dictionary<int, Level> Rows = [];
        public DateTime Sampled;

        /// <summary>The runs that this process knows: the newest one, and the newest one that read each database.</summary>
        public DateTime? NewestRun;
        public readonly DateTime?[] ReadAt = new DateTime?[s_databases.Length];
        public string SendResult => Muted ? "muted" : Failing ? "failed" : "told";

        public void Collect(bool empty)
        {
            Rows = [];
            NewestRun = Sampled = Now;
            for (var d = 0; d < Levels.Length; d++)
            {
                if (!empty && Levels[d] == Unread)
                {
                    continue;
                }

                ReadAt[d] = Now;
                if (!empty && Levels[d] != Gone)
                {
                    Rows[d] = new Level(s_percents[Levels[d]], s_percents[Levels[d]] * s_databases[d].DataMb / 100 / 1024);
                }
            }
        }

        public bool Over(Level level) => level.Percent >= Limits.Percent && level.Gb >= Limits.FloorGb;
    }

    /// <summary>
    /// One alert a server. A database that is new, or 5 points worse than it was last told, sends a message after the cooldown. The
    /// alert ends when each of its databases was read below the limit, or after the wait for those that no run reads.
    /// </summary>
    private sealed class Model(TimeSpan cooldown, TimeSpan wait, AlertNotificationMode mode)
    {
        private Dictionary<int, double> _told = [];
        /* The databases of the open alert. One from before a restart has no size to judge by a new limit. */
        private Dictionary<int, (DateTime Seen, DateTime? Absent, Level? Row)> _databases = [];
        private bool _open, _reached, _restarted;
        private DateTime _nextUtc, _lastFailure;
        private int _failures;
        private (DateTime At, Dictionary<int, Level> Databases, List<int> All)? _row;    /* the newest alert row of the open alert */

        public string? Check(World w, bool historyFails)
        {
            var low = w.Rows.Where(r => w.Over(r.Value)).ToDictionary();
            if (_restarted && historyFails)
            {
                /* A failed history read decides nothing while no database is over. Otherwise the alert starts anew. */
                if (low.Count == 0)
                {
                    return null;
                }

                (_restarted, _told, _databases) = (false, [], []);
            }
            else if (_restarted)
            {
                Resume(low);
            }

            /* A database without a row stays while no run read it. One that a run read, and that has no row, is below the limit. */
            _databases = _databases
                .Where(d => !w.Rows.ContainsKey(d.Key) && !(w.ReadAt[d.Key] > d.Value.Seen) && (d.Value.Row is not { } row || w.Over(row)))
                .Select(d => KeyValuePair.Create(d.Key, d.Value with { Absent = d.Value.Absent ?? w.Now }))
                .Concat(low.Select(l => KeyValuePair.Create(l.Key, (w.Sampled, (DateTime?)null, (Level?)l.Value))))
                .ToDictionary();
            _told = _told.Where(t => _databases.ContainsKey(t.Key)).ToDictionary();
            if (low.Count == 0)
            {
                if (!_open || _databases.Values.Any(d => w.Now - d.Absent < wait))
                {
                    return null;
                }

                var clears = _reached;
                var unread = _databases.Count > 0;
                /* Not documented: an alert that was only muted and ended in a silence leaves its row open. */
                _row = _reached || !w.Suppressed ? null : _row;
                (_open, _reached, _told, _databases) = (false, false, [], []);
                return !clears ? null : unread ? "clear, not read" : "clear";
            }

            _open = true;
            foreach (var (database, level) in low.Where(l => _told.TryGetValue(l.Key, out var told) && double.IsNaN(told)))
            {
                _told[database] = level.Percent;
            }

            if (w.Suppressed || w.Now < _nextUtc
                || !low.Any(d => !_told.TryGetValue(d.Key, out var told) || d.Value.Percent >= told + 5))
            {
                return null;
            }

            if (w.SendResult == "failed")
            {
                /* A send that reaches nobody is tried again after 1, 2, 4 ... minutes, never later than the cooldown. */
                _failures = w.Now - _lastFailure > 2 * cooldown ? 1 : _failures + 1;
                _lastFailure = w.Now;
                var retry = TimeSpan.FromMinutes(Math.Pow(2, Math.Min(_failures - 1, 10)));
                _nextUtc = w.Now + (retry < cooldown ? retry : cooldown);
                return "failed";
            }

            (_failures, _nextUtc) = (0, w.Now + cooldown);
            _reached |= w.SendResult == "told";
            foreach (var (database, level) in low)
            {
                _told[database] = level.Percent;
            }

            _row = (w.Now, mode == AlertNotificationMode.PerEvent ? [] : low, _databases.Keys.Where(_told.ContainsKey).ToList());
            return w.SendResult;
        }

        public void Restart() => (_restarted, _failures, _nextUtc) = (true, 0, default);

        /* Not documented: after a restart the newest alert row is all that is known. It names every
           database that a message told, with whole percents for those that its card lists. The others (all of them in Per-event mode)
           count as told at the first level that is read. The cooldown goes on when it names every database that is over now. */
        private void Resume(Dictionary<int, Level> low)
        {
            (_restarted, _open, _told, _databases) = (false, _row is not null, [], []);
            if (_row is not { } row)
            {
                return;
            }

            _databases = row.All.ToDictionary(d => d, _ => (row.At, (DateTime?)null, (Level?)null));
            _told = row.All.ToDictionary(d => d, _ => double.NaN);
            foreach (var (database, level) in row.Databases)
            {
                var shown = Math.Round(level.Percent);
                _told[database] = low.TryGetValue(database, out var now) && Math.Abs(shown - now.Percent) <= 0.5 ? now.Percent : shown;
            }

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
            steps.Add(random.Next(20) switch
            {
                < 7 => new Step("database", (random.Next(Moving) * 10) + Pick(0, 0, 1, 2, 3, 4, 5, Unread, Unread, Gone)),
                7 => new Step("healthy"),
                < 11 => new Step("pass", Pick(1, 1, 2, 4, 6, 29, 31, 120)),
                11 => new Step("norun", Pick(1, 4, 31, 120)),
                12 => new Step(random.Next(2) == 0 ? "norows" : "readfails"),
                < 15 => new Step("sendfails"),
                15 => new Step("mute"),
                16 => new Step("suppress"),
                17 => new Step("limit", random.Next(s_limits.Length)),
                _ => new Step("restart", Pick(0, 0, 1, 1, 2, 3)),
            });
        }

        return steps;
    }

    /// <summary>Runs both and returns the first difference, or null. A restart comes with no run yet (0), with a run (1), with a
    /// failed read (2) or with a failed read of the alert history (3).</summary>
    private static async Task<string?> RunAsync(IReadOnlyList<Step> steps, int cooldownMinutes, AlertNotificationMode mode)
    {
        var h = new Harness();
        var w = new World { Now = h.Now };
        var intervalMinutes = cooldownMinutes == 5 ? 5 : 60;
        h.Settings.PvsEnabled = true;
        h.Settings.CooldownMinutes = cooldownMinutes;
        h.IsMuted = _ => w.Muted;
        h.Deliverer.Report = o => w.Failing && !o.Muted && o.Hold is null ? Failed : null;
        h.Adapter.CollectorReadsOf = c => new CollectorReads(c, w.NewestRun, intervalMinutes,
            w.NewestRun is null ? null : Enumerable.Range(0, s_databases.Length).ToDictionary(d => s_databases[d].Name, d => w.ReadAt[d]));

        /* The rows of the alert history: a muted alert has one, an alert that reached nobody has none here. */
        var fires = new List<(DateTime At, bool Muted, AlertOutcome Outcome, AlertContext Context)>();
        var clears = new List<DateTime>();
        var historyFails = false;
        h.OpenFireReader = (q, _) => historyFails
            ? Task.FromException<AlertHistoryStanding>(new TimeoutException("the history read timed out"))
            : Task.FromResult(new AlertHistoryStanding(
                fires.Where(f => f.At < q.UntilUtc && (!f.Muted || (q.CountMuted && !q.OnlyReached))).Reverse()
                    .Select(f => new AlertHistoryFire(f.At, f.Outcome.NumericCurrentValue ?? 0, AlertContextSerializer.Serialize(f.Context))).ToList(),
                clears.Where(c => c < q.UntilUtc).Reverse().Select(c => new AlertHistoryClear(c, null, null)).ToList()));

        var model = new Model(TimeSpan.FromMinutes(cooldownMinutes), TimeSpan.FromMinutes(Math.Max(30, 2 * intervalMinutes)), mode);
        var engine = h.Build();
        w.Collect(empty: false);
        (string Clear, DateTime Ended)? owed = null;
        for (var i = 0; i < steps.Count; i++)
        {
            var (what, arg) = steps[i];
            switch (what)
            {
                case "sendfails": w.Failing = !w.Failing; continue;
                case "mute": w.Muted = !w.Muted; continue;
                case "suppress": w.Suppressed = !w.Suppressed; continue;
                case "limit":
                    w.Limits = s_limits[arg];
                    (h.Settings.PvsThresholdPercent, h.Settings.PvsFloorGb) = w.Limits;
                    continue;
                case "others": Array.Fill(w.Levels, arg, Moving, w.Levels.Length - Moving); continue;
                case "database": w.Levels[arg / 10] = arg % 10; break;
                case "healthy": Array.Clear(w.Levels); break;
                case "restart":
                    h.Now = w.Now = w.Now.AddSeconds(1);
                    engine = h.Build();
                    model.Restart();
                    w.NewestRun = null;
                    Array.Clear(w.ReadAt);
                    break;
            }

            if (what != "restart")
            {
                h.Now = w.Now = w.Now.AddMinutes(what is "pass" or "norun" ? arg : 1);
            }

            var readFails = what == "readfails" || (what == "restart" && arg == 2);
            historyFails = what == "restart" && arg == 3;
            if (what != "norun" && !readFails && !(what == "restart" && arg == 0))
            {
                w.Collect(empty: what == "norows");
            }

            h.Adapter.PvsDatabases.Clear();
            h.Adapter.PvsDatabases.AddRange(w.Rows.Select(r => new PvsPressureInfo
            {
                DatabaseName = s_databases[r.Key].Name, DatabaseDataSizeMb = s_databases[r.Key].DataMb,
                PvsSizeMb = r.Value.Gb * 1024, NewestSampleUtc = w.Sampled,
            }));
            if (readFails)
            {
                /* A row that cannot be read ends the check in its error path, as a failed read does. */
                h.Adapter.PvsDatabases.Add(null!);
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
                got.Add(result);
                if (result != "failed")
                {
                    /* A row after the clear of the same pass, as in the stores. Per-event mode writes one a message. */
                    var contexts = PerEventNotification.Splits(mode, o.Context)
                        ? PerEventNotification.Split(o.Context, AlertDefaults.PerEventMax).ConvertAll(m => m.Context)
                        : [o.Context!];
                    fires.AddRange(contexts.Select(c => (w.Now.AddMilliseconds(1), o.Muted, o, c)));
                }
            }

            var expected = readFails ? null : model.Check(w, historyFails);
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

    /* 8 is a run that did not read the database. restart:0 has no run yet, and restart:2 fails its first read.
       "others" sets five more databases, which is as many as the card lists. */
    [Theory]
    [InlineData("database:3 restart:2 healthy")]
    [InlineData("database:3 suppress restart:2 healthy suppress pass:1 pass:1")]
    [InlineData("database:3 restart:2 norows pass:1")]
    [InlineData("database:3 readfails healthy restart:3 pass:1")]
    [InlineData("database:3 database:8 restart:0 pass:1 pass:120 pass:120")]
    [InlineData("others:5 database:1 others:0 database:8 restart:1 pass:1 pass:31")]
    [InlineData("others:5 database:1 others:0 database:8 restart:1 database:1 pass:6 healthy")]
    [InlineData("database:3 database:8 pass:6 database:13 restart:1 database:18 database:3 pass:6")]
    public async Task AnAlertThatEndsOverARestart_ClearsOnce(string steps) => Assert.Null(await RunInBothModesAsync(steps));

    [Theory]
    [InlineData("database:3 database:13 database:18 database:0 pass:6 database:3")]
    [InlineData("database:3 suppress healthy restart:2 database:3 suppress pass:6")]
    [InlineData("database:3 suppress healthy suppress restart:2 database:3 pass:6")]
    [InlineData("others:1 pass:1 restart:2 database:1 pass:6")]
    /* The second database goes over inside the cooldown and is not read by the next run, so the next message does not name it. */
    [InlineData("database:3 database:13 database:18 pass:6 database:5 restart:1 database:13 pass:6")]
    public async Task ADatabaseThatIsNotInTheAlert_IsTold(string steps) => Assert.Null(await RunInBothModesAsync(steps));
}
