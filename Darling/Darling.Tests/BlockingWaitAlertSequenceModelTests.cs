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
/// Runs fixed-seed event sequences through the real <see cref="AlertEngine"/> and through a model of the Blocking wait time rules in
/// docs/alerts.md. A difference fails with the shortest sequence that still shows it.
/// </summary>
public sealed class BlockingWaitAlertSequenceModelTests
{
    private const int FirstSeed = 1701;
    private const int Sequences = 300;
    private const int Steps = 120;

    /* Three cycles of 5 minutes are more than the floor of 10 minutes that a snapshot counts as current. */
    private const int Cadence = 5;

    private sealed record Snapshot(DateTime At, int WaitSeconds);

    private sealed class World
    {
        public DateTime Now, LastRun;
        public bool Failing, Muted, Suppressed, SwitchedOff;
        public int Limit = 60;
        public string SendResult => Muted ? "muted" : Failing ? "failed" : "told";
    }

    /// <summary>3 snapshots in a row over the limit open the alert, or one at 3 times the limit. One under it, or a later run, ends it.</summary>
    private sealed class Model(TimeSpan cooldown, bool lite)
    {
        private int _streak, _failures;
        private bool _open, _told, _announced;
        private DateTime _judged, _next, _lastFailure;

        /// <summary>What is due for this check: a send result, "clear", "unread" for an end that no run confirmed, or null.</summary>
        public string? Check(World w, Snapshot? newest)
        {
            /* An alert that is switched off, a failed read and a server without a snapshot decide nothing. */
            if (w.SwitchedOff || w.Limit == 0 || newest is not { } s)
            {
                return null;
            }

            var over = s.WaitSeconds >= w.Limit;
            var staleAt = s.At.AddMinutes(3 * Cadence);
            var stale = w.Now > staleAt;
            /* A changed limit judges the next snapshot, not the one that was judged already. */
            var isNew = !stale && s.At != _judged;
            if (isNew)
            {
                /* A gap of more than one and a half cycles is a quiet collection, also when no run filled it. */
                var adjacent = s.At - _judged <= TimeSpan.FromMinutes(1.5 * Cadence);
                _streak = !over ? 0 : adjacent ? _streak + 1 : 1;
                _open |= _streak >= 3 || s.WaitSeconds >= 3 * w.Limit;
                _judged = s.At;
            }

            var runAfter = w.LastRun > s.At;
            var ended = stale ? !over || runAfter || w.Now - staleAt >= TimeSpan.FromMinutes(30) : isNew && !over;
            _streak = stale ? 0 : _streak;
            if (_open && ended)
            {
                var told = _told;
                (_open, _told, _announced, _streak) = (false, false, false, 0);
                return !told ? null : over && !runAfter ? "unread" : "clear";
            }

            /* A later run found no blocking: an alert that was sent is not repeated. One that failed is still tried again. */
            if (_announced && runAfter)
            {
                return null;
            }

            /* The cooldown belongs to the server and the alert, so an alert that opens again soon waits for it too. */
            if (!_open || !over || stale || w.Suppressed || w.Now < _next)
            {
                return null;
            }

            Sent(w.Now, w.SendResult == "failed");
            /* Lite shows a toast beside a failed send. */
            _announced |= w.SendResult != "failed";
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
        public void Restart(DateTime now) => (_failures, _next, _announced) = (0, _told ? now + cooldown : default, _told);
    }

    private readonly record struct Step(string Do, int Arg = 0)
    {
        public override string ToString() => $"{Do}:{Arg}";
    }

    private static List<Step> Generate(int seed)
    {
        var random = new Random(seed);
        int Pick(params int[] values) => values[random.Next(values.Length)];
        /* Runs, so that the 3 snapshots are reached often. */
        IEnumerable<Step> Snapshots() =>
            Enumerable.Repeat(new Step("snap", Pick(30, 59, 60, 90, 90, 120, 180, 360)), Pick(1, 2, 3, 3, 4));
        Step Quiet() => new("quiet", Pick(5, 5, 10, 15, 20, 60));
        Step NoRun() => new("norun", Pick(1, 1, 2, 4, 5, 15, 31, 61, 120));

        var steps = new List<Step>();
        while (steps.Count < Steps)
        {
            switch (random.Next(22))
            {
                case < 8: steps.AddRange(Snapshots()); break;
                case < 10: steps.Add(Quiet()); break;
                case < 13: steps.Add(NoRun()); break;
                case 13: steps.Add(new Step(random.Next(2) == 0 ? "nosnapshot" : "readfails")); break;
                case < 16: steps.Add(new Step("sendfails")); break;
                case 16: steps.Add(new Step("mute")); break;
                case 17: steps.Add(new Step("suppress")); break;
                case 18: steps.Add(new Step("limit", Pick(60, 120))); break;
                case 19:
                    /* Off for a few steps, by its switch or by the limit 0. */
                    var bySwitch = random.Next(2) == 0;
                    steps.Add(bySwitch ? new Step("switch") : new Step("limit", 0));
                    steps.AddRange(random.Next(3) switch { 0 => Snapshots(), 1 => [Quiet()], _ => [NoRun()] });
                    steps.Add(bySwitch ? new Step("switch") : new Step("limit", Pick(60, 60, 120)));
                    break;
                default: steps.Add(new Step("restart")); break;
            }
        }

        return steps;
    }

    /// <summary>Runs both and returns the first difference, or null.</summary>
    private static async Task<string?> RunAsync(IReadOnlyList<Step> steps, int cooldownMinutes, bool lite)
    {
        var h = new Harness();
        var w = new World { Now = h.Now, LastRun = h.Now };
        h.Settings.CooldownMinutes = cooldownMinutes;
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = w.Limit;
        h.IsMuted = _ => w.Muted;
        h.Deliverer.Report = o => w.Failing && !o.Muted && o.Hold is null ? Failed with { ReachedSomebody = lite } : null;
        h.Adapter.CollectorReadsOf = c => new CollectorReads(c, w.LastRun, Cadence);
        var history = new SequenceAlertHistory(lite);
        h.OpenFireReader = (q, _) => Task.FromResult(history.Answer(q));

        var model = new Model(TimeSpan.FromMinutes(cooldownMinutes), lite);
        var engine = h.Build();
        Snapshot? newest = null;
        (DateTime At, string Kind)? owed = null;

        for (var i = 0; i < steps.Count; i++)
        {
            var (what, arg) = steps[i];
            switch (what)
            {
                case "sendfails": w.Failing = !w.Failing; continue;
                case "mute": w.Muted = !w.Muted; continue;
                case "suppress": w.Suppressed = !w.Suppressed; continue;
                case "limit": w.Limit = h.Settings.BlockingWaitSecondsThreshold = arg; continue;
                case "switch":
                    w.SwitchedOff = !w.SwitchedOff;
                    h.Settings.BlockingEnabled = !w.SwitchedOff;
                    continue;
                case "restart":
                    h.Now = w.Now = w.Now.AddSeconds(1);
                    engine = h.Build();
                    model.Restart(w.Now);
                    /* The first check after the start loads the saved state, so it is part of the restart. */
                    break;
                default:
                    h.Now = w.Now = w.Now.AddMinutes(what switch { "snap" => Cadence, "quiet" or "norun" => arg, _ => 1 });
                    break;
            }

            /* A run stores a snapshot only while something is blocked. */
            w.LastRun = what is "snap" or "quiet" ? w.Now : w.LastRun;
            newest = what == "snap" ? new Snapshot(w.Now, arg) : newest;
            var seen = what is "nosnapshot" or "readfails" ? null : newest;
            h.Adapter.DuringBlockingWaitRead = what == "readfails" ? () => throw new InvalidOperationException("snapshot read failed") : null;
            h.Adapter.BlockingWait = seen is null
                ? null
                : new CurrentBlockingWaitResult(
                    seen.At, seen.WaitSeconds * 1000L, 2,
                    w.Now - seen.At <= CurrentBlockingWaitResult.MaxSnapshotAge(Cadence), Cadence);

            var (outcomes, resolutions) = (h.Deliverer.Outcomes.Count, h.Resolutions.Count);
            await engine.EvaluateServerAsync(Harness.Snapshot(suppressed: w.Suppressed));

            var got = new List<string>();
            foreach (var clear in h.Resolutions.Skip(resolutions))
            {
                history.Clears.Add(w.Now);
                if (!clear.ReachedNobody)
                {
                    got.Add(clear.NotRechecked ? "unread" : "clear");
                }
            }

            foreach (var o in h.Deliverer.Outcomes.Skip(outcomes).Where(o => o.Hold is null))
            {
                var result = o.Muted ? "muted" : w.Failing ? "failed" : "told";
                got.Add(result);
                /* A row after the clear of the same pass, as in the stores. */
                history.Fire(w.Now.AddMilliseconds(1), result, o.NumericCurrentValue ?? 0);
            }

            var expected = model.Check(w, seen);
            if (w.Suppressed)
            {
                /* The clear waits for the end of the silence. */
                owed = expected is not null ? owed ?? (w.Now, expected) : owed;
                expected = null;
            }
            else if (owed is { } ended)
            {
                expected = expected is null ? ended.Kind : $"{ended.Kind}+{expected}";
                owed = null;
                var stamp = $"{ended.At:yyyy-MM-dd HH:mm}";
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

    /// <summary>
    /// Azure SQL Database: a run that missed the blocked database does not restart the count of 3 snapshots, also when the process
    /// restarts after it. A run that read it and found no blocking does.
    /// </summary>
    [Theory]
    [InlineData(false, 1)]
    [InlineData(true, 0)]
    public async Task OnAzure_ARestartKeepsTheCount_UnlessTheBlockedDatabaseWasReadBetween(bool readBetween, int alerts)
    {
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = 60;
        DateTime? run = null, shop = null, before = null;
        h.Adapter.CollectorReadsOf = c => new CollectorReads(c, run, Cadence,
            run is null ? null : new Dictionary<string, DateTime?> { ["shop"] = shop, ["ledger"] = run },
            run is null ? null : new Dictionary<string, DateTime?> { ["shop"] = before, ["ledger"] = null });
        var engine = h.Build();

        async Task RunAsync(bool blocked, bool shopRead)
        {
            h.Now = h.Now.AddMinutes(Cadence);
            run = h.Now;
            (before, shop) = shopRead ? (shop, h.Now) : (before, shop);
            h.Adapter.BlockingWait = blocked
                ? new CurrentBlockingWaitResult(h.Now, 90_000, 2, true, Cadence) { BlockedDatabases = ["shop"] }
                : h.Adapter.BlockingWait;
            await engine.EvaluateServerAsync(Harness.Snapshot(isAzureSqlDb: true));
        }

        await RunAsync(blocked: true, shopRead: true);
        await RunAsync(blocked: true, shopRead: true);
        await RunAsync(blocked: false, shopRead: readBetween);

        /* A new process knows no read. Its first check comes before its first run, on a snapshot that is stale by then. */
        engine = h.Build();
        (run, shop, before) = (null, null, null);
        h.Now = h.Now.AddMinutes(11);
        h.Adapter.BlockingWait = h.Adapter.BlockingWait! with { SnapshotIsFresh = false };
        await engine.EvaluateServerAsync(Harness.Snapshot(isAzureSqlDb: true));
        Assert.Empty(h.Deliverer.Outcomes);

        await RunAsync(blocked: true, shopRead: true);
        Assert.Equal(alerts, h.Deliverer.Outcomes.Count);
    }

    /// <summary>
    /// Azure SQL Database: the count and the blocked databases are saved one after the other. A process that ended between the two leaves the
    /// databases of the snapshot before. They do not hold the count over a run that read the database blocked last and found no blocking.
    /// </summary>
    [Fact]
    public async Task OnAzure_TheSavedDatabasesOfAnEarlierSnapshot_DoNotHoldTheCountAfterARestart()
    {
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = 60;
        DateTime? run = null;
        var newest = new Dictionary<string, DateTime?> { ["shop"] = null, ["ledger"] = null };
        var earlier = new Dictionary<string, DateTime?>(newest);
        h.Adapter.CollectorReadsOf = c => new CollectorReads(c, run, Cadence, newest, earlier);
        var engine = h.Build();

        async Task RunAsync(string? blocked, params string[] read)
        {
            h.Now = h.Now.AddMinutes(Cadence);
            run = h.Now;
            foreach (var database in read)
            {
                (earlier[database], newest[database]) = (newest[database], h.Now);
            }

            if (blocked is not null)
            {
                h.Adapter.BlockingWait = new CurrentBlockingWaitResult(h.Now, 90_000, 2, true, Cadence) { BlockedDatabases = [blocked] };
            }

            await engine.EvaluateServerAsync(Harness.Snapshot(isAzureSqlDb: true));
        }

        await RunAsync(blocked: "ledger", "shop", "ledger");
        var savedFirst = Assert.Single(h.StateStore.Occurrences, o => o.Value.ContainsKey("ledger"));
        await RunAsync(blocked: "shop", "shop", "ledger");
        h.StateStore.Occurrences[savedFirst.Key] = savedFirst.Value;

        engine = h.Build();
        (newest["shop"], newest["ledger"], earlier["shop"], earlier["ledger"]) = (null, null, null, null);
        await RunAsync(blocked: null, "shop");
        await RunAsync(blocked: "shop", "shop");
        Assert.Empty(h.Deliverer.Outcomes);
    }

    /// <summary>
    /// Azure SQL Database: a run that missed the blocked database does not end the alert, before or after a restart. The read of that
    /// database does, once. A new process knows no read from before its start.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task OnAzure_TheAlertEndsOnceTheBlockedDatabaseWasReadAgain_AlsoAfterARestart(bool lite)
    {
        var h = new Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = 60;
        var history = new SequenceAlertHistory(lite);
        h.OpenFireReader = (q, _) => Task.FromResult(history.Answer(q));
        var blockedAt = h.Now;
        DateTime? run = blockedAt, shop = blockedAt;
        h.Adapter.CollectorReadsOf = c => new CollectorReads(c, run, Cadence, new Dictionary<string, DateTime?> { ["shop"] = shop, ["ledger"] = run });
        var engine = h.Build();

        async Task<int> CheckAsync(int minutes, bool ledgerRead = false, bool shopRead = false)
        {
            h.Now = h.Now.AddMinutes(minutes);
            run = ledgerRead ? h.Now : run;
            shop = shopRead ? h.Now : shop;
            h.Adapter.BlockingWait = new CurrentBlockingWaitResult(
                blockedAt, 600_000, 2, h.Now - blockedAt <= CurrentBlockingWaitResult.MaxSnapshotAge(Cadence), Cadence) { BlockedDatabases = ["shop"] };
            await engine.EvaluateServerAsync(Harness.Snapshot(isAzureSqlDb: true));
            return h.Resolutions.Count;
        }

        Assert.Equal(0, await CheckAsync(0));
        Assert.Single(h.Deliverer.Outcomes);
        history.Fire(h.Now, "told", 600);
        Assert.Equal(0, await CheckAsync(16, ledgerRead: true));

        engine = h.Build();
        (run, shop) = (null, null);
        Assert.Equal(0, await CheckAsync(1));
        Assert.Equal(0, await CheckAsync(5, ledgerRead: true));
        Assert.Equal(1, await CheckAsync(5, ledgerRead: true, shopRead: true));
        Assert.Equal(1, await CheckAsync(5, ledgerRead: true, shopRead: true));

        var clear = Assert.Single(h.Resolutions);
        Assert.False(clear.NotRechecked);
        Assert.False(clear.ReachedNobody);
        Assert.Single(h.Deliverer.Outcomes);
    }

    /// <summary>
    /// An open alert repeats on the cooldown, but not once a later run read every blocked database and found nothing to store. The next
    /// snapshot over the limit repeats it again.
    /// </summary>
    [Theory]
    [InlineData(false, false, false, 2)]
    [InlineData(false, true, true, 1)]
    [InlineData(true, false, false, 2)]
    [InlineData(true, true, false, 2)]
    [InlineData(true, true, true, 1)]
    public async Task AnAlertIsNotRepeated_OnceALaterRunFoundNoBlocking(bool azure, bool ledgerRead, bool shopRead, int alerts)
    {
        var h = WaitHarness();
        DateTime run = h.Now, ledger = h.Now, shop = h.Now;
        h.Adapter.CollectorReadsOf = c => new CollectorReads(c, run, Cadence,
            azure ? new Dictionary<string, DateTime?> { ["ledger"] = ledger, ["shop"] = shop } : null);
        h.Adapter.BlockingWait = new CurrentBlockingWaitResult(h.Now, 600_000, 2, true, Cadence) { BlockedDatabases = ["ledger", "shop"] };
        var engine = h.Build();
        await engine.EvaluateServerAsync(Harness.Snapshot(isAzureSqlDb: azure));
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddMinutes(6);
        run = ledgerRead || shopRead ? h.Now : run;
        ledger = ledgerRead ? h.Now : ledger;
        shop = shopRead ? h.Now : shop;
        await engine.EvaluateServerAsync(Harness.Snapshot(isAzureSqlDb: azure));
        Assert.Equal(alerts, h.Deliverer.Outcomes.Count);
        Assert.Empty(h.Resolutions);

        h.Now = h.Now.AddMinutes(6);
        (run, ledger, shop) = (h.Now, h.Now, h.Now);
        h.Adapter.BlockingWait = h.Adapter.BlockingWait with { SnapshotTime = h.Now };
        await engine.EvaluateServerAsync(Harness.Snapshot(isAzureSqlDb: azure));
        Assert.Equal(alerts + 1, h.Deliverer.Outcomes.Count);
    }

    /// <summary>The stores keep microseconds and a run's start has finer ticks. The run that wrote the snapshot is not a later run.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheRunThatWroteTheSnapshot_IsNotALaterRun(bool azure)
    {
        const int server = 1;
        var h = WaitHarness();
        var reach = new PerformanceMonitor.Collectors.SnapshotPassReach();
        string[] databases = azure ? ["shop"] : [];
        reach.PassEnded(server, databases, databases, h.Now.AddTicks(9), storedRows: true);
        h.Adapter.CollectorReadsOf = c => new CollectorReads(c, reach.NewestRead(server), Cadence, reach.DatabaseReads(server));
        h.Adapter.BlockingWait = new CurrentBlockingWaitResult(h.Now, 600_000, 2, true, Cadence) { BlockedDatabases = ["shop"] };
        var engine = h.Build();
        await engine.EvaluateServerAsync(Harness.Snapshot(isAzureSqlDb: azure));
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot(isAzureSqlDb: azure));
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    /// <summary>An alert that reached nobody is tried again, also after a later run found no blocking. Its send failed or a channel's cooldown held it.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AnUnsentFirstAlert_IsTriedAgain_AfterALaterRunFoundNoBlocking(bool held)
    {
        var h = WaitHarness();
        var run = h.Now;
        h.Adapter.CollectorReadsOf = c => new CollectorReads(c, run, Cadence);
        h.Adapter.BlockingWait = new CurrentBlockingWaitResult(h.Now, 600_000, 2, true, Cadence);
        h.Deliverer.Report = _ => held ? Held : Failed;
        var engine = h.Build();
        await engine.EvaluateServerAsync(Harness.Snapshot());

        h.Deliverer.Report = _ => null;
        for (var check = 0; check < 2; check++)
        {
            run = h.Now = h.Now.AddMinutes(6);
            await engine.EvaluateServerAsync(Harness.Snapshot());
            Assert.Equal(2, h.Deliverer.Outcomes.Count);
        }
    }

    /// <summary>A new incident that waited for the cooldown of the one before it is announced, also after a later run found no blocking.</summary>
    [Fact]
    public async Task ANewIncidentHeldByTheCooldown_IsAnnounced_AfterALaterRunFoundNoBlocking()
    {
        var h = WaitHarness();
        var run = h.Now;
        h.Adapter.CollectorReadsOf = c => new CollectorReads(c, run, Cadence);
        var engine = h.Build();
        foreach (var waitMs in new[] { 600_000L, 1_000L, 600_000L })
        {
            run = h.Now = h.Now.AddMinutes(1);
            h.Adapter.BlockingWait = new CurrentBlockingWaitResult(h.Now, waitMs, 2, true, Cadence);
            await engine.EvaluateServerAsync(Harness.Snapshot());
        }

        Assert.Single(h.Resolutions);
        Assert.Single(h.Deliverer.Outcomes);

        run = h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    private static Harness WaitHarness()
    {
        var h = new Harness();
        h.Settings.CooldownMinutes = 5;
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = 60;
        return h;
    }
}
