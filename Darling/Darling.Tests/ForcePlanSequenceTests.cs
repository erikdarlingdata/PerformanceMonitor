using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Notifications;
using Xunit;
using Harness = Darling.Tests.AlertEngineTests.Harness;

namespace Darling.Tests;

/// <summary>
/// Runs long fixed-seed event sequences through the Forced Plan Failing check of the real <see cref="AlertEngine"/> and through a small
/// model of its rules in docs/alerts.md. A difference fails with the shortest sequence that still shows it.
/// </summary>
public sealed class ForcePlanSequenceTests
{
    private const int FirstSeed = 2301;
    private const int Sequences = 300;
    private const int Steps = 120;
    private const int CollectionMinutes = 20;

    /// <summary>One forced plan, the row its last collection left, and when its database was last read since the start.</summary>
    private sealed class Plan(string database, long id)
    {
        public string Database => database;
        public long Id => id;
        public string Name => $"{database}/{id}";
        public DateTime? Row, LastRead;
    }

    private sealed class World
    {
        public DateTime Now;
        public DateTime? LastRun;
        public bool Failing, Muted, Suppressed, ReadFails;
        public string SendResult => Muted ? "muted" : Failing ? "failed" : "told";
    }

    private sealed class Model(Plan plan, TimeSpan cooldown)
    {
        /* The open alert: its newest page that the history keeps, and whether a page of it reached somebody. A muted page opens
           nothing: one row stands for all of them until the mute ends. */
        private DateTime? _page, _mutedRise;
        private bool _told;

        private bool _open, _repeat, _loaded = true, _clearOwed;
        private DateTime? _first, _judged, _held, _absentSince, _lastFailed;
        private DateTime _nextPage, _lastFailure;
        private int _failures;

        /// <summary>What must be recorded or sent for this check.</summary>
        public IEnumerable<string> Check(World w, bool historyFails)
        {
            var due = w.ReadFails ? null : Judge(w, historyFails);
            if (w.Suppressed)
            {
                /* The clear waits for the end of the silence. */
                _clearOwed |= due == "clear";
                yield break;
            }

            if (_clearOwed)
            {
                _clearOwed = false;
                yield return "clear";
            }

            if (due is not null)
            {
                yield return due;
            }
        }

        private string? Judge(World w, bool historyFails)
        {
            if (!_loaded && !historyFails)
            {
                Load(w);
            }

            if (plan.Row is not { } seen)
            {
                return Absent(w);
            }

            (_absentSince, _lastFailed) = (null, seen);
            if (_judged is null || seen > _judged)
            {
                _judged = seen;
                /* A page that is due stays due while the plan fails, also after the 24 hours. */
                var again = _first is { } first && seen > first && seen - first <= TimeSpan.FromHours(24);
                _repeat |= again;
                _first = again ? _first : seen;
            }

            /* One page per episode: an open alert sends nothing for a further rise. */
            if (w.Suppressed || _open)
            {
                return null;
            }

            if (!_repeat)
            {
                if (seen <= _held)
                {
                    return null;
                }

                _held = seen;
                return "held";
            }

            if (seen <= _mutedRise || w.Now < _nextPage)
            {
                return null;
            }

            if (w.Muted)
            {
                var first = _mutedRise is null;
                _mutedRise = seen;
                _failures = first ? 0 : _failures;
                return first ? "muted" : null;
            }

            if (w.SendResult == "failed")
            {
                /* A failed page is tried again after 1, 2, 4 ... minutes, and the plan counts as not told. */
                _failures = w.Now - _lastFailure > 2 * cooldown ? 1 : _failures + 1;
                _lastFailure = w.Now;
                var wait = TimeSpan.FromMinutes(Math.Pow(2, Math.Min(_failures - 1, 10)));
                _nextPage = w.Now + (wait < cooldown ? wait : cooldown);
                return "failed";
            }

            (_failures, _nextPage, _open, _told) = (0, default, true, true);
            _page = w.Now.AddMilliseconds(1);
            return "told";
        }

        private string? Absent(World w)
        {
            var hasRow = _open || _mutedRise is not null;
            if (hasRow)
            {
                _absentSince ??= w.Now;
                var read = plan.LastRead > _lastFailed;
                if (!read && w.Now - _absentSince < TimeSpan.FromMinutes(Math.Max(30, 2 * CollectionMinutes)))
                {
                    return null;
                }
            }

            /* The docs do not say it: the wait after a failed page ends with the alert. The first failure is remembered. */
            var clear = hasRow && _told;
            if (hasRow && (clear || !w.Suppressed))
            {
                (_page, _told) = (null, false);
            }

            (_open, _mutedRise, _repeat, _judged, _held, _nextPage, _absentSince) = (false, null, false, null, null, default, null);
            return clear ? "clear" : null;
        }

        /// <summary>The first-failure memory and the waits are in memory. The open alert is in the history.</summary>
        public void Restart()
        {
            (_open, _mutedRise, _repeat, _loaded) = (false, null, false, false);
            (_first, _judged, _held, _absentSince, _lastFailed) = (null, null, null, null, null);
            (_nextPage, _lastFailure, _failures) = (default, default, 0);
        }

        private void Load(World w)
        {
            _loaded = true;
            if (_page is not { } page)
            {
                return;
            }

            /* The docs do not say it: a page older than the 24 hours of the plan's memory opens nothing for a plan that is quiet.
               Its row has no clear, so it still counts when the plan fails again. */
            if (plan.Row is null && w.Now - page > TimeSpan.FromHours(24))
            {
                return;
            }

            _open = true;
            _lastFailed ??= page;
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
            switch (random.Next(20))
            {
                case < 8:
                    /* A run, so that a second failure and a page are reached often. */
                    steps.AddRange(Enumerable.Repeat(new Step("collect", Pick(0, 0, 1, 1, 2, 3, 3, 5)), Pick(1, 2, 3)));
                    break;
                case < 13: steps.Add(new Step("pass", Pick(1, 2, 4, 6, 15, 31, 61, 120, 1500))); break;
                case 13: steps.Add(new Step("readfails")); break;
                case < 16: steps.Add(new Step("sendfails")); break;
                case 16: steps.Add(new Step("mute")); break;
                case 17: steps.Add(new Step("suppress")); break;
                default: steps.Add(new Step("restart", Pick(0, 0, 1))); break;
            }
        }

        return steps;
    }

    /// <summary>
    /// Runs both and returns the first difference, or null. The argument of <c>collect</c> is a set of bits: 1 and 2 are the plans that
    /// failed again, and 4 is a run that missed the second database. <c>restart:1</c> fails the first history read after the start.
    /// </summary>
    private static async Task<string?> RunAsync(IReadOnlyList<Step> steps, int cooldownMinutes)
    {
        var h = new Harness();
        var w = new World { Now = h.Now };
        Plan[] plans = [new("Sales", 2), new("Billing", 22)];
        h.Settings.CooldownMinutes = cooldownMinutes;
        h.Settings.CpuEnabled = false;
        h.Settings.BlockingEnabled = false;
        h.Settings.ForcePlanFailureEnabled = true;
        h.IsMuted = _ => w.Muted;
        h.Deliverer.Report = o => w.Failing && !o.Muted && o.Hold is null ? Failed : null;
        h.Adapter.CollectorReadsOf = c => new CollectorReads(
            c, w.LastRun, CollectionMinutes, w.LastRun is null ? null : plans.ToDictionary(p => p.Database, p => p.LastRead));

        /* The history as both stores answer it: a held row and a page that every channel failed are not read. */
        var fires = new List<(DateTime At, bool Muted, string Context)>();
        var clears = new List<AlertHistoryClear>();
        var historyFails = false;
        h.OpenFireReader = (q, _) =>
        {
            if (q.MetricName != ForcePlanTokens.MetricName)
            {
                return Task.FromResult(AlertHistoryStanding.Empty);
            }

            if (historyFails)
            {
                throw new InvalidOperationException("history read failed");
            }

            return Task.FromResult(new AlertHistoryStanding(
                fires.Where(f => f.At < q.UntilUtc && (!f.Muted || (q.CountMuted && !q.OnlyReached))).Reverse()
                    .Select(f => new AlertHistoryFire(f.At, 1, f.Context)).ToList(),
                clears.Where(c => c.AtUtc < q.UntilUtc).Reverse().ToList()));
        };

        var models = plans.Select(p => new Model(p, TimeSpan.FromMinutes(cooldownMinutes))).ToList();
        var engine = h.Build();

        for (var i = 0; i < steps.Count; i++)
        {
            var (what, arg) = steps[i];
            switch (what)
            {
                case "sendfails": w.Failing = !w.Failing; continue;
                case "mute": w.Muted = !w.Muted; continue;
                case "suppress": w.Suppressed = !w.Suppressed; continue;
                case "readfails": w.ReadFails = !w.ReadFails; continue;
                case "restart":
                    h.Now = w.Now = w.Now.AddSeconds(1);
                    engine = h.Build();
                    models.ForEach(m => m.Restart());
                    /* What the collector read is known to the process alone. */
                    w.LastRun = plans[0].LastRead = plans[1].LastRead = null;
                    historyFails = arg == 1;
                    break;
                default:
                    h.Now = w.Now = w.Now.AddMinutes(what == "pass" ? arg : CollectionMinutes);
                    break;
            }

            if (what == "collect")
            {
                w.LastRun = w.Now;
                for (var p = 0; p < plans.Length; p++)
                {
                    var missed = p == 1 && (arg & 4) != 0;
                    plans[p].Row = !missed && (arg & (1 << p)) != 0 ? w.Now : null;
                    plans[p].LastRead = missed ? plans[p].LastRead : w.Now;
                }
            }

            /* The fake adapter copies this list, so a failed read has its own switch. */
            h.Adapter.ForcePlanFailures.Clear();
            h.Adapter.ForcePlanFailures.AddRange(plans.Where(p => p.Row is not null).Select(p => new ForcePlanFailureInfo
            {
                DatabaseName = p.Database, QueryId = 11, PlanId = p.Id, ForcingType = "MANUAL", FailureReason = "NO_INDEX",
                FailureDelta = 1, TotalFailures = 9, ObservedAtUtc = p.Row,
            }));
            h.Adapter.ThrowOnForcePlanFailures = w.ReadFails;

            var (outcomes, resolutions) = (h.Deliverer.Outcomes.Count, h.Resolutions.Count);
            await engine.EvaluateServerAsync(new AlertServerSnapshot("seq", "seq", true, null, null, false, w.Suppressed, w.Now));

            var got = new List<string>();
            foreach (var clear in h.Resolutions.Skip(resolutions))
            {
                clears.Add(new AlertHistoryClear(
                    w.Now, new JsonObject { [AlertResolutionRecords.ResolvesSubjectMember] = clear.Subject }.ToJsonString(), clear.Message));
                if (!clear.ReachedNobody)
                {
                    got.Add($"{NameIn(plans, clear.Message)} clear");
                }
            }

            foreach (var o in h.Deliverer.Outcomes.Skip(outcomes))
            {
                var result = o.Hold is not null ? "held" : o.Muted ? "muted" : w.Failing ? "failed" : "told";
                got.Add($"{NameIn(plans, o.Context!.Details[0].Heading)} {result}");
                if (result is "told" or "muted")
                {
                    /* A row after the clear of the same pass, as in the stores. */
                    var context = JsonNode.Parse(AlertContextSerializer.Serialize(o.Context)!)!.AsObject();
                    context[AlertResolutionRecords.FiredSubjectMember] = o.Subject;
                    fires.Add((w.Now.AddMilliseconds(1), o.Muted, context.ToJsonString()));
                }
            }

            var expected = plans.Zip(models)
                .SelectMany(p => p.Second.Check(w, historyFails).Select(e => $"{p.First.Name} {e}")).ToList();
            historyFails &= w.ReadFails;

            var (want, actual) = (Text(expected), Text(got));
            if (want != actual)
            {
                return $"step {i} ({steps[i]}): expected {want}, engine sent {actual}";
            }
        }

        return null;
    }

    private static string Text(List<string> events) =>
        events.Count == 0 ? "nothing" : string.Join(" + ", events.Order(StringComparer.Ordinal));

    private static string NameIn(Plan[] plans, string text) =>
        plans.Single(p => text.Contains(p.Database, StringComparison.Ordinal)).Name;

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
    /* The first check after the restart already finds the plan quiet. */
    [InlineData("collect:1 collect:1 readfails collect:0 restart readfails pass:1 collect:0")]
    /* The collections after the restart miss the database, so the alert ends after two collection intervals. */
    [InlineData("collect:2 collect:2 readfails collect:4 restart readfails collect:4 collect:4 collect:4")]
    /* Two plans are open at the restart, and the first check finds only one of them. */
    [InlineData("collect:3 collect:3 readfails collect:2 restart readfails pass:1 collect:2")]
    /* The first history read after the restart fails. */
    [InlineData("collect:1 collect:1 restart:1 pass:1 collect:0")]
    /* The clear is owed from a silence that ends after the restart. */
    [InlineData("collect:1 collect:1 suppress collect:0 restart suppress pass:1 pass:1")]
    /* The mute of the page ends after the restart. */
    [InlineData("collect:1 mute collect:1 collect:1 restart mute collect:1 collect:1 collect:1")]
    public async Task AShortSequence_AgreesWithTheRules(string steps) =>
        Assert.Null(await RunAsync(Parse(steps), cooldownMinutes: 30));
}
