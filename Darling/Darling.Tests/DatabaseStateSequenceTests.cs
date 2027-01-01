using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Text.Json;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Notifications;
using Xunit;
using Harness = Darling.Tests.AlertEngineTests.Harness;

namespace Darling.Tests;

/// <summary>
/// Runs long fixed-seed event sequences through the Database State check of the real <see cref="AlertEngine"/> and through a small
/// model of its rules in docs/alerts.md. A difference fails with the shortest sequence that still shows it.
/// </summary>
public sealed class DatabaseStateSequenceTests
{
    private const int FirstSeed = 5201;
    private const int Sequences = 300;
    private const int Steps = 120;
    private const string Online = "ONLINE";

    private static readonly string[] States = [Online, "OFFLINE", "SUSPECT", "RESTORING"];
    private static readonly string[] Names = ["Alpha", "Beta"];

    private sealed class Database
    {
        public string Current = Online, Expected = Online;
        public bool Dropped;
        public bool Deviates => !Dropped && Current != Expected;
    }

    private sealed class World
    {
        public DateTime Now;
        public bool Failing, Muted, Suppressed, Off;
        public Dictionary<string, Database> Databases { get; } = Names.ToDictionary(n => n, _ => new Database());
        public string SendResult => Muted ? "muted" : Failing ? "failed" : "told";
    }

    /// <summary>The rules for one database.</summary>
    private sealed class Model(TimeSpan cooldown)
    {
        private readonly Dictionary<string, (DateTime Next, int Failures, DateTime LastFailure)> _sends = [];
        private bool _open, _told;
        private string? _announced;

        /// <summary>What a check with a verdict must send, or null. A clear is due whether the server is silenced or not.</summary>
        public string? Check(World w, Database db)
        {
            if (!db.Deviates)
            {
                var told = _open && _told;
                (_open, _told, _announced) = (false, false, null);
                foreach (var state in _sends.Keys.ToList())
                {
                    _sends[state] = _sends[state] with { Next = default };
                }

                return told ? "clear" : null;
            }

            _open = true;
            var send = _sends.GetValueOrDefault(db.Current);
            /* The docs do not say it (#2166): OFFLINE and RESTORING are told once, any other state repeats on the cooldown.
               Each state has its own cooldown. */
            if (w.Suppressed || (db.Current is "OFFLINE" or "RESTORING" && _announced == db.Current) || w.Now < send.Next)
            {
                return null;
            }

            if (w.SendResult == "failed")
            {
                /* A send that reaches nobody is tried again after 1, 2, 4 ... minutes, never later than the cooldown. */
                var failures = w.Now - send.LastFailure > 2 * cooldown ? 1 : send.Failures + 1;
                var wait = TimeSpan.FromMinutes(Math.Pow(2, Math.Min(failures - 1, 10)));
                _sends[db.Current] = (w.Now + (wait < cooldown ? wait : cooldown), failures, w.Now);
                return "failed";
            }

            _sends[db.Current] = (w.Now + cooldown, 0, send.LastFailure);
            if (w.SendResult == "told")
            {
                (_told, _announced) = (true, db.Current);
            }

            return w.SendResult;
        }

        /* The cooldowns are in memory. What was told is in the store. */
        public void Restart()
        {
            _sends.Clear();
            _open = _told;
        }
    }

    /// <summary>The fake adapter with a database state read that can fail.</summary>
    internal class FailingDatabaseStateRead : DispatchProxy
    {
        public IAlertReadAdapter Inner { get; set; } = null!;
        public bool Fails { get; set; }

        protected override object? Invoke(MethodInfo? method, object?[]? args) =>
            Fails && method!.Name == nameof(IAlertReadAdapter.GetDatabaseStatesAsync)
                ? Task.FromException<List<DatabaseStateInfo>?>(new InvalidOperationException("database state read failed"))
                : method!.Invoke(Inner, args);
    }

    /* Arg is the database, plus ten times the state for a "state" step. */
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
                case < 7: steps.Add(new Step("state", random.Next(2) + 10 * Pick(0, 0, 1, 2, 3))); break;
                case < 11: steps.Add(new Step("pass", Pick(1, 1, 2, 4, 5, 15, 31, 61, 120))); break;
                case 11: steps.Add(new Step("norow")); break;
                case 12: steps.Add(new Step("readfails")); break;
                case 13: steps.Add(new Step("sendfails")); break;
                case 14: steps.Add(new Step("mute")); break;
                case 15: steps.Add(new Step("suppress")); break;
                case 16: steps.Add(new Step("switch")); break;
                case 17: steps.Add(new Step(Pick(0, 1) == 0 ? "accept" : "drop", random.Next(2))); break;
                default: steps.Add(new Step("restart")); break;
            }
        }

        return steps;
    }

    /// <summary>Runs both and returns the first difference, or null.</summary>
    private static async Task<string?> RunAsync(IReadOnlyList<Step> steps, int cooldownMinutes)
    {
        var h = new Harness();
        var w = new World { Now = h.Now };
        h.Settings.CooldownMinutes = cooldownMinutes;
        h.Settings.DatabaseStateEnabled = true;
        h.IsMuted = _ => w.Muted;
        h.Deliverer.Report = o => w.Failing && !o.Muted ? Failed : null;
        h.LiveAdapter = DispatchProxy.Create<IAlertReadAdapter, FailingDatabaseStateRead>();
        var adapter = (FailingDatabaseStateRead)(object)h.LiveAdapter;
        adapter.Inner = h.Adapter;

        /* The history as both stores answer it: a send that every channel failed is not read. */
        var fires = new List<(DateTime At, bool Muted, string Name)>();
        var clears = new List<(DateTime At, string Name)>();
        h.OpenFireReader = (q, _) => Task.FromResult(new AlertHistoryStanding(
            fires.Where(f => f.At < q.UntilUtc && (!f.Muted || (q.CountMuted && !q.OnlyReached))).Reverse()
                .Select(f => new AlertHistoryFire(f.At, 0, FiredContext(f.Name))).ToList(),
            clears.Where(c => c.At < q.UntilUtc).Reverse().Select(c => new AlertHistoryClear(c.At, ClearedContext(c.Name), null)).ToList()));

        var models = Names.ToDictionary(n => n, _ => new Model(TimeSpan.FromMinutes(cooldownMinutes)));
        var owed = new HashSet<string>();
        var engine = h.Build();

        for (var i = 0; i < steps.Count; i++)
        {
            var (what, arg) = steps[i];
            var db = w.Databases[Names[arg % 10 % Names.Length]];
            switch (what)
            {
                case "sendfails": w.Failing = !w.Failing; continue;
                case "mute": w.Muted = !w.Muted; continue;
                case "suppress": w.Suppressed = !w.Suppressed; continue;
                case "switch": h.Settings.DatabaseStateEnabled = w.Off; w.Off = !w.Off; continue;
                case "accept": db.Expected = db.Expected == db.Current ? Online : db.Current; continue;
                case "drop": db.Dropped = !db.Dropped; continue;
                case "state": db.Current = States[arg / 10]; break;
                case "restart":
                    h.Now = w.Now = w.Now.AddSeconds(1);
                    engine = h.Build();
                    foreach (var model in models.Values)
                    {
                        model.Restart();
                    }

                    break;
            }

            /* The first check after a start is part of the restart step. */
            var passed = what switch { "pass" => TimeSpan.FromMinutes(arg), "restart" => TimeSpan.Zero, _ => TimeSpan.FromMinutes(1) };
            h.Now = w.Now += passed;
            adapter.Fails = what == "readfails";
            h.Adapter.DatabaseStatesNoVerdict = what == "norow";
            var verdict = !w.Off && what is not ("norow" or "readfails");
            h.Adapter.DatabaseStates.Clear();
            foreach (var (name, database) in w.Databases)
            {
                if (database.Deviates)
                {
                    h.Adapter.DatabaseStates.Add(new DatabaseStateInfo
                    {
                        DatabaseName = name, StateDesc = database.Current, ExpectedState = database.Expected,
                        LastAlertedState = h.StateStore.Memory.GetValueOrDefault(name) ?? "",
                    });
                }
                else if (verdict)
                {
                    /* Both stores forget the announced state of a database that is back or gone when they read. */
                    h.StateStore.Memory.Remove(name);
                }
            }

            var (outcomes, resolutions) = (h.Deliverer.Outcomes.Count, h.Resolutions.Count);
            await engine.EvaluateServerAsync(Harness.Snapshot(suppressed: w.Suppressed));

            var got = new List<string>();
            foreach (var clear in h.Resolutions.Skip(resolutions))
            {
                clears.Add((w.Now, clear.Subject!));
                if (!clear.ReachedNobody)
                {
                    got.Add($"{clear.Subject} clear");
                }
            }

            foreach (var o in h.Deliverer.Outcomes.Skip(outcomes))
            {
                var result = o.Muted ? "muted" : w.Failing ? "failed" : "told";
                got.Add($"{o.Subject} {result}");
                if (result != "failed")
                {
                    /* A row after the clear of the same pass, as in the stores. */
                    fires.Add((w.Now.AddMilliseconds(1), o.Muted, o.Subject!));
                }
            }

            var expected = new List<string>();
            if (!w.Suppressed)
            {
                expected.AddRange(owed.Select(n => $"{n} clear"));
                owed.Clear();
            }

            foreach (var name in verdict ? Names : [])
            {
                var due = models[name].Check(w, w.Databases[name]);
                if (due == "clear" && w.Suppressed)
                {
                    /* The clear waits for the end of the silence. */
                    owed.Add(name);
                }
                else if (due is not null)
                {
                    expected.Add($"{name} {due}");
                }
            }

            var (want, sent) = (string.Join(", ", expected.Order(StringComparer.Ordinal)), string.Join(", ", got.Order(StringComparer.Ordinal)));
            if (want != sent)
            {
                return $"step {i} ({steps[i]}): expected [{want}], engine sent [{sent}]";
            }
        }

        return null;
    }

    private static string FiredContext(string name) =>
        JsonSerializer.Serialize(new Dictionary<string, string> { [AlertResolutionRecords.FiredSubjectMember] = name });

    private static string ClearedContext(string name) =>
        JsonSerializer.Serialize(new Dictionary<string, string> { [AlertResolutionRecords.ResolvesSubjectMember] = name });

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

    /// <summary>An alert open across a restart sends its clear, also when the first history read after the start fails.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AnAlertFromBeforeTheRestart_Clears(bool firstHistoryReadFails)
    {
        var h = new Harness();
        h.Settings.DatabaseStateEnabled = true;
        var fails = firstHistoryReadFails;
        h.OpenFireReader = (q, _) =>
        {
            if (q.MetricName == DatabaseStateTokens.MetricName && fails)
            {
                fails = false;
                throw new InvalidOperationException("history read failed");
            }

            return Task.FromResult(q.MetricName == DatabaseStateTokens.MetricName
                ? AlertHistoryStanding.Of(new AlertHistoryFire(h.Now.AddMinutes(-20), 0, FiredContext("Alpha")))
                : AlertHistoryStanding.Empty);
        };
        var engine = h.Build();
        for (var i = 0; i < 3; i++)
        {
            h.Now = h.Now.AddMinutes(1);
            await engine.EvaluateServerAsync(Harness.Snapshot());
        }

        var clear = Assert.Single(h.Resolutions);
        Assert.Equal("Alpha", clear.Subject);
        Assert.False(clear.ReachedNobody);
    }
}
