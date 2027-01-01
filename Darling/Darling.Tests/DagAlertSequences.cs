/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using Xunit;

namespace Darling.Tests;

/// <summary>What one sweep sent. <see cref="Result"/> is "told", "failed", "muted" or "clear".</summary>
internal readonly record struct DagSent(string Metric, string Member, string Result, int ServerId)
{
    public override string ToString() => $"{Result} {Member} for {ServerId}";
}

/// <summary>One app's distributed availability group alerts, as the sequence test drives them.</summary>
internal interface IDagAlertApp
{
    DateTime Now { get; set; }
    bool SendsFail { get; set; }
    bool Muted { get; set; }
    int DisconnectRefireMinutes { get; set; }

    /// <summary>The silenced servers, or null for an app whose alerts are silenced by mutes alone.</summary>
    HashSet<int>? Silenced { get; }

    /// <summary>Whether the repeat setting sends again before the failed-send delay is over.</summary>
    bool RepeatOvertakesFailedSend { get; }

    /// <summary>One sweep of one server: the link readings, then the database readings, as both hosts do it. The database snapshot is
    /// from now, the link snapshot from <paramref name="linksAt"/>.</summary>
    Task<IReadOnlyList<DagSent>> SweepAsync(int serverId, DagLinkReading[] links, DateTime linksAt, DagLagReading[] databases);

    void Remove(int serverId);

    /// <summary>A new process with the same settings.</summary>
    void Restart();
}

/// <summary>Fixed-seed event sequences for one distributed group that two monitored servers report, and a small model of the rules
/// in docs/alerts.md. Lite.Tests compiles this file too, so both apps are held to the same model.</summary>
internal static class DagAlertSequences
{
    public const int CooldownMinutes = 15;
    public const int LagSeconds = 300;
    public const string Dag = "the-group";
    private const int FirstSeed = 501;
    private const int Sequences = 300;
    private const int Steps = 100;

    /* The reading of a server whose own role is not known: nothing else is known either. */
    private const int NoRole = 3;

    /* Server 100 hosts ag-one and server 200 hosts ag-two. */
    private static readonly int[] Servers = [100, 200];
    private static readonly string[] Members = ["ag-one", "ag-two"];

    /// <summary>The member an alert text is about.</summary>
    public static string MemberIn(string? text) => Members.Single(m => text?.Contains(m, StringComparison.Ordinal) == true);

    private enum Reading { Fine, Bad, Missing }

    /// <summary>One alert when a link goes bad and one when it ends, whichever server reports it.</summary>
    private sealed class Link(string metric)
    {
        private readonly HashSet<int> _told = [], _failed = [];

        /* The time of each server's newest history row, the rows an earlier process left open, and those a server found only after
           another one had judged the link: their end is owed, but they do not hold a new alert back. */
        private readonly Dictionary<int, DateTime> _rows = [], _leftOpen = [];
        private readonly HashSet<int> _owed = [];
        private bool _judged;
        private (int Server, int Rank, DateTime At)? _judge;
        private int _failures;
        private DateTime _sentAt, _failedAt, _retryAt;

        /* The newest lag snapshot that was behind. The role of a server ends the lag only when it was read at that time or later. */
        private DateTime _behindAt;

        /// <summary>What must be sent, and in <paramref name="allowed"/> what may be sent as well.</summary>
        /// <param name="rank">2 for the link snapshot of a global primary, 1 for that of another server, null for a database snapshot.</param>
        public List<(string Result, int Server)> Check(
            int server, Reading reading, int? rank, DateTime readAt, IDagAlertApp app, List<(string, int)> allowed)
        {
            /* Not documented: when the two disagree the global primary decides, else the one that decided before, until it has
               been silent for 30 minutes. A database snapshot never takes a link from another server. */
            if (_judge is { } j && j.Server != server && (rank ?? 0) <= j.Rank && app.Now - j.At < TimeSpan.FromMinutes(30))
            {
                return [];
            }

            _judge = _judge is { } own && own.Server == server
                ? (server, rank ?? own.Rank, own.At > readAt ? own.At : readAt)
                : (server, rank ?? 0, readAt);
            if (reading == Reading.Missing)
            {
                return [];
            }

            if (_leftOpen.Remove(server, out var rowAt))
            {
                _rows[server] = rowAt;
                (_judged ? _owed : _told).Add(server);
                _sentAt = _judged ? _sentAt : rowAt;
                _behindAt = _behindAt > rowAt ? _behindAt : rowAt;
            }

            _judged = true;
            if (reading == Reading.Fine)
            {
                if (metric == DagAlertPolicy.LagMetric && rank is not null && readAt < _behindAt)
                {
                    return [];
                }

                _behindAt = default;

                /* An alert that reached nobody may report its end. */
                allowed.AddRange(_failed.Except(_told).Except(_owed).Select(s => ("clear", s)));

                /* Not documented: each server that sent the alert gets the end of it. */
                var clears = _told.Union(_owed).Select(s => ("clear", s)).ToList();
                _told.Clear();
                _owed.Clear();
                _failed.Clear();
                (_failures, _retryAt) = (0, default);
                return clears;
            }

            _behindAt = _behindAt > readAt ? _behindAt : readAt;

            /* Not documented: Darling counts the repeat time from the last try and lets it overtake the failed-send delay, Lite counts
               it from the last alert that was sent and lets the delay decide alone. */
            var last = app.RepeatOvertakesFailedSend && _failedAt > _sentAt ? _failedAt : _sentAt;
            var repeat = metric == DagAlertPolicy.LinkDisconnectedMetric && app.DisconnectRefireMinutes > 0 && app.Now - last >= TimeSpan.FromMinutes(app.DisconnectRefireMinutes);
            if (_failures > 0 ? app.Now < _retryAt && !(app.RepeatOvertakesFailedSend && repeat) : _told.Count > 0 && !repeat)
            {
                return [];
            }

            /* A silenced server sends nothing, and the alert is due as soon as the silence ends. */
            if (app.Silenced?.Contains(server) == true)
            {
                return [];
            }

            if (app.Muted)
            {
                _told.Add(server);
                _rows[server] = app.Now;
                (_sentAt, _failures, _retryAt) = (app.Now, 0, default);
                return [("muted", server)];
            }

            if (app.SendsFail)
            {
                _failures = app.Now - _failedAt > TimeSpan.FromMinutes(2 * CooldownMinutes) ? 1 : _failures + 1;
                (_failedAt, _retryAt) = (app.Now, app.Now.AddMinutes(Math.Min(CooldownMinutes, Math.Pow(2, _failures - 1))));
                _failed.Add(server);
                return [("failed", server)];
            }

            _told.Add(server);
            _rows[server] = app.Now;
            (_sentAt, _failures, _retryAt) = (app.Now, 0, default);
            return [("told", server)];
        }

        /// <summary>The link after a restart: only what the history holds is left.</summary>
        public Link Restarted()
        {
            var next = new Link(metric);
            foreach (var server in _told.Union(_owed))
            {
                next._leftOpen[server] = _rows[server];
            }

            foreach (var (server, at) in _leftOpen)
            {
                next._leftOpen[server] = at;
            }

            return next;
        }

        public void Release(int server) => _judge = _judge?.Server == server ? null : _judge;
    }

    private readonly record struct Step(string Do, int Arg = 0, int Minutes = 1)
    {
        public override string ToString() => $"{Do}:{Arg}:{Minutes}";
    }

    private static List<Step> Generate(int seed)
    {
        var random = new Random(seed);
        int Pick(params int[] values) => values[random.Next(values.Length)];
        var steps = new List<Step>();

        /* Half of the sequences judge old link snapshots. They have no new endpoints: a server that did not see one yet names the link
           by its old endpoint. */
        var apart = seed % 2 == 1;
        while (steps.Count < Steps)
        {
            switch (random.Next(24))
            {
                /* A run of one server's sweeps is also the silence of the other one, of 1 to 40 minutes. */
                case < 9:
                    var step = new Step((apart && random.Next(3) == 0 ? "old" : "sweep") + Pick(0, 1), Pick(0, 0, 1, 1, 1, 1, 2, NoRole), Pick(1, 1, 5));
                    steps.AddRange(Enumerable.Repeat(step, Pick(1, 1, 2, 5, 8)));
                    break;
                case < 13: steps.Add(new Step("both", Pick(0, 1, 1), Pick(1, 5))); break;
                case 13: steps.Add(new Step("pass", 0, Pick(5, 20, 31, 40, 120))); break;
                case < 16: steps.Add(new Step("sendfails")); break;
                case 16: steps.Add(new Step("failover")); break;
                case 17: steps.Add(apart ? new Step("failover") : new Step("endpoint", Pick(1, 2, 3))); break;
                case 18: steps.Add(new Step("refire", Pick(0, 10, 60))); break;
                case 19: steps.Add(new Step("remove", Pick(0, 1))); break;
                case 20: steps.Add(new Step("mute")); break;
                case < 23: steps.Add(new Step("silence", Pick(0, 1))); break;
                default: steps.Add(new Step("restart", Pick(0, 1, 1))); break;
            }
        }

        return steps;
    }

    /// <summary>Runs both and returns the first difference, or null.</summary>
    private static async Task<string?> RunAsync(IReadOnlyList<Step> steps, string metric, IDagAlertApp app)
    {
        var links = Members.ToDictionary(m => m, _ => new Link(metric));
        var (primary, endpoint) = (0, 1);

        /* Each server's newest link snapshot, which an "old" step judges again beside a new database snapshot. */
        var snapshots = new (DagLinkReading[] View, DateTime At, int Primary, int State)?[Servers.Length];

        /* After a start both servers report every link they can see, in both roles, before anything else happens. A server whose first
           report of a link has a new endpoint can be in an unrelated group of the same names, so the apps give that link its own alert. */
        steps = steps.Prepend(new Step("restart")).SelectMany(s => s.Do == "restart"
            ? new[] { s, new Step("both", s.Arg), new Step("failover"), new Step("both", s.Arg), new Step("failover") }
            : [s]).ToList();
        for (var i = 0; i < steps.Count; i++)
        {
            var (what, arg, minutes) = steps[i];
            switch (what)
            {
                case "sendfails": app.SendsFail = !app.SendsFail; continue;
                case "failover": primary = 1 - primary; continue;
                case "endpoint": endpoint = arg; continue;
                case "refire": app.DisconnectRefireMinutes = arg; continue;
                case "mute": app.Muted = !app.Muted; continue;
                case "silence":
                    if (app.Silenced is { } silenced && !silenced.Remove(Servers[arg]))
                    {
                        silenced.Add(Servers[arg]);
                    }

                    continue;
                case "restart":
                    /* An app reads the rows from before its start, so the start is later than the last sweep. */
                    app.Now = app.Now.AddSeconds(1);
                    app.Restart();
                    links = links.ToDictionary(l => l.Key, l => l.Value.Restarted());
                    continue;
                case "pass": app.Now = app.Now.AddMinutes(minutes); continue;
                case "remove":
                    app.Remove(Servers[arg]);
                    links.Values.ToList().ForEach(l => l.Release(Servers[arg]));
                    continue;
            }

            foreach (var at in what switch { "sweep0" or "old0" => new[] { 0 }, "sweep1" or "old1" => [1], _ => [0, 1] })
            {
                app.Now = app.Now.AddMinutes(minutes);
                var (view, databases) = Readings(at, primary, arg, metric, endpoint, i);
                var snapshot = (View: view, At: app.Now, Primary: primary, State: arg);

                /* Both apps skip a snapshot of 30 minutes or older. */
                if (what.StartsWith("old", StringComparison.Ordinal) && snapshots[at] is { } old && app.Now - old.At < TimeSpan.FromMinutes(30))
                {
                    snapshot = old;
                }

                snapshots[at] = snapshot;
                var (expected, allowed) = (new List<string>(), new List<string>());
                foreach (var member in Members)
                {
                    void Expect(Reading reading, int? rank, DateTime readAt)
                    {
                        var extra = new List<(string Result, int Server)>();
                        expected.AddRange(links[member].Check(Servers[at], reading, rank, readAt, app, extra)
                            .Select(s => new DagSent(metric, member, s.Result, s.Server).ToString()));
                        allowed.AddRange(extra.Select(s => new DagSent(metric, member, s.Result, s.Server).ToString()));
                    }

                    if (snapshot.View.All(l => l.MemberAgName != member))
                    {
                        links[member].Release(Servers[at]);
                    }
                    else
                    {
                        /* The global primary's own side is connected and healthy, and it is behind nobody. */
                        var reading = snapshot.State == NoRole ? Reading.Missing
                            : member == Members[snapshot.Primary] ? Reading.Fine
                            : metric == DagAlertPolicy.LagMetric ? Reading.Missing : (Reading)snapshot.State;
                        Expect(reading, at == snapshot.Primary && snapshot.State != NoRole ? 2 : 1, snapshot.At);
                    }

                    /* Only the global primary measures the lag of the other side. */
                    if (databases.Any(d => d.MemberAgName == member))
                    {
                        Expect(metric == DagAlertPolicy.LagMetric ? (Reading)arg : Reading.Missing, null, app.Now);
                    }
                }

                var sent = await app.SweepAsync(Servers[at], snapshot.View, snapshot.At, databases);
                var actual = sent.Select(s => s.ToString()).ToList();
                var missing = expected.Except(actual).ToList();
                var surplus = actual.Except(expected).Except(allowed).ToList();
                if (missing.Count + surplus.Count > 0 || actual.Distinct().Count() < actual.Count)
                {
                    return $"step {i} ({steps[i]}), server {Servers[at]}: expected [{string.Join(", ", expected)}], sent [{string.Join(", ", actual)}]";
                }
            }
        }

        return null;
    }

    /// <summary>The global primary sees both sides, the forwarder only its own. Database rows exist only on the global primary, for the
    /// forwarder's databases, as DagLinkCollectorsLiveTests shows on real servers.</summary>
    private static (DagLinkReading[] Links, DagLagReading[] Databases) Readings(
        int server, int primary, int state, string metric, int endpoint, int step)
    {
        var (links, databases) = (new List<DagLinkReading>(), new List<DagLagReading>());
        for (var m = 0; m < Members.Length; m++)
        {
            if (server != primary && m != server)
            {
                continue;
            }

            var own = m == primary;
            var value = state == NoRole ? Reading.Missing : own ? Reading.Fine : (Reading)state;
            string? Of(string about, string fine, string bad) =>
                metric != about || value == Reading.Fine ? fine : value == Reading.Bad ? bad : null;
            links.Add(new DagLinkReading(
                Dag, Members[m], state == NoRole && m == server ? "RESOLVING" : own ? "PRIMARY" : "SECONDARY",
                Of(DagAlertPolicy.LinkDisconnectedMetric, "CONNECTED", "DISCONNECTED"),
                Of(DagAlertPolicy.LinkNotHealthyMetric, "HEALTHY", step % 2 == 0 ? "NOT_HEALTHY" : "PARTIALLY_HEALTHY"),
                m == server,
                EndpointUrl: endpoint == 0 ? null : $"tcp://{Members[m]}-{endpoint}.test:5022"));
            if (server != primary || own || state == NoRole)
            {
                continue;
            }

            long? lag = metric != DagAlertPolicy.LagMetric || value == Reading.Fine ? LagSeconds - 1
                : value == Reading.Bad ? LagSeconds : null;
            databases.Add(new DagLagReading(Dag, Members[m], "SalesDb", lag, false, false));
            databases.Add(new DagLagReading(Dag, Members[m], "OtherDb", lag is null ? null : 1, false, false));
        }

        return (links.ToArray(), databases.ToArray());
    }

    private static async Task<string> ShrinkAsync(List<Step> steps, string metric, Func<IDagAlertApp> build)
    {
        for (var size = steps.Count / 2; size > 0;)
        {
            var cut = false;
            for (var at = 0; at + size <= steps.Count; at++)
            {
                var shorter = steps.Take(at).Concat(steps.Skip(at + size)).ToList();
                if (await RunAsync(shorter, metric, build()) is not null)
                {
                    (steps, cut) = (shorter, true);
                    at--;
                }
            }

            size = cut ? Math.Min(size, steps.Count) : size / 2;
        }

        return $"{string.Join(' ', steps)} => {await RunAsync(steps, metric, build())}";
    }

    public static async Task AssertAgreesAsync(string metric, Func<IDagAlertApp> build)
    {
        var differences = new List<string>();
        for (var seed = FirstSeed; seed < FirstSeed + Sequences && differences.Count < 8; seed++)
        {
            var steps = Generate(seed);
            if (await RunAsync(steps, metric, build()) is not null)
            {
                differences.Add($"seed {seed}: {await ShrinkAsync(steps, metric, build)}");
            }
        }

        Assert.True(differences.Count == 0, string.Join("\n", differences));
    }

    /// <summary>A lag alert left open by an earlier process ends on a role that was read after the alert was sent, and not on an older
    /// one.</summary>
    public static async Task AssertAnOpenLagEndsOnlyOnANewerRoleAfterARestartAsync(IDagAlertApp app)
    {
        DagLinkReading[] Own(string role) => [new(Dag, Members[0], role, "CONNECTED", "HEALTHY", true)];
        var told = await app.SweepAsync(Servers[0], Own("SECONDARY"), app.Now, [new(Dag, Members[0], "SalesDb", LagSeconds, false)]);
        Assert.Equal("told", Assert.Single(told).Result);
        var sentAt = app.Now;
        app.Now = sentAt.AddMinutes(1);
        app.Restart();
        app.Now = sentAt.AddMinutes(2);
        Assert.Empty(await app.SweepAsync(Servers[0], Own("PRIMARY"), sentAt.AddMinutes(-1), []));
        Assert.Equal("clear", Assert.Single(await app.SweepAsync(Servers[0], Own("PRIMARY"), app.Now, [])).Result);
    }

    /// <summary>Runs one written sequence, for example "both:1:1 failover both:0:1".</summary>
    public static async Task AssertAgreesAsync(string steps, string metric, IDagAlertApp app) =>
        Assert.Null(await RunAsync(
            steps.Split(' ').Select(s => s.Split(':')).Select(p => new Step(
                p[0], p.Length > 1 ? int.Parse(p[1]) : 0, p.Length > 2 ? int.Parse(p[2]) : 1)).ToList(), metric, app));
}
