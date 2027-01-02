using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The Availability Group alert rules of docs/alerts.md as one small model, with fixed-seed random event sequences to run
/// through an app's real evaluator. Lite.Tests links this file, so both apps answer to the same rules.
/// </summary>
internal static class AgAlertSequenceModel
{
    private const int FirstSeed = 1401;
    private const int Sequences = 300;
    private const int Steps = 120;
    public const int CooldownMinutes = 5;

    public const string Failover = AgAlertPolicy.FailoverMetric;
    public const string Disconnected = AgAlertPolicy.ReplicaDisconnectedMetric;
    public const string Reconnected = AgAlertPolicy.ReplicaReconnectedMetric;
    public const string Behind = AgAlertPolicy.SyncFellBehindMetric;
    public const string CaughtUp = "AG Sync Recovered";
    public const string Suspended = AgAlertPolicy.DatabaseSuspendedMetric;
    public const string Resumed = "AG Data Movement Resumed";

    /* The end of an alert that reached nobody may be sent or not. */
    private const string Optional = "?";

    /// <summary>What the evaluator and the model both see of the outside.</summary>
    internal sealed class World
    {
        public DateTime Now = new(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc);
        public bool Failing, Muted, Silenced;
        public int LagSeconds = 300, RedoKb, RefireMinutes;

        public bool SendFails => Failing && !Muted;

        public AlertDelivery? Delivery => SendFails
            ? AlertDelivery.FromFanout(
                new EmailFanoutResult(
                    EmailOutcome: AlertChannelOutcome.Failed, SendError: "SMTP: refused",
                    WebhookOutcome: AlertChannelOutcome.NotAttempted, WebhookSendError: null, AnyChannelConfigured: true),
                muted: false, trayChannelPresent: false)
            : null;

        public History History { get; } = new();
    }

    /// <summary>One app's evaluator over one <see cref="World"/>. A check returns each thing it sent (<see cref="Sent"/>).</summary>
    internal interface IApp
    {
        /// <summary>Whether this evaluator knows a silenced server. Without it the silence steps are left out.</summary>
        bool KnowsSilence { get; }

        Task<IReadOnlyList<string>> CheckReplicasAsync(IReadOnlyList<AgReplicaReading> readings);

        Task<IReadOnlyList<string>> CheckDatabasesAsync(IReadOnlyList<AgDatabaseReading> readings);

        void Restart();
    }

    /// <summary>The alert and the replica its text names.</summary>
    public static string Sent(string metric, string? detail) =>
        metric + " " + (detail?.Contains("NODE1", StringComparison.Ordinal) == true ? "NODE1" : "NODE2");

    /// <summary>The alert history: every alert except one that reached no channel, and every end.</summary>
    internal sealed class History : IAlertHistoryStore
    {
        private readonly List<(string Server, string Metric, DateTime At, string? Context, string? Detail)> _rows = [];

        public bool ReadsFail { get; set; }

        public void Add(string metric, DateTime at, AlertContext? context, string? detail, string server = "") =>
            _rows.Add((server, metric, at, context is null ? null : AlertContextSerializer.Serialize(context), detail));

        public Task RecordAlertAsync(AlertHistoryRecord record) => Task.CompletedTask;
        public Task<DateTime?> GetLastEmailSentUtcAsync(string serverId, string metricName, string? dedupKey = null) => Task.FromResult<DateTime?>(null);
        public Task<DateTime?> GetLastWebhookSentUtcAsync(string serverId, string metricName, string? dedupKey = null) => Task.FromResult<DateTime?>(null);
        public Task<DateTime?> GetLastAlertTimeAsync(string serverId, string metricName, string? dedupKey = null) => Task.FromResult<DateTime?>(null);
        public Task<DateTime?> GetLastDeliveredPageUtcAsync(string serverId, string metricName) => Task.FromResult<DateTime?>(null);

        public Task<AlertHistoryStanding> GetStandingAsync(
            string serverId, string metricName, IReadOnlyList<string> resolutionMetricNames, DateTime? sinceUtc, DateTime? untilUtc,
            bool countMuted = true)
        {
            if (ReadsFail)
            {
                throw new InvalidOperationException("history is down");
            }

            var rows = _rows.Where(r => r.Server == serverId || r.Server.Length == 0 || serverId.Length == 0)
                .Where(r => (sinceUtc is null || r.At >= sinceUtc) && (untilUtc is null || r.At < untilUtc)).Reverse().ToList();
            return Task.FromResult(new AlertHistoryStanding(
                rows.Where(r => r.Metric == metricName).Select(r => new AlertHistoryFire(r.At, 0, r.Context, r.Detail)).ToList(),
                rows.Where(r => resolutionMetricNames.Contains(r.Metric)).Select(r => new AlertHistoryClear(r.At, r.Context, r.Detail)).ToList()));
        }

        public Task<AlertHistoryStanding> GetStandingAcrossServersAsync(
            string metricName, IReadOnlyList<string> resolutionMetricNames, DateTime? sinceUtc, DateTime? untilUtc, bool countMuted = true) =>
            GetStandingAsync("", metricName, resolutionMetricNames, sinceUtc, untilUtc, countMuted);
    }

    /// <summary>A send that reached nobody is tried again after 1, 2, 4 ... minutes, never later than the cooldown.</summary>
    private sealed class Retry
    {
        private int _failures;
        private DateTime _lastFailure, _due;

        public bool Pending => _failures > 0;

        public bool Holds(DateTime now) => Pending && now < _due;

        public void Failed(DateTime now)
        {
            _failures = now - _lastFailure > TimeSpan.FromMinutes(2 * CooldownMinutes) ? 1 : _failures + 1;
            _lastFailure = now;
            _due = now.AddMinutes(Math.Min(Math.Pow(2, Math.Min(_failures - 1, 10)), CooldownMinutes));
        }

        public void Forget() => (_failures, _lastFailure) = (0, default);
    }

    /// <summary>A problem that lasts: one alert at its start, one at its end, and more only by the re-alert setting.</summary>
    /// <param name="silentFirst">The first sight of a problem that already holds is silent while the re-alert setting is off.</param>
    private sealed class Lasting(string start, string end, bool silentFirst)
    {
        private readonly Retry _retry = new();
        private bool _seen, _handled, _inHistory;
        private DateTime? _sentAt;
        private DateTime _historyAt;

        public string? Check(World w, bool? holds, int refireMinutes)
        {
            if (holds is not { } on)
            {
                return null;
            }

            var first = !_seen;
            _seen = true;
            if (!on)
            {
                /* After a restart the history says whether an end is still owed. */
                var result = _handled || (first && _inHistory) ? end : _retry.Pending ? Optional + end : null;
                (_handled, _inHistory, _sentAt) = (false, false, null);
                _retry.Forget();
                return w.Silenced ? null : result;
            }

            if (first)
            {
                /* A sync alert that the history holds goes on from the time it was sent. */
                _handled = silentFirst || _inHistory;
                _sentAt = !silentFirst && _inHistory ? _historyAt : null;
            }

            var due = _retry.Pending ? !_retry.Holds(w.Now)
                : !_handled || (refireMinutes > 0 && (_sentAt is not { } at || w.Now - at >= TimeSpan.FromMinutes(refireMinutes)));
            if (!due || w.Silenced)
            {
                /* With the re-alert setting on, a problem first seen under silence is told when the silence ends. */
                if (due && first && silentFirst)
                {
                    (_seen, _handled) = (false, false);
                }

                return null;
            }

            if (w.SendFails)
            {
                _retry.Failed(w.Now);
                return start;
            }

            _retry.Forget();
            (_handled, _inHistory, _sentAt, _historyAt) = (true, true, w.Now, w.Now);
            return start;
        }

        public void Restart()
        {
            (_seen, _handled, _sentAt) = (false, false, null);
            _retry.Forget();
        }
    }

    private interface IModel
    {
        IEnumerable<string?> Check(World w, string reading);
        void Restart();
    }

    private sealed class ReplicaModel : IModel
    {
        private readonly Lasting _link = new(Disconnected, Reconnected, silentFirst: true);
        private readonly Retry _retry = new();
        private string? _role;

        public IEnumerable<string?> Check(World w, string reading)
        {
            var r = Replica("", reading);
            return [r.RoleDesc is { } role ? Role(w, role) : null,
                _link.Check(w, r.ConnectedStateDesc is { } c ? c == "DISCONNECTED" : null, w.RefireMinutes)];
        }

        private string? Role(World w, string role)
        {
            if (_role is null || _role == role)
            {
                _role = role;
                _retry.Forget();
                return null;
            }

            if (_retry.Holds(w.Now))
            {
                return null;
            }

            /* A failover under silence is a past event: it is not sent when the silence ends. */
            if (w.Silenced)
            {
                _role = role;
                return null;
            }

            if (!w.SendFails)
            {
                _role = role;
                _retry.Forget();
                return Failover;
            }

            _retry.Failed(w.Now);
            return Failover;
        }

        public void Restart()
        {
            _role = null;
            _retry.Forget();
            _link.Restart();
        }
    }

    private sealed class DatabaseModel : IModel
    {
        private readonly Lasting _behind = new(Behind, CaughtUp, silentFirst: false);
        private readonly Lasting _suspended = new(Suspended, Resumed, silentFirst: true);

        public IEnumerable<string?> Check(World w, string reading)
        {
            var d = Database("", reading);
            var redo = w.RedoKb > 0 ? d.RedoQueueSizeKb : null;
            /* The figures of a suspended database are frozen, so low ones do not say that it caught up. */
            bool? behind = d.SecondaryLagSeconds >= w.LagSeconds || redo >= w.RedoKb ? true
                : d.IsSuspended == true || (d.SecondaryLagSeconds is null && redo is null) ? null : false;
            /* AG Database Suspended is told once: the re-alert setting does not repeat it. */
            return [_suspended.Check(w, d.IsSuspended, refireMinutes: 0), _behind.Check(w, behind, w.RefireMinutes)];
        }

        public void Restart()
        {
            _behind.Restart();
            _suspended.Restart();
        }
    }

    /* A reading is written as letters: role P, S or R and connected C or D; lag L or H, redo l or h and suspended n or s. A dash is NULL. */
    private static AgReplicaReading Replica(string node, string reading) => new(
        "AG1", node,
        reading[0] switch { 'P' => "PRIMARY", 'S' => "SECONDARY", 'R' => "RESOLVING", _ => null },
        reading[1] switch { 'C' => "CONNECTED", 'D' => "DISCONNECTED", _ => null });

    private static AgDatabaseReading Database(string node, string reading) => new(
        "AG1", "Sales", node,
        reading[0] switch { 'L' => 299, 'H' => 300, _ => null },
        reading[1] switch { 'l' => 999, 'h' => 1000, _ => null },
        reading[2] switch { 'n' => false, 's' => true, _ => null },
        reading[2] == 's' ? "SUSPEND_FROM_USER" : null);

    private readonly record struct Step(string Do, string Arg = "")
    {
        public override string ToString() => Arg.Length == 0 ? Do : $"{Do}:{Arg}";
    }

    private static List<Step> Generate(int seed, bool replicas)
    {
        var random = new Random(seed);
        string Pick(params string[] values) => values[random.Next(values.Length)];
        var steps = new List<Step>();
        while (steps.Count < Steps)
        {
            switch (random.Next(20))
            {
                case < 10:
                    var reading = random.Next(12) == 0 ? "gone"
                        : replicas ? Pick("P", "S", "S", "R", "-") + Pick("C", "C", "D", "D", "-")
                        : Pick("L", "L", "H", "H", "-") + Pick("l", "l", "h", "-") + Pick("n", "n", "s", "-");
                    steps.AddRange(Enumerable.Repeat(new Step(Pick("NODE1", "NODE2", "NODE2"), reading), random.Next(1, 5)));
                    break;
                case < 13: steps.Add(new Step("pass", Pick("1", "2", "5", "11", "30", "61", "120"))); break;
                case < 15: steps.Add(new Step("sendfails")); break;
                case 15: steps.Add(new Step("mute")); break;
                case 16: steps.Add(new Step("silence")); break;
                case 17: steps.Add(new Step("refire", Pick("0", "0", "10", "30"))); break;
                case 18: steps.Add(replicas ? new Step("pass", "3") : new Step(Pick("lag", "redo"), Pick("300", "0", "1000"))); break;
                default: steps.Add(new Step("restart")); break;
            }
        }

        return steps;
    }

    /// <summary>Runs both and returns the first difference, or null.</summary>
    private static async Task<string?> RunAsync(IReadOnlyList<Step> steps, bool replicas, Func<World, IApp> build)
    {
        var w = new World();
        var app = build(w);
        var models = new SortedDictionary<string, IModel>(StringComparer.Ordinal);
        var readings = new SortedDictionary<string, string>(StringComparer.Ordinal);

        for (var i = 0; i < steps.Count; i++)
        {
            var (what, arg) = steps[i];
            switch (what)
            {
                case "sendfails": w.Failing = !w.Failing; continue;
                case "mute": w.Muted = !w.Muted; continue;
                case "silence": w.Silenced = !w.Silenced && app.KnowsSilence; continue;
                case "refire": w.RefireMinutes = Number(arg); continue;
                /* A lag limit of 0 is off, and the app's settings do not allow it. */
                case "lag": w.LagSeconds = Math.Max(Number(arg), 300); continue;
                case "redo": w.RedoKb = Number(arg); continue;
                case "restart":
                    w.Now = w.Now.AddSeconds(1);
                    app.Restart();
                    foreach (var model in models.Values)
                    {
                        model.Restart();
                    }

                    break;
                case "pass": break;
                default:
                    if (arg == "gone")
                    {
                        readings.Remove(what);
                    }
                    else
                    {
                        readings[what] = arg;
                        models.TryAdd(what, replicas ? new ReplicaModel() : new DatabaseModel());
                    }

                    break;
            }

            w.Now = w.Now.AddMinutes(what == "pass" ? Number(arg) : 1);
            var sent = replicas
                ? await app.CheckReplicasAsync(readings.Select(r => Replica(r.Key, r.Value)).ToList())
                : await app.CheckDatabasesAsync(readings.Select(r => Database(r.Key, r.Value)).ToList());
            var actual = sent.OrderBy(s => s, StringComparer.Ordinal).ToList();
            var expected = readings
                .SelectMany(r => models[r.Key].Check(w, r.Value).OfType<string>().Select(s => $"{s} {r.Key}"))
                .Select(s => s.StartsWith(Optional, StringComparison.Ordinal) ? actual.Contains(s[1..]) ? s[1..] : null : s)
                .OfType<string>().OrderBy(s => s, StringComparer.Ordinal).ToList();
            if (!expected.SequenceEqual(actual))
            {
                return $"step {i} ({steps[i]}): expected {Text(expected)}, the app sent {Text(actual)}";
            }
        }

        return null;
    }

    private static int Number(string text) => int.Parse(text, System.Globalization.CultureInfo.InvariantCulture);

    private static string Text(List<string> sent) => sent.Count == 0 ? "nothing" : string.Join(" + ", sent);

    private static async Task<string> ShrinkAsync(List<Step> steps, bool replicas, Func<World, IApp> build)
    {
        for (var size = steps.Count / 2; size > 0;)
        {
            var cut = false;
            for (var at = 0; at + size <= steps.Count; at++)
            {
                var shorter = steps.Take(at).Concat(steps.Skip(at + size)).ToList();
                if (await RunAsync(shorter, replicas, build) is not null)
                {
                    (steps, cut) = (shorter, true);
                    at--;
                }
            }

            size = cut ? Math.Min(size, steps.Count) : size / 2;
        }

        return $"{string.Join(' ', steps)} => {await RunAsync(steps, replicas, build)}";
    }

    /// <summary>Fails with the shortest sequences on which the app and the rules differ.</summary>
    public static async Task AssertAgreesAsync(bool replicas, Func<World, IApp> build)
    {
        var differences = new List<string>();
        for (var seed = FirstSeed; seed < FirstSeed + Sequences && differences.Count < 8; seed++)
        {
            var steps = Generate(seed, replicas);
            if (await RunAsync(steps, replicas, build) is not null)
            {
                differences.Add($"seed {seed}: {await ShrinkAsync(steps, replicas, build)}");
            }
        }

        Assert.True(differences.Count == 0, string.Join("\n", differences));
    }

    /// <summary>The first difference in one written sequence, such as "NODE2:SC NODE2:SD restart", or null.</summary>
    public static Task<string?> DifferenceAsync(string steps, bool replicas, Func<World, IApp> build) =>
        RunAsync(steps.Split(' ').Select(s => s.Split(':')).Select(p => new Step(p[0], p.Length > 1 ? p[1] : "")).ToList(), replicas, build);
}
