using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>The parts the alert sequence tests share: a step, the 1, 2, 4 ... minute wait of a failed send, and the search for the
/// shortest sequence that still shows a difference.</summary>
internal static class AlertSequences
{
    internal readonly record struct Step(string Do, int Arg = 0)
    {
        public override string ToString() => $"{Do}:{Arg}";
    }

    /// <summary>A streak of failed sends. It lapses when the last failure is more than two caps ago.</summary>
    internal sealed class RetryClock(TimeSpan cap)
    {
        private int _failures;
        private DateTime _lastFailure;

        public DateTime? DueUtc { get; private set; }

        public void Failed(DateTime now)
        {
            _failures = now - _lastFailure > 2 * cap ? 1 : _failures + 1;
            _lastFailure = now;
            var wait = TimeSpan.FromMinutes(Math.Pow(2, Math.Min(_failures - 1, 10)));
            DueUtc = now + (wait < cap ? wait : cap);
        }

        public void Clear() => (_failures, DueUtc) = (0, null);
    }

    internal static readonly AlertDelivery EveryChannelFailed = AlertDelivery.FromFanout(
        new EmailFanoutResult(
            EmailOutcome: AlertChannelOutcome.Failed, SendError: "SMTP: refused",
            WebhookOutcome: AlertChannelOutcome.NotAttempted, WebhookSendError: null, AnyChannelConfigured: true),
        muted: false, trayChannelPresent: false);

    internal static List<Step> Parse(string steps) =>
        steps.Split(' ').Select(s => s.Split(':')).Select(p => new Step(p[0], p.Length > 1 ? int.Parse(p[1]) : 0)).ToList();

    /// <summary>Runs every seed and fails with the shortest sequence of each of the first differences.</summary>
    internal static async Task AssertNoDifferenceAsync(
        int firstSeed, Func<Random, List<Step>> generate, Func<int, IReadOnlyList<Step>, Task<string?>> runAsync)
    {
        var differences = new List<string>();
        for (var seed = firstSeed; seed < firstSeed + 300 && differences.Count < 6; seed++)
        {
            var steps = generate(new Random(seed));
            if (await runAsync(seed, steps) is not null)
            {
                steps = await ShrinkAsync(steps, s => runAsync(seed, s));
                differences.Add($"seed {seed}: {string.Join(' ', steps)} => {await runAsync(seed, steps)}");
            }
        }

        Assert.True(differences.Count == 0, string.Join("\n", differences));
    }

    private static async Task<List<Step>> ShrinkAsync(List<Step> steps, Func<IReadOnlyList<Step>, Task<string?>> runAsync)
    {
        for (var size = steps.Count / 2; size > 0;)
        {
            var cut = false;
            for (var at = 0; at + size <= steps.Count; at++)
            {
                var shorter = steps.Take(at).Concat(steps.Skip(at + size)).ToList();
                if (await runAsync(shorter) is not null)
                {
                    (steps, cut) = (shorter, true);
                    at--;
                }
            }

            size = cut ? Math.Min(size, steps.Count) : size / 2;
        }

        return steps;
    }
}

/// <summary>Runs long fixed-seed event sequences through <see cref="CustomAlertEvaluator"/> and through a small model of the
/// documented rules, and compares what each one sends.</summary>
public sealed class CustomAlertSequenceTests
{
    private static readonly DateTime T0 = new(2026, 9, 29, 12, 0, 0, DateTimeKind.Utc);

    /// <summary>N breaching values open, M good values close, one page per severity, a failed page again while the value breaches.</summary>
    private sealed class Model(int breachSamples, int clearSamples, bool noRowsIsGood)
    {
        private readonly AlertSequences.RetryClock _retry = new(TimeSpan.FromMinutes(15));
        private int _bad, _good, _handled;     /* _handled: the severity last told or muted, 0 none, 1 Warning, 2 Critical */
        private bool _open;

        /* No rows is a good value on a source that writes only while something happens, and a gap on every other source. */
        public string? NoRows(DateTime now, string sendResult) => noRowsIsGood ? Check(now, 0, sendResult) : null;

        /* An edit of the rule starts both counts again. An open alert stays open. */
        public void Edited() => (_bad, _good) = (0, 0);

        public string? Check(DateTime now, int tier, string sendResult)
        {
            if (tier == 0)
            {
                _bad = 0;
                if (!_open || ++_good < clearSamples)
                {
                    return null;
                }

                /* A clear is reported once. A clear that no channel took is not sent again: the documents do not promise it. */
                var handled = _handled > 0;
                (_open, _good, _handled) = (false, 0, 0);
                _retry.Clear();
                return handled ? "clear" : null;
            }

            _good = 0;
            _open |= ++_bad >= breachSamples;
            /* A change of severity waits for a pending retry too, and the retry carries the severity of its own time. */
            if (!_open || tier == _handled || now < _retry.DueUtc)
            {
                return null;
            }

            if (sendResult == "failed")
            {
                _retry.Failed(now);
            }
            else
            {
                _handled = tier;
                _retry.Clear();
            }

            return $"{sendResult} {tier}";
        }

        /* The wait is not stored, so the first breaching value after a restart sends again. */
        public void Restart() => _retry.Clear();
    }

    private sealed class Deliverer : IAlertDeliverer, IAlertResolutionSender
    {
        public bool Failing { get; set; }

        public List<string> Sent { get; } = [];

        public Task DeliverAsync(AlertOutcome outcome, CancellationToken cancellationToken = default) =>
            DeliverAndReportAsync(outcome, cancellationToken);

        public Task<AlertDelivery?> DeliverAndReportAsync(AlertOutcome outcome, CancellationToken cancellationToken = default)
        {
            var failed = Failing && !outcome.Muted;
            Sent.Add($"{(outcome.Muted ? "muted" : failed ? "failed" : "told")} {(outcome.Severity == AlertSeverityLevel.Critical ? 2 : 1)}");
            return Task.FromResult(failed ? AlertSequences.EveryChannelFailed : null);
        }

        public Task DeliverResolutionAsync(
            AlertResolution resolution, AlertResolutionSendOptions? options = null, CancellationToken cancellationToken = default)
        {
            Sent.Add("clear");
            return Task.CompletedTask;
        }
    }

    private static string Json(bool jobs, int warn, int breachSamples, int clearSamples) =>
        (jobs
            ? "{\"metric\":{\"source\":\"running_jobs\",\"measure\":\"runningjob_current_duration_s\",\"aggregate\":\"max\",\"hours\":0.25},"
            : "{\"metric\":{\"source\":\"cpu_utilization_stats\",\"measure\":\"sqlserver_cpu_utilization\",\"aggregate\":\"avg\",\"hours\":0.25},") +
        $"\"predicate\":{{\"op\":\"ge\",\"warnThreshold\":{warn},\"criticalThreshold\":40}}," +
        $"\"hysteresis\":{{\"breachSamples\":{breachSamples},\"clearSamples\":{clearSamples}}}," +
        "\"scope\":{\"mode\":\"servers\",\"servers\":[\"alpha-01\"]}}";

    private static List<AlertSequences.Step> Generate(Random random)
    {
        int Pick(params int[] values) => values[random.Next(values.Length)];
        var steps = new List<AlertSequences.Step>();
        while (steps.Count < 120)
        {
            switch (random.Next(20))
            {
                case < 10:
                    steps.AddRange(Enumerable.Repeat(new AlertSequences.Step("read", Pick(10, 10, 24, 30, 30, 50)), Pick(1, 1, 2, 3, 5)));
                    break;
                case 10: steps.Add(new("norows")); break;
                case 11: steps.Add(new("missing")); break;
                case < 14: steps.Add(new("pass", Pick(1, 2, 4, 15, 31, 120))); break;
                case < 16: steps.Add(new("sendfails")); break;
                case 16: steps.Add(new("mute")); break;
                case 17: steps.Add(new("limit", Pick(20, 25, 35))); break;
                default: steps.Add(new("restart")); break;
            }
        }

        return steps;
    }

    private static async Task<string?> RunAsync(
        IReadOnlyList<AlertSequences.Step> steps, bool jobs, int breachSamples, int clearSamples)
    {
        /* Closed at once: nothing here may reach a store. */
        var store = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Username=x;Password=x;Database=x");
        await store.DisposeAsync();
        var deliverer = new Deliverer();
        var muted = false;
        CustomAlertEvaluator Build() => new(
            new CustomAlertRuleStore(store, StorageCommandDeadlines.McpReadSeconds),
            new CustomAlertStateStore(store, StorageCommandDeadlines.McpReadSeconds), store, deliverer,
            isAlertMuted: _ => muted, alertsEnabled: static () => true,
            new PgAlertHistoryStore(store, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds),
            defaultIntervalSeconds: 0, cacheTtl: TimeSpan.Zero, new CapturingTestLogger());

        var warn = 25;
        CustomAlertRuleDefinition Parse()
        {
            var (definition, error) = CustomAlertRuleDefinition.TryParse(Json(jobs, warn, breachSamples, clearSamples));
            Assert.True(definition is not null, error);
            return definition!;
        }

        var (evaluator, rule) = (Build(), Parse());
        var row = new CustomAlertRule(4795, "sequence rule", Json(jobs, warn, breachSamples, clearSamples), null, true, 1, T0, T0, null);
        var state = CustomAlertRuleState.Fresh(1);
        var model = new Model(breachSamples, clearSamples, noRowsIsGood: jobs);
        var now = T0;
        for (var i = 0; i < steps.Count; i++)
        {
            var (what, arg) = steps[i];
            now = now.AddMinutes(what == "pass" ? arg : what is "read" or "norows" or "missing" ? 1 : 0);
            switch (what)
            {
                case "sendfails": deliverer.Failing = !deliverer.Failing; continue;
                case "mute": muted = !muted; continue;
                case "limit":
                    /* The store raises the version on every edit, and the next load of the state then resets both counts. */
                    warn = arg;
                    rule = Parse();
                    row = row with { DefinitionJson = Json(jobs, warn, breachSamples, clearSamples), Version = row.Version + 1 };
                    state = state with
                    {
                        Persistence = state.Persistence with { ConsecutiveBreaches = 0, ConsecutiveClears = 0 },
                        RuleVersion = row.Version,
                    };
                    model.Edited();
                    continue;
                case "restart": evaluator = Build(); model.Restart(); continue;
                case "read" or "norows": break;
                /* The collector did not run: the caller applies nothing on any source, so both counts stay. */
                default: continue;
            }

            double? value = what == "read" ? arg : null;
            deliverer.Sent.Clear();
            /* As the caller does: no rows reaches the decision only when the rule's source makes it a clear. */
            if (value is not null || rule.NoRowsIsClear)
            {
                state = await evaluator.ApplyValueAsync(
                    row, rule, 7, "alpha-01", now, now.AddSeconds(30), value, state, TestContext.Current.CancellationToken);
            }

            var sendResult = muted ? "muted" : deliverer.Failing ? "failed" : "told";
            var expected = value is null
                ? model.NoRows(now, sendResult)
                : model.Check(now, value >= 40 ? 2 : value >= warn ? 1 : 0, sendResult);
            var actual = deliverer.Sent.Count == 0 ? null : string.Join("+", deliverer.Sent);
            if (expected != actual)
            {
                return $"step {i} ({steps[i]}): expected {expected ?? "nothing"}, evaluator sent {actual ?? "nothing"}";
            }
        }

        return null;
    }

    [Fact]
    public Task TheEvaluatorAgreesWithTheRules_OverLongSequences() =>
        AlertSequences.AssertNoDifferenceAsync(1, Generate, (seed, steps) =>
        {
            var (breach, clear) = (seed % 3) switch { 0 => (1, 1), 1 => (3, 2), _ => (2, 3) };
            return RunAsync(steps, jobs: seed % 2 == 0, breach, clear);
        });
}
