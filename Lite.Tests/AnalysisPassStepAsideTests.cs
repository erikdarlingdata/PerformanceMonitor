using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #12910: the scheduled analysis pass waits for a call someone is waiting on. It runs alone because it sets
/// <see cref="AnalysisService.SeparatelyMonitoredDatabasesProvider"/> to hold a call open.
/// </summary>
[Collection("app-alert-statics")]
public sealed class AnalysisPassStepAsideTests : IDisposable
{
    private const int CalledServer = 4242;

    /// <summary>Ends a test whose pass never starts. No test measures time against it.</summary>
    private const int HangGuardMs = 120_000;

    private readonly string _dir = Path.Combine(Path.GetTempPath(), "StepAside_" + Guid.NewGuid().ToString("N")[..8]);
    private readonly ManualResetEventSlim _entered = new();
    private readonly ManualResetEventSlim _release = new();
    private readonly SemaphoreSlim _serverStarted = new(0);
    private readonly ConcurrentQueue<string> _started = new();
    private readonly ManualClock _clock = new();
    private readonly Func<int, IReadOnlyList<string>?>? _provider = AnalysisService.SeparatelyMonitoredDatabasesProvider;
    private readonly int _interval = App.AnalysisIntervalMinutes;
    private DuckDbInitializer? _duckDb;

    public AnalysisPassStepAsideTests()
    {
        Directory.CreateDirectory(_dir);
        /* A fresh service counts its first pass from its start, so with the default interval the step would return at once. */
        App.AnalysisIntervalMinutes = 0;
        AnalysisService.SeparatelyMonitoredDatabasesProvider = serverId =>
        {
            if (serverId == CalledServer)
            {
                _entered.Set();
                _release.Wait();
            }

            return null;
        };
    }

    public void Dispose()
    {
        _release.Set();
        AnalysisService.SeparatelyMonitoredDatabasesProvider = _provider;
        App.AnalysisIntervalMinutes = _interval;
        _duckDb?.Dispose();
        try { Directory.Delete(_dir, recursive: true); }
        catch (IOException) { /* A temp folder left behind fails nothing. */ }
    }

    [Theory(Timeout = HangGuardMs)]
    [InlineData("facts")]
    [InlineData("analyze")]
    [InlineData("compare")]
    public async Task ThePass_StartsNoServer_UntilTheCallEnds(string call)
    {
        var token = TestContext.Current.CancellationToken;
        var step = await OpenPassAsync();
        var running = StartCall(call, token);
        _entered.Wait(token);

        var pass = step.Run(token);

        Assert.False(pass.IsCompleted);
        Assert.Empty(_started);

        _release.Set();
        await running;
        await pass;

        Assert.Equal(2, _started.Count);
    }

    [Fact(Timeout = HangGuardMs)]
    public async Task ThePass_GoesOn_WhenACallIsCancelled()
    {
        var token = TestContext.Current.CancellationToken;
        var step = await OpenPassAsync();
        using var cancel = new CancellationTokenSource();
        var running = StartCall("facts", cancel.Token);
        _entered.Wait(token);
        var pass = step.Run(token);
        Assert.Empty(_started);

        await cancel.CancelAsync();
        _release.Set();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => running);
        await pass;

        Assert.Equal(2, _started.Count);
    }

    [Fact(Timeout = HangGuardMs)]
    public async Task ThePass_GoesOn_AtTheLimit_WhileACallStillRuns()
    {
        var token = TestContext.Current.CancellationToken;
        var step = await OpenPassAsync();
        using var held = PersonCallGate.For(_duckDb!).Enter();
        var pass = step.Run(token);

        for (var server = 1; server <= 2; server++)
        {
            await _clock.Armed.WaitAsync(token);
            Assert.Equal(server - 1, _started.Count);
            _clock.Advance(AnalysisPassStepAside.PerWait);
            await _serverStarted.WaitAsync(token);
        }

        await pass;
        Assert.Equal(2, _started.Count);
    }

    [Fact(Timeout = HangGuardMs)]
    public async Task ThePass_Stops_DuringAWait()
    {
        var step = await OpenPassAsync();
        using var held = PersonCallGate.For(_duckDb!).Enter();
        using var stopping = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        var pass = step.Run(stopping.Token);

        await stopping.CancelAsync();
        await pass;

        Assert.Empty(_started);
    }

    [Fact(Timeout = HangGuardMs)]
    public async Task APassesWaits_EndAtItsTotal_AndThenItNoLongerWaits()
    {
        var token = TestContext.Current.CancellationToken;
        var gate = new PersonCallGate();
        var stepAside = new AnalysisPassStepAside(gate, _clock);
        using var held = gate.Enter();

        for (var spent = TimeSpan.Zero; spent < AnalysisPassStepAside.PerPass; spent += AnalysisPassStepAside.PerWait)
        {
            var waiting = stepAside.WaitAsync(token);
            Assert.False(waiting.IsCompleted);
            _clock.Advance(AnalysisPassStepAside.PerWait);
            await waiting;
        }

        Assert.True(stepAside.WaitAsync(token).IsCompleted);
        Assert.Equal(AnalysisPassStepAside.PerPass, stepAside.Waited);
    }

    [Fact]
    public void WithNoCallRunning_ThereIsNoWait()
    {
        var gate = new PersonCallGate();
        var stepAside = new AnalysisPassStepAside(gate, _clock);
        var first = gate.Enter();
        var second = gate.Enter();
        first.Dispose();
        first.Dispose();
        Assert.False(gate.Idle.IsCompleted);
        second.Dispose();

        Assert.True(stepAside.WaitAsync(TestContext.Current.CancellationToken).IsCompleted);
        Assert.Equal(0, _clock.Timers);
    }

    private Task StartCall(string call, CancellationToken cancellationToken)
    {
        var service = new AnalysisService(_duckDb!);
        var now = DateTime.UtcNow;
        return Task.Run(async () =>
        {
            switch (call)
            {
                case "facts":
                    await service.CollectAndScoreFactsAsync(CalledServer, "called", cancellationToken: cancellationToken);
                    break;
                case "analyze":
                    await service.AnalyzeAsync(CalledServer, "called", cancellationToken: cancellationToken);
                    break;
                default:
                    await service.ComparePeriodsAsync(CalledServer, "called", now.AddHours(-28), now.AddHours(-24),
                        now.AddHours(-4), now, cancellationToken, interactive: true);
                    break;
            }
        }, TestContext.Current.CancellationToken);
    }

    private async Task<CollectionBackgroundService.HousekeepingStep> OpenPassAsync()
    {
        _duckDb = new DuckDbInitializer(Path.Combine(_dir, "pm.duckdb"));
        await _duckDb.InitializeFromTemplateAsync();

        var servers = new ServerManager(_dir);
        servers.AddServer(new ServerConnection { ServerName = "aside-one", DisplayName = "aside-one" });
        servers.AddServer(new ServerConnection { ServerName = "aside-two", DisplayName = "aside-two" });

        var notifier = new AnalysisNotificationService(null!, null!, _ => "", NullLogger<AnalysisNotificationService>.Instance);
        var loop = new CollectionBackgroundService(null!, _duckDb, serverManager: servers, notificationService: notifier)
        {
            AnalysisClock = _clock,
            AnalysisServerStartingForTests = name =>
            {
                _started.Enqueue(name);
                _serverStarted.Release();
            }
        };

        return loop.BuildHousekeepingLoops().Single(l => l.Name == "analysis").Steps.Single();
    }

    /// <summary>A clock that moves only when the test moves it.</summary>
    private sealed class ManualClock : TimeProvider
    {
        private readonly List<ManualTimer> _timers = [];
        private long _now;

        public SemaphoreSlim Armed { get; } = new(0);

        public int Timers { get; private set; }

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp() => Interlocked.Read(ref _now);

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = new ManualTimer(() => callback(state), GetTimestamp() + dueTime.Ticks);
            lock (_timers)
            {
                _timers.Add(timer);
                Timers++;
            }

            Armed.Release();
            return timer;
        }

        public void Advance(TimeSpan by)
        {
            var now = Interlocked.Add(ref _now, by.Ticks);
            List<ManualTimer> due;
            lock (_timers)
            {
                due = _timers.Where(t => !t.Disposed && t.Due <= now).ToList();
                _timers.RemoveAll(t => t.Disposed || t.Due <= now);
            }

            due.ForEach(t => t.Fire());
        }

        private sealed class ManualTimer(Action fire, long due) : ITimer
        {
            public long Due { get; } = due;
            public bool Disposed { get; private set; }
            public Action Fire { get; } = fire;
            public bool Change(TimeSpan dueTime, TimeSpan period) => true;
            public void Dispose() => Disposed = true;
            public ValueTask DisposeAsync()
            {
                Dispose();
                return ValueTask.CompletedTask;
            }
        }
    }
}
