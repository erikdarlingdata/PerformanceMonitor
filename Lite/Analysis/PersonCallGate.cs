using System;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// #12910: counts the analysis reads a person or an agent is waiting on, per store, so the scheduled pass can step aside for them.
/// Calls never wait here.
/// </summary>
internal sealed class PersonCallGate
{
    private static readonly ConditionalWeakTable<DuckDbInitializer, PersonCallGate> s_byStore = new();

    private readonly object _sync = new();
    private int _running;
    private TaskCompletionSource? _idle;

    public static PersonCallGate For(DuckDbInitializer duckDb) => s_byStore.GetValue(duckDb, _ => new PersonCallGate());

    /// <summary>Marks one call as running until the result is disposed.</summary>
    public IDisposable Enter()
    {
        lock (_sync)
        {
            if (_running++ == 0) _idle = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        return new Call(this);
    }

    /// <summary>Completes when no call is running; already complete when none is.</summary>
    public Task Idle
    {
        get
        {
            lock (_sync) return _idle?.Task ?? Task.CompletedTask;
        }
    }

    private void Leave()
    {
        TaskCompletionSource? done = null;
        lock (_sync)
        {
            if (--_running == 0)
            {
                done = _idle;
                _idle = null;
            }
        }

        done?.TrySetResult();
    }

    private sealed class Call(PersonCallGate gate) : IDisposable
    {
        private PersonCallGate? _gate = gate;

        public void Dispose() => Interlocked.Exchange(ref _gate, null)?.Leave();
    }
}

/// <summary>
/// One scheduled pass's waiting: <see cref="PerWait"/> at most each time and <see cref="PerPass"/> in total, so calls that follow one
/// another cannot stop the pass (#12910).
/// </summary>
internal sealed class AnalysisPassStepAside(PersonCallGate gate, TimeProvider clock)
{
    internal static readonly TimeSpan PerWait = TimeSpan.FromSeconds(30);
    internal static readonly TimeSpan PerPass = TimeSpan.FromSeconds(60);

    /// <summary>How long this pass has waited so far.</summary>
    public TimeSpan Waited { get; private set; }

    /// <summary>Returns when no call is running, a limit is reached or the token fires. Holds no lock or connection.</summary>
    public async Task WaitAsync(CancellationToken stoppingToken)
    {
        var idle = gate.Idle;
        var left = PerPass - Waited;
        if (idle.IsCompleted || left <= TimeSpan.Zero) return;

        var started = clock.GetTimestamp();
        try
        {
            await idle.WaitAsync(left < PerWait ? left : PerWait, clock, stoppingToken);
        }
        catch (TimeoutException)
        {
            /* The limit: the pass goes on. */
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            /* Stopping: the caller checks the token. */
        }
        finally
        {
            Waited += clock.GetElapsedTime(started);
        }
    }
}
