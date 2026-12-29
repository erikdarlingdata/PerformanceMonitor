/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Ui;

/// <summary>
/// A cancellation source for reads a window stops from the UI thread. A database driver sends its cancel request from the token's callback, over a
/// connection that can hang, so <see cref="Cancel"/> runs the callbacks on a pool thread. The token reads as cancelled at once. UI thread only.
/// </summary>
internal sealed class BackgroundCancelSource : IDisposable
{
    private readonly CancellationTokenSource _source = new();
    private Task _callbacks = Task.CompletedTask;

    internal BackgroundCancelSource() => Token = _source.Token;

    /// <summary>Where a callback that throws is reported. Each app sets it to its log.</summary>
    internal static Action<string>? LogWarning { get; set; }

    internal CancellationToken Token { get; }

    internal bool IsCancellationRequested => Token.IsCancellationRequested;

    internal void Cancel()
    {
        if (!IsCancellationRequested)
        {
            _callbacks = RunCallbacksAsync(_source.CancelAsync());
        }
    }

    /// <summary>Runs one read on <see cref="Token"/>. A read can answer after its cancel, and that answer ends as cancelled too.</summary>
    internal async Task<T> ReadAsync<T>(Func<CancellationToken, Task<T>> read)
    {
        var answer = await read(Token);
        Token.ThrowIfCancellationRequested();
        return answer;
    }

    /// <summary>Disposing a source drops the callbacks that have not started, and their reads would go on. So it waits for a cancel that still runs.</summary>
    public void Dispose()
    {
        if (_callbacks.IsCompleted)
        {
            _source.Dispose();
            return;
        }

        _ = _callbacks.ContinueWith(_ => _source.Dispose(), CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
    }

    private static async Task RunCallbacksAsync(Task callbacks)
    {
        try
        {
            await callbacks.ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            var cause = ex.GetBaseException();
            LogWarning?.Invoke($"Cancelling a read failed ({cause.GetType().Name}: {cause.Message}).");
        }
    }
}
