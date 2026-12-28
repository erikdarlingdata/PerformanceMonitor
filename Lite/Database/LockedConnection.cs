/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;

namespace PerformanceMonitorLite.Database;

/// <summary>
/// Wraps a DuckDBConnection with a read or write lock released on dispose, so an operation holds the lock for its whole
/// duration and CHECKPOINT or compaction cannot reorganize the file under an active connection.
/// </summary>
public sealed class LockedConnection : IDisposable, IAsyncDisposable
{
    private readonly DuckDBConnection _connection;
    private readonly IDisposable _lock;
    private readonly Action? _commandCreated;
    private readonly CancellationToken _scope;
    private readonly CancellationTokenRegistration _scopeStop;

    /* Guards the fields below, and holds the connection open while an interrupt is sent. Never held across a statement: the UI thread takes it. */
    private readonly object _stopGate = new();
    private readonly HashSet<DuckDBCommand> _liveCommands = new();
    private Timer? _interruptAgain;
    private bool _disposed;

    private static readonly TimeSpan InterruptInterval = TimeSpan.FromMilliseconds(50);

    /// <param name="commandCreated">Test seam (#9195): called once per command this connection creates, so a test can count the
    /// statements a read issues without timing it. Null in the shipped app.</param>
    /// <param name="scope">#11847: the refresh pass's token the read opened under (<c>ReadScope</c>). When it fires, the
    /// connection's commands are interrupted until they are disposed, and it creates no more. <c>default</c> (no scope) registers nothing.</param>
    public LockedConnection(DuckDBConnection connection, IDisposable @lock, Action? commandCreated = null, CancellationToken scope = default)
    {
        _connection = connection;
        _lock = @lock;
        _commandCreated = commandCreated;
        _scope = scope;
        if (scope.CanBeCanceled)
        {
            _scopeStop = scope.Register(static state => ((LockedConnection)state!).Stop(), this);
        }
    }

    /// <summary>
    /// The wrapped connection, for a read that runs a transaction on it while this wrapper holds the lock (#11245: the regressions
    /// read builds its <see cref="QueryStoreReducedSource"/> inside one). Commands still come from <see cref="CreateCommand"/>.
    /// </summary>
    internal DuckDBConnection Connection => _connection;

    /// <summary>
    /// Creates a command on the underlying connection.
    /// This is the only method callers need.
    /// </summary>
    /// <exception cref="OperationCanceledException">The scope was stopped, so the read's next statement must not run (#13933).</exception>
    public DuckDBCommand CreateCommand()
    {
        _commandCreated?.Invoke();
        if (!_scope.CanBeCanceled)
        {
            return _connection.CreateCommand();
        }

        lock (_stopGate)
        {
            _scope.ThrowIfCancellationRequested();
            var command = _connection.CreateCommand();
            _liveCommands.Add(command);
            command.Disposed += (_, _) => Release(command);
            return command;
        }
    }

    /// <summary>
    /// #11847: the scope's cancel interrupts the running statement, so a superseded read releases the read lock. DuckDB clears the
    /// interrupt when a statement begins, so it is sent again until no command is left (#13933). Runs inside the canceller's
    /// Cancel() call, on the UI thread for the coordinator's.
    /// </summary>
    private void Stop()
    {
        lock (_stopGate)
        {
            if (_disposed || _liveCommands.Count == 0)
            {
                return;
            }

            _interruptAgain = new Timer(static state => ((LockedConnection)state!).Interrupt(), this, InterruptInterval, InterruptInterval);
        }

        Interrupt();
    }

    /// <summary>Interrupts the connection's statement while a command of this connection is alive. Never throws: it runs in the canceller's
    /// call or on a timer thread.</summary>
    private void Interrupt()
    {
        lock (_stopGate)
        {
            try
            {
                /* The interrupt is the connection's, so one command's Cancel is enough. */
                _liveCommands.FirstOrDefault()?.Cancel();
            }
            catch (Exception)
            {
                /* A connection that is no longer open has no statement to stop. */
            }
        }
    }

    private void Release(DuckDBCommand command)
    {
        lock (_stopGate)
        {
            if (_liveCommands.Remove(command) && _liveCommands.Count == 0)
            {
                EndInterrupts();
            }
        }
    }

    private void EndInterrupts()
    {
        _interruptAgain?.Dispose();
        _interruptAgain = null;
    }

    public void Dispose()
    {
        if (!TryBeginDispose()) return;
        _connection.Dispose();
        _lock.Dispose();
    }

    public async ValueTask DisposeAsync()
    {
        if (!TryBeginDispose()) return;
        await _connection.DisposeAsync();
        _lock.Dispose();
    }

    /// <summary>Ends the interrupts before the connection goes, so a late stop never reaches a closed connection. False when already disposed.</summary>
    private bool TryBeginDispose()
    {
        lock (_stopGate)
        {
            if (_disposed) return false;
            _disposed = true;
            _liveCommands.Clear();
            EndInterrupts();
        }

        /* Outside the gate: this waits for a stop that is running, and that stop takes the gate. */
        _scopeStop.Dispose();
        return true;
    }
}
