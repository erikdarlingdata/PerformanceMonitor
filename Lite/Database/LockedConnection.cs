/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;

namespace PerformanceMonitorLite.Database;

/// <summary>
/// Wraps a DuckDBConnection with a lock (read or write) that is released when the connection is disposed.
/// Ensures operations hold the lock for their entire duration, preventing CHECKPOINT or compaction
/// from reorganizing the database file while the connection is active.
/// </summary>
public sealed class LockedConnection : IDisposable, IAsyncDisposable
{
    private readonly DuckDBConnection _connection;
    private readonly IDisposable _lock;
    private readonly Action? _commandCreated;
    private readonly CancellationToken _scope;
    private readonly List<CancellationTokenRegistration> _registrations = new();
    private bool _disposed;

    /// <param name="commandCreated">Test seam (#9195): called once per command this connection creates, so a test can count the
    /// statements a read issues without timing it. Null in the shipped app.</param>
    /// <param name="scope">#11847: the refresh pass's token the read opened under (<c>ReadScope</c>). Every command this connection
    /// creates is interrupted when it fires. <c>default</c> (no scope) registers nothing.</param>
    public LockedConnection(DuckDBConnection connection, IDisposable @lock, Action? commandCreated = null, CancellationToken scope = default)
    {
        _connection = connection;
        _lock = @lock;
        _commandCreated = commandCreated;
        _scope = scope;
    }

    /// <summary>
    /// The wrapped connection, for a read that runs a transaction on it while this wrapper holds the lock (#11245: the regressions
    /// read builds its <see cref="QueryStoreReducedSource"/> inside one). Commands the read's own statement runs still come from
    /// <see cref="CreateCommand"/>.
    /// </summary>
    internal DuckDBConnection Connection => _connection;

    /// <summary>
    /// Creates a command on the underlying connection.
    /// This is the only method callers need — all 50 call sites use CreateCommand() exclusively.
    /// </summary>
    public DuckDBCommand CreateCommand()
    {
        _commandCreated?.Invoke();
        var command = _connection.CreateCommand();
        if (_scope.CanBeCanceled)
        {
            /* #11847: the scope's cancel reaches the statement the command is running, through duckdb_interrupt, so a superseded pass's
               read stops and releases the read lock instead of running to the end. The registration is released with the command. */
            var registration = _scope.Register(static state =>
            {
                try
                {
                    ((DuckDBCommand)state!).Cancel();
                }
                catch (Exception)
                {
                    /* The callback runs inside the canceller's Cancel() call (the coordinator's, on the UI thread). A command that was
                       disposed or has nothing running must not turn that call into a throw. */
                }
            }, command);
            lock (_registrations)
            {
                _registrations.Add(registration);
            }

            command.Disposed += (_, _) => registration.Dispose();
        }

        return command;
    }

    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;
        ReleaseRegistrations();
        _connection.Dispose();
        _lock.Dispose();
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;
        ReleaseRegistrations();
        await _connection.DisposeAsync();
        _lock.Dispose();
    }

    /// <summary>#11847: a command's registration is released with the command, and whatever a command that never raised
    /// <c>Disposed</c> left is released here, before the connection goes, so a late cancel never reaches a closed connection.</summary>
    private void ReleaseRegistrations()
    {
        lock (_registrations)
        {
            foreach (var registration in _registrations)
            {
                registration.Dispose();
            }

            _registrations.Clear();
        }
    }
}
