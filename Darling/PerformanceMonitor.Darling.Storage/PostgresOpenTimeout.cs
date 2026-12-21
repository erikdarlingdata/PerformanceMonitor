/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Net.Sockets;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The one test for "this store open ran out of time" (#5016). Every timed-out open in Npgsql 10.0.3 carries a
/// <see cref="TimeoutException"/> (or a <see cref="SocketError.TimedOut"/> socket error) somewhere in its chain: a startup
/// read or write, the GSS step (two levels down), a spent budget shared with the retry without GSS, a TCP connect or DNS
/// lookup, a pool wait, and the data source's first-time setup (a bare <see cref="TimeoutException"/>). No outer type or
/// message says so, because "Exception while reading from stream" also covers a server reset, so the chain is walked as
/// <see cref="PostgresTransportFault"/> walks it.
/// A <see cref="PostgresException"/> (the backend answered), an <see cref="OperationCanceledException"/> (the driver turns
/// its own timer's cancellation into a <see cref="TimeoutException"/> first) and every other failure (refused, reset,
/// <see cref="System.IO.EndOfStreamException"/>, authentication, unresolved name) answer false.
/// </summary>
internal static class PostgresOpenTimeout
{
    /// <summary>
    /// True when <paramref name="exception"/>, the exception a store open threw, means the open ran out of time.
    /// The chain is walked from the outside in, and the first <see cref="PostgresException"/> or
    /// <see cref="OperationCanceledException"/> answers false before any deeper level is read.
    /// </summary>
    internal static bool IsTimedOutOpen(Exception exception)
    {
        for (var current = exception; current is not null; current = current.InnerException)
        {
            switch (current)
            {
                case PostgresException:
                case OperationCanceledException:
                    return false;
                case TimeoutException:
                case SocketException { SocketErrorCode: SocketError.TimedOut }:
                    return true;
            }
        }

        return false;
    }

    /// <summary>How much earlier than the configured <c>Timeout</c> a failure may land and still count as the timeout
    /// (timer granularity and scheduling).</summary>
    internal static readonly TimeSpan ClockSlack = TimeSpan.FromMilliseconds(100);

    /// <summary>
    /// True when a driver failure came only after the open had used its whole <c>Timeout</c>. The driver's own timer can tear
    /// the socket down under a read, so the failure is an <see cref="NpgsqlException"/> over an aborted or interrupted socket
    /// that no shape rule sees, but the clock does. A <see cref="PostgresException"/> in the chain, a cancelled caller or a
    /// failure well before the timeout is never a timed-out open. A nested <see cref="OperationCanceledException"/> is not an
    /// exclusion: the caller's cancellation is <paramref name="callerCancelled"/>, so a nested one is the driver's timer.
    /// Used beside <see cref="IsTimedOutOpen"/>, not instead of it.
    /// </summary>
    internal static bool IsTimedOutByClock(Exception exception, TimeSpan elapsed, TimeSpan timeout, bool callerCancelled)
    {
        if (callerCancelled || exception is not NpgsqlException || timeout <= TimeSpan.Zero || elapsed + ClockSlack < timeout)
        {
            return false;
        }

        for (var current = exception; current is not null; current = current.InnerException)
        {
            if (current is PostgresException)
            {
                return false;
            }
        }

        return true;
    }
}
