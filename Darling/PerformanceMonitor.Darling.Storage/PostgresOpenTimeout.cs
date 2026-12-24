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
/// The one test for "this store open ran out of time" (#5016). Npgsql 10.0.3 carries a <see cref="TimeoutException"/> or a
/// <see cref="SocketError.TimedOut"/> somewhere in the chain, and no outer type or message says so (a server reset reads the
/// same). The chain is walked as <see cref="PostgresTransportFault"/> walks it. A <see cref="PostgresException"/>, an
/// <see cref="OperationCanceledException"/> and every other failure answer false.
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
    /// True when a driver failure came only after the open used its whole <c>Timeout</c>: the driver's timer can tear the socket
    /// down, leaving an <see cref="NpgsqlException"/> no shape rule sees. Never for a <see cref="PostgresException"/>, a cancelled
    /// caller (<paramref name="callerCancelled"/>) or an early failure. A nested <see cref="OperationCanceledException"/> does not
    /// exclude it: that is the driver's timer. Used beside <see cref="IsTimedOutOpen"/>, not instead of it.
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
