/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Net.Sockets;
using Npgsql;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The one predicate for "is this store fault worth another attempt": a transport fault (socket reset, stream failure,
/// client deadline), not an answer from a working server.
/// <para>A <see cref="PostgresException"/> anywhere in the chain is never one: the server replied (including its own
/// <c>statement_timeout</c>, 57014), so a retry gets the same answer and hides an actionable error.</para>
/// <para>Shared by <see cref="DarlingCollectorRunner"/>'s store write and <see cref="DarlingManagedPostgres"/>'s first-connection
/// loop. Their retry policies differ, the question does not.</para>
/// <para>The chain is walked because Npgsql wraps <see cref="TimeoutException"/> and <see cref="IOException"/> inside
/// <see cref="NpgsqlException"/>.</para>
/// </summary>
internal static class PostgresTransportFault
{
    /// <summary>
    /// True when <paramref name="exception"/> is a transport-level fault. The <see cref="PostgresException"/> test comes
    /// first at every level, so a server reply wrapped in transport machinery answers false.
    /// </summary>
    internal static bool IsTransportFault(Exception exception)
    {
        for (var current = exception; current is not null; current = current.InnerException)
        {
            if (current is PostgresException)
            {
                return false;
            }

            if (current is SocketException or IOException or TimeoutException)
            {
                return true;
            }
        }

        return exception is NpgsqlException;
    }

    /// <summary>
    /// True when the fault says the connection itself is gone (#13142): a socket or stream failure, or the server ending the session
    /// (57P01, 57P02, 57P05, class 08). False for a client deadline, which already waited, and for every other server answer.
    /// </summary>
    internal static bool IsConnectionGone(Exception exception)
    {
        for (var current = exception; current is not null; current = current.InnerException)
        {
            if (current is PostgresException answer)
            {
                return answer.SqlState is PostgresErrorCodes.AdminShutdown or PostgresErrorCodes.CrashShutdown or "57P05"
                    || answer.SqlState.StartsWith("08", StringComparison.Ordinal);
            }

            if (current is TimeoutException)
            {
                return false;
            }
        }

        return exception is NpgsqlException or IOException or SocketException;
    }
}
