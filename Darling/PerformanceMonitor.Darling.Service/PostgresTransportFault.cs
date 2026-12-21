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
/// The one predicate behind every "is this store fault worth another attempt" decision: a transport-level fault (socket
/// reset, stream failure, client-side deadline) rather than a definitive answer from a working server.
///
/// <para>A <see cref="PostgresException"/> anywhere in the chain is never a transport fault. The backend received the
/// statement and replied (duplicate key, missing relation, a full disk, or its own <c>statement_timeout</c> at SQLSTATE
/// 57014), an identical second attempt gets the identical answer, and re-attempting past a SQLSTATE hides an actionable
/// error.</para>
///
/// <para>Two callers share it: <see cref="DarlingCollectorRunner"/>'s store write re-attempts once on a fresh connection,
/// and <see cref="DarlingManagedPostgres"/>'s first-connection loop re-attempts six times with a two-second pause. The
/// policies differ and the question does not, so one copy keeps them from disagreeing.</para>
///
/// <para>The chain is walked because Npgsql wraps: a client-side command deadline arrives as an
/// <see cref="NpgsqlException"/> whose inner exception is a <see cref="TimeoutException"/>, and a lost connection wraps an
/// <see cref="IOException"/>. Both render as "Exception while reading from stream", so neither the outermost type nor the
/// message tells them apart from a server reply.</para>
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
}
