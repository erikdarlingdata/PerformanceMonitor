/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Diagnostics;
using System.IO;
using System.Net.Sockets;
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Opens the PostgreSQL connection of a login the service signs in as for one action (#10242): the remediation login and the hypothetical-index
/// login. An open that fails with a transport error is opened once more inside the same connect budget. It lives in this assembly because both
/// callers reference it, and the service names the remediation assembly in only two classes (#7109).
/// <para>A sign-in that is reset before the server's last sign-in message is read loses the server's reply, and the reply can be the answer the
/// caller reports, such as a refusal of CONNECT on a database the login may not open. Npgsql tries once more on its own (it drops GSS encryption
/// and signs in again), so an open fails with that transport error only when both of its attempts lose the reply. The second open here covers that
/// case. An open runs no statement, so opening again repeats nothing.</para>
/// </summary>
public static class PostgresConnectionOpen
{
    /// <summary>
    /// Opens <paramref name="connection"/>. When the first open fails with a transport error (see <see cref="IsTransportFailure"/>) and the
    /// connection's connect budget (its <c>Timeout</c>) is not used up, it opens the same connection once more with the same connection string, and
    /// the second open ends when what is left of the budget ends. The second open's error is the one thrown, whatever it is, so a server's own
    /// answer (a <see cref="PostgresException"/>) or a sign-in rule refusal reaches the caller as it is, and a second lost reply is reported as
    /// the lost connection it is. A caller's cancellation is never retried. Every other failure is thrown as it is.
    /// </summary>
    public static async Task OpenAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(connection);
        var started = Stopwatch.GetTimestamp();
        try
        {
            await connection.OpenAsync(ct);
        }
        catch (NpgsqlException first) when (IsTransportFailure(first) && !ct.IsCancellationRequested)
        {
            using var budget = CancellationTokenSource.CreateLinkedTokenSource(ct);
            if (connection.ConnectionTimeout > 0)
            {
                var remaining = TimeSpan.FromSeconds(connection.ConnectionTimeout) - Stopwatch.GetElapsedTime(started);
                if (remaining <= TimeSpan.Zero)
                    throw;
                budget.CancelAfter(remaining);
            }

            try
            {
                await connection.OpenAsync(budget.Token);
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
                /* The budget ended during the second open: the failure that led to it is the one to report. */
                ExceptionDispatchInfo.Capture(first).Throw();
            }
        }
    }

    /// <summary>
    /// True for an open that failed because the connection was lost: an <see cref="NpgsqlException"/> that is not the server's own answer (a
    /// <see cref="PostgresException"/>) and whose cause chain holds an <see cref="IOException"/> or a <see cref="SocketException"/>. A cancellation
    /// or a timeout anywhere in the chain is not one. A sign-in rule refusal raised by Npgsql itself has no cause, so it is not one either.
    /// </summary>
    internal static bool IsTransportFailure(NpgsqlException ex)
    {
        if (ex is PostgresException)
            return false;
        for (var cause = ex.InnerException; cause is not null; cause = cause.InnerException)
        {
            if (cause is OperationCanceledException or TimeoutException)
                return false;
            if (cause is IOException or SocketException)
                return true;
        }

        return false;
    }
}
