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
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Opens the PostgreSQL connection of a login the service signs in as for one action (#10242): the remediation login and the hypothetical-index
/// login. An open that fails with a transport error is opened once more inside the same connect budget. It lives in this assembly because both
/// callers reference it, and the service names the remediation assembly in only two classes (#7109). It also holds the one test of a sign-in rule
/// refusal (<see cref="IsSignInRuleRefusal"/>) both callers use.
/// <para>A sign-in that is reset before the server's last sign-in message is read loses the server's reply, and the reply can be the answer the
/// caller reports, such as a refusal of CONNECT on a database the login may not open. Npgsql tries once more on its own (it drops GSS encryption
/// and signs in again), so an open fails with that transport error only when both of its attempts lose the reply. The second open here covers that
/// case. It repeats only the sign-in: the remediation open runs no statement. The check's data source runs one read of search_path per physical
/// connection (its physical-connection initializer), which runs again on the second open, is read-only, and is bounded by the open's own token
/// (<see cref="CurrentOpenToken"/>).</para>
/// <para>The connect budget is the connection's <c>Timeout</c>. Every step of an open that watches a cancellation token ends at the budget: the
/// connect, the request for TLS, the TLS handshake, the sign-in reads and the initializer. Npgsql reads the server's answer to the request for
/// TLS under its own connect timeout only, which each open starts afresh, so a server that accepts the connection and never answers that request
/// ends the second open by that timeout. The call then reports the first error, as it does for every other end of the budget.</para>
/// </summary>
public static class PostgresConnectionOpen
{
    private static readonly AsyncLocal<CancellationToken> s_openToken = new();

    /// <summary>
    /// The cancellation token of the open that <see cref="OpenAsync(NpgsqlConnection, CancellationToken)"/> is running on this flow, which is the
    /// caller's token for the first open and the budget's for the second. It is <see cref="CancellationToken.None"/> outside such an open. A
    /// physical-connection initializer runs inside the open and has no token of its own, so it runs its statement under this one.
    /// </summary>
    public static CancellationToken CurrentOpenToken => s_openToken.Value;

    /// <summary>Opens <paramref name="connection"/> as <see cref="OpenAsync(NpgsqlConnection, ILogger, TimeProvider, CancellationToken)"/> does, with no log and the system clock.</summary>
    public static Task OpenAsync(NpgsqlConnection connection, CancellationToken ct) =>
        OpenAsync(connection, null, null, ct);

    /// <summary>
    /// Opens <paramref name="connection"/>. When the first open fails with a transport error (see <see cref="IsTransportFailure"/>) and the
    /// connection's connect budget (its <c>Timeout</c>) is not used up, it opens the same connection once more with the same connection string, and
    /// the second open ends when what is left of the budget ends: whatever it fails with after that, including an exception that wraps the
    /// budget's cancellation, the first error is the one thrown. Before the budget ends, the second open's error is the one thrown, whatever it
    /// is, so a server's own answer (a <see cref="PostgresException"/>) or a sign-in rule refusal reaches the caller as it is, and a second lost
    /// reply is reported as the lost connection it is. A caller's cancellation is never retried. Every other failure is thrown as it is. When the
    /// second open succeeds, the first error is logged once as a warning with the server it was for.
    /// </summary>
    /// <param name="connection">The connection to open.</param>
    /// <param name="logger">Receives the warning for a first error that the second open got past. Null for none.</param>
    /// <param name="clock">The clock the budget is measured on and its end is timed by. Null for the system clock; a test passes its own so it never waits.</param>
    /// <param name="ct">The caller's cancellation.</param>
    public static async Task OpenAsync(NpgsqlConnection connection, ILogger? logger, TimeProvider? clock, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(connection);
        var time = clock ?? TimeProvider.System;
        var started = time.GetTimestamp();
        try
        {
            s_openToken.Value = ct;
            await connection.OpenAsync(ct);
        }
        catch (NpgsqlException first) when (IsTransportFailure(first) && !ct.IsCancellationRequested)
        {
            var budgetLength = connection.ConnectionTimeout > 0 ? TimeSpan.FromSeconds(connection.ConnectionTimeout) : TimeSpan.Zero;
            CancellationTokenSource? timer = null;
            CancellationTokenSource? linked = null;
            try
            {
                var token = ct;
                if (budgetLength > TimeSpan.Zero)
                {
                    var remaining = budgetLength - time.GetElapsedTime(started);
                    if (remaining <= TimeSpan.Zero)
                        throw;
                    timer = new CancellationTokenSource(remaining, time);
                    linked = CancellationTokenSource.CreateLinkedTokenSource(ct, timer.Token);
                    token = linked.Token;
                }

                try
                {
                    s_openToken.Value = token;
                    await connection.OpenAsync(token);
                }
                catch (Exception second) when (second is not PostgresException
                    && !ct.IsCancellationRequested
                    && budgetLength > TimeSpan.Zero
                    && (token.IsCancellationRequested || time.GetElapsedTime(started) >= budgetLength))
                {
                    /* The budget ended during the second open, so the failure that led to it is the one to report, whether the second open ended
                       by the budget's cancellation (bare, or wrapped by Npgsql) or by Npgsql's own connect timeout. */
                    ExceptionDispatchInfo.Capture(first).Throw();
                }

                logger?.LogWarning(
                    "Opening the PostgreSQL connection to {Server} lost its connection ({Error}). The second open succeeded.",
                    $"{connection.Host}:{connection.Port}", first.Message);
            }
            finally
            {
                linked?.Dispose();
                timer?.Dispose();
            }
        }
        finally
        {
            s_openToken.Value = default;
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

    /// <summary>
    /// Npgsql's own refusals of a sign-in the connection string rules out: the server asked for a method other than SCRAM-SHA-256
    /// (<c>RequireAuth</c>), offered SCRAM without channel binding when it is required (<c>ChannelBinding=Require</c>), or answered the request
    /// for TLS with no, which is what a server without TLS does. Npgsql raises each as a plain <see cref="NpgsqlException"/> with no cause, so the
    /// text is what tells them apart from other connection failures. A server's own answer (a <see cref="PostgresException"/>) is never one. The
    /// remediation open and the hypothetical-index check's open both use this test.
    /// </summary>
    public static bool IsSignInRuleRefusal(NpgsqlException ex) =>
        ex is not PostgresException
        && ex.InnerException is null
        && (ex.Message.Contains("authentication method is not allowed", StringComparison.Ordinal)
            || ex.Message.Contains(nameof(ChannelBinding), StringComparison.Ordinal)
            || ex.Message.Contains("No SSL enabled connection", StringComparison.Ordinal));
}
