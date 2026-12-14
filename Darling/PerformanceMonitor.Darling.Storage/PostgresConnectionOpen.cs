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
/// <para>The connect budget is the connection's <c>Timeout</c>, counted from the start of the first open. The first open runs under the caller's
/// token and Npgsql's own connect timeout, as an unwrapped open does, and the check's initializer statement inside it is bounded by that token
/// and by its command timeout. The second open gets what is left of the budget: it runs under a token that ends at the budget, which ends the
/// connect, the TLS handshake, the sign-in reads and the initializer statement. Npgsql reads the server's answer to the request for TLS (and to
/// the request for GSS encryption) under its connect timeout only, which no token ends. The entry point that takes a connection string
/// (<see cref="OpenAsync(string, ILogger, TimeProvider, CancellationToken)"/>) makes the connection and owns it, and runs the second open with
/// that timeout set to the seconds left, rounded up, so those two reads end by the budget, or up to just under a second past it (5.5 s left
/// gives a timeout of 6 s, and 200 ms left gives 1 s). It builds the second open's string from the
/// string it was given and never reads one back from the connection, because Npgsql drops the password from the string of a connection once it
/// has been opened. The entry point that takes a connection a data source made (<see cref="OpenAsync(NpgsqlConnection, ILogger, TimeProvider, CancellationToken)"/>)
/// cannot give it another connection string without losing the data source's physical-connection initializer, so there the second open keeps the
/// data source's own timeout for those two reads: a server that accepts the second open and never answers the request for TLS ends it one full
/// connect timeout after it starts, which is up to the budget plus that timeout after the first open started. Whichever ends the second open,
/// the call reports the first error.</para>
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

    /// <summary>
    /// Opens <paramref name="connection"/>, a connection a data source made, as <see cref="OpenAsync(NpgsqlConnection, ILogger, TimeProvider, CancellationToken)"/>
    /// does, with no log and the system clock.
    /// </summary>
    public static Task OpenAsync(NpgsqlConnection connection, CancellationToken ct) =>
        OpenAsync(connection, null, null, ct);

    /// <summary>
    /// Opens <paramref name="connection"/>, a connection a data source made (the check's), and keeps the data source's own connect timeout for the
    /// second open, so its physical-connection initializer stays part of it. The rules of the first open, of the second open and of the error that
    /// is reported are those of <see cref="OpenAsync(string, ILogger, TimeProvider, CancellationToken)"/>, which describes them. This entry never
    /// replaces the connection's string, so a connection a caller made from a connection string signs in on the second open with the settings
    /// it was made with, never with a string read back from it, and keeps its connect timeout: only the entry that takes a string retimes.
    /// </summary>
    /// <param name="connection">The connection to open. The caller owns it.</param>
    /// <param name="logger">Receives the warning for a first error that the second open got past. Null for none.</param>
    /// <param name="clock">The clock the budget is measured on and its end is timed by. Null for the system clock; a test passes its own so it never waits.</param>
    /// <param name="ct">The caller's cancellation.</param>
    public static Task OpenAsync(NpgsqlConnection connection, ILogger? logger, TimeProvider? clock, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(connection);
        return OpenCoreAsync(connection, null, logger, clock ?? TimeProvider.System, ct);
    }

    /// <summary>
    /// Makes a connection from <paramref name="connectionString"/>, opens it, and returns it open (the caller owns and disposes it; a connection
    /// whose open fails is disposed here). When the first open fails with a transport error (see <see cref="IsTransportFailure"/>) and the
    /// connection's connect budget (its <c>Timeout</c>, counted from the start of the first open) is not used up, it opens the same connection
    /// once more, and the second open ends when what is left of the budget ends: when that end is a cancellation (bare, or wrapped by Npgsql) or
    /// Npgsql's own connect timeout, the first error is the one thrown. Any other failure of the second open is the one thrown, however late it
    /// arrives, so a server's own answer (a <see cref="PostgresException"/>) or a sign-in rule refusal reaches the caller as it is, and a second
    /// lost reply is reported as the lost connection it is. A caller's cancellation is never retried and is the cancellation that reaches the
    /// caller. When the second open succeeds, the first error is logged once as a warning with the server it was for. The second open runs with its
    /// connect <c>Timeout</c> set to the seconds left of the budget, rounded up, so Npgsql's reads of the answers to the requests for encryption,
    /// which no token ends, end by the budget (or up to just under a second past it). The shortened timeout is in the string of this connection
    /// only, never in the caller's string, and it stays on the connection for its life, so <c>ConnectionTimeout</c> and a reopen of the same
    /// object read it. Nothing in the product reads <c>ConnectionTimeout</c> after the open, and after the open Npgsql reads a connection's timeout
    /// in one place only: the connect of the cancel request it sends for a command that is cancelled or times out. That connect is bounded by it
    /// too, at most the caller's timeout and at least one second, so when the first open spent most of the budget, the connection this entry
    /// returns has a short timeout for its life and so does every cancel request connect it makes. A cancel request that does not connect in time
    /// is swallowed, and Npgsql then cancels on the client side instead: that breaks the connection and does not ask the server to stop the
    /// statement. The string of the second open is made from
    /// <paramref name="connectionString"/>, which holds the password, and not read back from the connection. This entry is for a monitored
    /// target's login only (the remediation login's string), never for the store: it makes its connection from the string it is given and
    /// pins nothing, where every store connection pins its session time zone to UTC. The connection is made by
    /// <see cref="PostgresTlsChainPolicy.CreateConnection"/>, so both opens run the chain policy: the callback is a property of the connection,
    /// and the retimed string the second open sets does not clear it.
    /// </summary>
    /// <param name="connectionString">The connection string to open, as the caller built it.</param>
    /// <param name="logger">Receives the warning for a first error that the second open got past. Null for none.</param>
    /// <param name="clock">The clock the budget is measured on and its end is timed by. Null for the system clock; a test passes its own so it never waits.</param>
    /// <param name="ct">The caller's cancellation.</param>
    public static async Task<NpgsqlConnection> OpenAsync(string connectionString, ILogger? logger, TimeProvider? clock, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(connectionString);
        var connection = PostgresTlsChainPolicy.CreateConnection(connectionString);
        try
        {
            await OpenCoreAsync(connection, connectionString, logger, clock ?? TimeProvider.System, ct);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }

    /// <summary>
    /// The open both entry points run. <paramref name="retimeFrom"/> is the connection string the second open's string is made from, with its
    /// connect <c>Timeout</c> set to the seconds left of the budget, or null to leave the connection's string and its timeout as they are.
    /// </summary>
    private static async Task OpenCoreAsync(NpgsqlConnection connection, string? retimeFrom, ILogger? logger, TimeProvider time, CancellationToken ct)
    {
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
                    if (retimeFrom is not null)
                        connection.ConnectionString = WithTimeout(retimeFrom, remaining);
                }

                try
                {
                    s_openToken.Value = token;
                    await connection.OpenAsync(token);
                }
                catch (Exception second) when (!ct.IsCancellationRequested && budgetLength > TimeSpan.Zero && IsBudgetEnd(second))
                {
                    /* The budget ended during the second open, by its token or by Npgsql's connect timeout, so the failure that led to it is the
                       one to report. A server's answer or a refusal that arrives after the budget is not the budget's end and reaches the caller.
                       The second open's own exception is not thrown, so its type and message are logged: they say which step the budget ended. */
                    logger?.LogDebug(
                        "The second open of the PostgreSQL connection to {Server} ended with the connect budget ({ErrorType}: {Error}). Its connect timeout was {Timeout} s. The first error is reported.",
                        ServerOf(connection), second.GetType().Name, second.Message, connection.ConnectionTimeout);
                    ExceptionDispatchInfo.Capture(first).Throw();
                }

                logger?.LogWarning(
                    "Opening the PostgreSQL connection to {Server} lost its connection ({Error}). The second open succeeded.",
                    ServerOf(connection), first.Message);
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
    /// <paramref name="connectionString"/> with its connect <c>Timeout</c> set to <paramref name="remaining"/> in whole seconds, rounded up, and every
    /// other key as it was. <paramref name="remaining"/> is above zero (the one caller has already ended the call when it is not), and the ceiling of
    /// a positive number of seconds is at least one, so the result is never the zero that means no timeout.
    /// </summary>
    internal static string WithTimeout(string connectionString, TimeSpan remaining) =>
        new NpgsqlConnectionStringBuilder(connectionString) { Timeout = (int)Math.Ceiling(remaining.TotalSeconds) }.ConnectionString;

    /// <summary>
    /// The host and port of the connection string of <paramref name="connection"/>. <see cref="NpgsqlConnection.Host"/> and
    /// <see cref="NpgsqlConnection.Port"/> are empty and 0 until a connection has been made, so they cannot name the server of an open that
    /// failed. Only these two values leave the method, so no password and no other key reaches a log.
    /// </summary>
    private static string ServerOf(NpgsqlConnection connection)
    {
        var settings = new NpgsqlConnectionStringBuilder(connection.ConnectionString);
        return $"{settings.Host}:{settings.Port}";
    }

    /// <summary>
    /// True when the second open ended because the budget did: a cancellation (the budget's token, bare or wrapped by Npgsql) or Npgsql's own
    /// connect timeout. A server's answer (a <see cref="PostgresException"/>) and a refusal Npgsql raises by itself are not the budget's end, however
    /// late they arrive.
    /// </summary>
    private static bool IsBudgetEnd(Exception ex)
    {
        if (ex is OperationCanceledException or TimeoutException)
            return true;
        for (var cause = ex.InnerException; cause is not null; cause = cause.InnerException)
        {
            if (cause is OperationCanceledException or TimeoutException)
                return true;
        }

        return false;
    }

    /// <summary>
    /// True for an open that failed because the connection was lost after it was made: an <see cref="NpgsqlException"/> that is not the server's own
    /// answer (a <see cref="PostgresException"/>) and whose cause chain holds an <see cref="IOException"/> or a <see cref="SocketException"/> of the
    /// reset family (reset, aborted, network reset, shut down, disconnecting). The chain is read from the outside in and the first cause that is
    /// one of those, or a timeout or a cancellation, decides. An <see cref="IOException"/> is a lost connection even when it wraps a socket
    /// timeout, because a read or a write on a connection that exists went silent. A timeout or a cancellation only wins when it comes before an
    /// <see cref="IOException"/> in the chain. A refused or unreachable connect, a failed name lookup and a socket that timed out with no
    /// <see cref="IOException"/> around it never made a connection that could lose a reply, so a second open would fail the same way and they are
    /// not one. A sign-in rule refusal raised by Npgsql itself has no cause, so it is not one either.
    /// </summary>
    internal static bool IsTransportFailure(NpgsqlException ex)
    {
        if (ex is PostgresException)
            return false;
        for (var cause = ex.InnerException; cause is not null; cause = cause.InnerException)
        {
            if (cause is OperationCanceledException or TimeoutException)
                return false;
            if (cause is IOException)
                return true;
            if (cause is SocketException socket)
                return socket.SocketErrorCode is SocketError.ConnectionReset or SocketError.ConnectionAborted or SocketError.NetworkReset
                    or SocketError.Shutdown or SocketError.Disconnecting;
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
