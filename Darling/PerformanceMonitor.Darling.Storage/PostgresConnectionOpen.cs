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
/// Opens the PostgreSQL connection of a login the service signs in as for one action (#10242): the remediation login and the hypothetical-index login. An open
/// that fails with a transport error is opened once more inside the same connect budget. It lives in this assembly because both callers reference it and the
/// service names the remediation assembly in only two classes (#7109). It also holds the sign-in rule refusal test (<see cref="IsSignInRuleRefusal"/>).
/// <para>A sign-in reset before the server's last sign-in message is read loses the server's reply, which can be the answer the caller reports, such as a
/// refusal of CONNECT. Npgsql retries once on its own (dropping GSS encryption), so an open fails with that transport error only when both attempts lose the
/// reply. The second open here repeats only the sign-in. The check's data source runs one read of search_path per physical connection (its initializer),
/// which runs again, is read-only, and is bounded by the open's own token (<see cref="CurrentOpenToken"/>).</para>
/// <para>The connect budget is the connection's <c>Timeout</c>, counted from the start of the first open. The first open runs under the caller's token and
/// Npgsql's connect timeout. The second runs under a token that ends at the budget, which ends the connect, TLS handshake, sign-in reads and initializer
/// statement. Npgsql reads the answer to the TLS and GSS requests under its connect timeout only, which no token ends. So the entry point that takes a
/// connection string (<see cref="OpenAsync(string, ILogger, TimeProvider, CancellationToken)"/>) sets the second open's timeout to the seconds left, rounded
/// up (5.5 s left gives 6 s), so those reads end by the budget or just under a second past it. It builds that string from the one it was given, because
/// Npgsql drops the password from a connection's string once opened. The entry point that takes a data source's connection
/// (<see cref="OpenAsync(NpgsqlConnection, ILogger, TimeProvider, CancellationToken)"/>) cannot change the string without losing the initializer, so its
/// second open keeps the data source's timeout: a server that never answers the TLS request ends it up to the budget plus one connect timeout after the first
/// open started. Whichever ends the second open, the call reports the first error.</para>
/// </summary>
public static class PostgresConnectionOpen
{
    private static readonly AsyncLocal<CancellationToken> s_openToken = new();

    /// <summary>
    /// The cancellation token of the open that <see cref="OpenAsync(NpgsqlConnection, CancellationToken)"/> is running on this flow: the caller's token for the
    /// first open and the budget's for the second, <see cref="CancellationToken.None"/> outside an open. A physical-connection initializer has no token of its
    /// own, so it runs its statement under this one.
    /// </summary>
    public static CancellationToken CurrentOpenToken => s_openToken.Value;

    /// <summary>
    /// Opens <paramref name="connection"/>, a connection a data source made, as <see cref="OpenAsync(NpgsqlConnection, ILogger, TimeProvider, CancellationToken)"/>
    /// does, with no log and the system clock.
    /// </summary>
    public static Task OpenAsync(NpgsqlConnection connection, CancellationToken ct) =>
        OpenAsync(connection, null, null, ct);

    /// <summary>
    /// Opens <paramref name="connection"/>, a connection a data source made (the check's), and keeps the data source's connect timeout for the second open so its
    /// physical-connection initializer stays part of it. The rules are those of <see cref="OpenAsync(string, ILogger, TimeProvider, CancellationToken)"/>. This
    /// entry never replaces the connection's string, so only the entry that takes a string retimes.
    /// </summary>
    /// <param name="connection">The connection to open. The caller owns it.</param>
    /// <param name="logger">Receives the warning for a first error that the second open got past. Null for none.</param>
    /// <param name="clock">The clock the budget is measured on and its end is timed by. Null for the system clock, a test passes its own so it never waits.</param>
    /// <param name="ct">The caller's cancellation.</param>
    public static Task OpenAsync(NpgsqlConnection connection, ILogger? logger, TimeProvider? clock, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(connection);
        return OpenCoreAsync(connection, null, logger, clock ?? TimeProvider.System, ct);
    }

    /// <summary>
    /// Makes a connection from <paramref name="connectionString"/>, opens it, and returns it open (the caller owns it, and a connection whose open fails is
    /// disposed here). When the first open fails with a transport error (see <see cref="IsTransportFailure"/>) and the connect budget (its <c>Timeout</c> from the
    /// start of the first open) is not used up, it opens once more. When the second open ends because the budget did (a cancellation, bare or wrapped by Npgsql,
    /// or Npgsql's connect timeout), the first error is thrown. Any other second failure is thrown, so a server's answer (<see cref="PostgresException"/>) or a
    /// sign-in rule refusal reaches the caller as it is. A caller's cancellation is never retried. When the second open succeeds the first error is logged once
    /// as a warning with the server.
    ///
    /// The second open's connect <c>Timeout</c> is the seconds left of the budget, rounded up, so Npgsql's reads of the encryption answers end by the budget.
    /// It is set in this connection's string only and stays for its life. After the open, Npgsql reads a connection's timeout in one place only: the connect of
    /// the cancel request for a command that is cancelled or times out. So when the first open spent most of the budget, that connect is also bounded short (at
    /// least one second). A cancel request that does not connect in time is swallowed and Npgsql cancels client side, which breaks the connection and does not
    /// stop the statement. The second string is made from <paramref name="connectionString"/>, which holds the password, never read back from the connection.
    /// This entry is for a monitored target's login only (the remediation login), never the store: it pins nothing, where every store connection pins its session
    /// time zone to UTC. <see cref="PostgresTlsChainPolicy.CreateConnection"/> makes the connection, so both opens run the chain policy, a property of the
    /// connection that the retimed string does not clear.
    /// </summary>
    /// <param name="connectionString">The connection string to open, as the caller built it.</param>
    /// <param name="logger">Receives the warning for a first error that the second open got past. Null for none.</param>
    /// <param name="clock">The clock the budget is measured on and its end is timed by. Null for the system clock, a test passes its own so it never waits.</param>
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
    /// <paramref name="connectionString"/> with its connect <c>Timeout</c> set to <paramref name="remaining"/> in whole seconds, rounded up, so the result is never
    /// the zero that means no timeout. <paramref name="remaining"/> is above zero (the one caller has already ended the call when it is not).
    /// </summary>
    internal static string WithTimeout(string connectionString, TimeSpan remaining) =>
        new NpgsqlConnectionStringBuilder(connectionString) { Timeout = (int)Math.Ceiling(remaining.TotalSeconds) }.ConnectionString;

    /// <summary>
    /// The host and port of the connection string of <paramref name="connection"/>. <see cref="NpgsqlConnection.Host"/> and <see cref="NpgsqlConnection.Port"/>
    /// are empty and 0 until a connection has been made. Only these two values leave the method, so no password reaches a log.
    /// </summary>
    private static string ServerOf(NpgsqlConnection connection)
    {
        var settings = new NpgsqlConnectionStringBuilder(connection.ConnectionString);
        return $"{settings.Host}:{settings.Port}";
    }

    /// <summary>
    /// True when the second open ended because the budget did: a cancellation (the budget's token, bare or wrapped by Npgsql) or Npgsql's connect timeout.
    /// A server's answer (<see cref="PostgresException"/>) and a refusal Npgsql raises by itself are not the budget's end, however late they arrive.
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
    /// True for an open that failed because the connection was lost after it was made: an <see cref="NpgsqlException"/> that is not the server's own answer
    /// (<see cref="PostgresException"/>) and whose cause chain, read outside in, first holds an <see cref="IOException"/> or a <see cref="SocketException"/> of the
    /// reset family (reset, aborted, network reset, shut down, disconnecting). An <see cref="IOException"/> counts even around a socket timeout, because a read
    /// or write on a connection that exists went silent. A timeout or cancellation wins only when it comes before an <see cref="IOException"/>. A refused or
    /// unreachable connect, a failed name lookup and a bare socket timeout never made a connection that could lose a reply, so a second open would fail the same
    /// way. A sign-in rule refusal raised by Npgsql has no cause and is not one.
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
    /// Npgsql's own refusals of a sign-in the connection string rules out: a method other than SCRAM-SHA-256 (<c>RequireAuth</c>), SCRAM without channel binding
    /// when required (<c>ChannelBinding=Require</c>), or TLS answered with no. Npgsql raises each as a plain <see cref="NpgsqlException"/> with no cause, so the
    /// text tells them apart. A <see cref="PostgresException"/> is never one. The remediation open and the hypothetical-index check's open both use this.
    /// </summary>
    public static bool IsSignInRuleRefusal(NpgsqlException ex) =>
        ex is not PostgresException
        && ex.InnerException is null
        && (ex.Message.Contains("authentication method is not allowed", StringComparison.Ordinal)
            || ex.Message.Contains(nameof(ChannelBinding), StringComparison.Ordinal)
            || ex.Message.Contains("No SSL enabled connection", StringComparison.Ordinal));
}
