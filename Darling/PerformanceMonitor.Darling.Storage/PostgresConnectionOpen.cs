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
/// Opens the PostgreSQL connection of a one-action login (#10242: remediation and hypothetical-index), retrying once after a
/// transport error inside the same connect budget. It lives in Storage because the service names the remediation assembly in
/// only two classes (#7109). Also holds <see cref="IsSignInRuleRefusal"/>.
/// <para>A sign-in reset before the server's last message loses its reply, such as a CONNECT refusal. The second open repeats
/// the sign-in and the initializer's read-only search_path read, bounded by <see cref="CurrentOpenToken"/>.</para>
/// <para>The budget is the connection's <c>Timeout</c> from the start of the first open, and the second runs under a token that
/// ends at it. No token ends Npgsql's TLS and GSS answer reads, so the string entry sets the second <c>Timeout</c> to the
/// seconds left, rounded up, rebuilt from the caller's string (Npgsql drops the password once opened). The data-source
/// connection entry keeps its timeout, to keep the initializer, and can run one connect timeout past the budget.
/// Whichever ends the second open, the call reports the first error.</para>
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
    /// Opens a data source's connection (the check's), keeping its connect timeout for the second open so the physical-connection
    /// initializer stays. Otherwise as <see cref="OpenAsync(string, ILogger, TimeProvider, CancellationToken)"/>.
    /// </summary>
    /// <param name="connection">The connection to open. The caller owns it.</param>
    /// <param name="logger">Receives the warning for a first error that the second open got past. Null for none.</param>
    /// <param name="clock">The clock the budget is measured and timed on. Null for the system clock.</param>
    /// <param name="ct">The caller's cancellation.</param>
    public static Task OpenAsync(NpgsqlConnection connection, ILogger? logger, TimeProvider? clock, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(connection);
        return OpenCoreAsync(connection, null, logger, clock ?? TimeProvider.System, ct);
    }

    /// <summary>
    /// Opens a new connection from <paramref name="connectionString"/> and returns it open (caller owns it, a failed one is
    /// disposed). One retry after a transport failure (<see cref="IsTransportFailure"/>) while the budget lasts. A second open
    /// the budget ends throws the first error. Any other second failure is thrown, so a server answer or sign-in rule refusal
    /// arrives as is. A caller's cancellation is never retried. A successful retry logs the first error once.
    ///
    /// The second <c>Timeout</c> (seconds left, rounded up) stays for the connection's life and also bounds Npgsql's later cancel
    /// request connect: one that misses it is swallowed, breaking the connection without stopping the statement.
    /// The string holds the password and is never read back from the connection.
    /// For a monitored target's login only, never the store: it pins no session time zone, where store connections pin UTC.
    /// <see cref="PostgresTlsChainPolicy.CreateConnection"/> makes it, so both opens run the chain policy.
    /// </summary>
    /// <param name="connectionString">The connection string to open, as the caller built it.</param>
    /// <param name="logger">Receives the warning for a first error that the second open got past. Null for none.</param>
    /// <param name="clock">The clock the budget is measured and timed on. Null for the system clock.</param>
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
    /// True for an open that lost a connection after making it: an <see cref="NpgsqlException"/> other than
    /// <see cref="PostgresException"/> whose cause chain, outside in, first holds an <see cref="IOException"/> (even around a
    /// socket timeout) or a reset-family <see cref="SocketException"/>, before any timeout or cancellation. A refused connect,
    /// failed lookup, bare socket timeout or Npgsql's sign-in rule refusal never is: a second open would fail the same way.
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
