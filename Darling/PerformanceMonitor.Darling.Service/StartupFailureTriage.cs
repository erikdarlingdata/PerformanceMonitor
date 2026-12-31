/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.IO;
using System.Net.Sockets;
using Npgsql;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Whether a failure of <c>DarlingWorker</c>'s collection-blocking startup steps (config load, Postgres bootstrap, store open
/// and migrate) is worth retrying (#2936). The host stays up after a failure, so SCM recovery never fires.
/// <para>Default-deny: <see cref="IsRetryable"/> is an allowlist.
/// <c>DarlingManagedPostgres.IsTransientConnectionFault</c> cannot be reused: it treats every <see cref="PostgresException"/> as
/// a verdict (17.11 sends transient <c>57P01</c> / <c>57P03</c> as one) and is Windows-only.</para>
/// <para>Retryable:</para>
/// <list type="bullet">
/// <item><description>Transport: no <see cref="PostgresException"/> and a <see cref="SocketException"/>,
/// <see cref="IOException"/> or <see cref="TimeoutException"/> in the chain, or an <see cref="NpgsqlException"/>.</description></item>
/// <item><description>A plain <see cref="IOException"/> (sharing violation, locked file), not the not-found subtypes.</description></item>
/// <item><description>The migration lock waiter's <see cref="TimeoutException"/> (#2935).</description></item>
/// <item><description><c>57P01</c>, <c>57P02</c>, <c>57P03</c>: server going down or coming up.</description></item>
/// <item><description><c>08000</c>, <c>08001</c>, <c>08003</c>, <c>08004</c>, <c>08006</c>: connection failed. Not <c>08P01</c>
/// (recurs) or <c>08007</c> (unknown outcome).</description></item>
/// <item><description><c>40001</c>, <c>40P01</c>: each rung's DDL and version stamp commit together, so a loser rolls
/// back.</description></item>
/// <item><description><c>55P03</c>, <c>55006</c>: a rung's <c>ALTER TABLE</c> losing to live traffic under
/// <c>lock_timeout</c>.</description></item>
/// <item><description><c>53300</c> too many connections (#4733): the count falls as connections close.</description></item>
/// </list>
/// <para>Terminal: classes <c>42</c>, <c>23</c>, <c>58</c>; <c>28P01</c>, <c>28000</c>, <c>3D000</c>, <c>55000</c>;
/// <c>53100</c>, <c>53200</c>, <c>53400</c> (capacity an operator must see); <c>57014</c> (a <c>statement_timeout</c> recurs);
/// <c>57P04</c>. Classes 57 and 53 are judged by state. Anything neither <see cref="NpgsqlException"/> nor transport is terminal.</para>
/// <para><see cref="FileNotFoundException"/> and <see cref="DirectoryNotFoundException"/> are terminal (a missing config at
/// first install). <see cref="UnauthorizedAccessException"/> is terminal too and named explicitly: on Unix it wraps an
/// <see cref="IOException"/>, so the chain walk would call an ACL problem transient.</para>
/// <para><see cref="OperationCanceledException"/> is filtered at the call site.</para>
/// </summary>
internal static class StartupFailureTriage
{
    /// <summary>
    /// Maximum tries of each triaged startup step before a retryable failure moves past the fast budget. Counted per site.
    /// <see cref="RetryBudget"/> is the real bound. Bounded because the callers are straight-line startup code, unlike the MCP and
    /// web hosts (#2038). Not shared with <c>ServiceCommandDeadlines</c>.
    /// </summary>
    internal const int Attempts = 25;

    /// <summary>
    /// Pause between the attempts <see cref="Attempts"/> allows. A refused connect fails in under a millisecond, so this
    /// delay is the whole cost of a poll and the notice latency. 5 s sits an order below a store's start time.
    /// </summary>
    internal static readonly TimeSpan RetryDelay = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Wall clock from the first attempt after which the fast attempts stop.
    /// <para>An attempt cap alone is no bound: a peer holding the migration advisory lock blocks each attempt for up to
    /// <c>MigrationLockWaitTimeoutSeconds</c>. Two minutes is twice the PostgreSQL start wait
    /// (<c>DarlingManagedPostgres.PgCtlWaitSeconds</c>), and it sits inside <c>DarlingWorker.ColdStartSpreadSeconds</c>.</para>
    /// </summary>
    internal static readonly TimeSpan RetryBudget = TimeSpan.FromSeconds(120);

    /// <summary>
    /// Pause between attempts once <see cref="RetryBudget"/> has run out on an <see cref="IsRetryable"/> failure
    /// (#4508). Retrying forever is right because giving up would end collection silently for the life of the process
    /// while the host reports healthy. A minute does not hammer a store that is still down and notices one that
    /// comes back soon enough.
    /// </summary>
    internal static readonly TimeSpan SustainedRetryDelay = TimeSpan.FromSeconds(60);

    private const int ErrorSharingViolation = 32;

    /// <summary>The HRESULTs of a sharing violation, a lock violation and the two "disk full" errors.</summary>
    private static readonly HashSet<int> s_passingFileErrors =
    [
        unchecked((int)0x80070020), unchecked((int)0x80070021), unchecked((int)0x80070027), unchecked((int)0x80070070),
    ];

    /// <summary>
    /// <c>SqlState</c>s that mean "not yet" rather than "no". An allowlist: an absent state is terminal, so a rung
    /// that can never apply is not retried into silence.
    /// </summary>
    private static readonly HashSet<string> s_retryableSqlStates = new(StringComparer.Ordinal)
    {
        /* The server is going down, or is not up yet. */
        PostgresErrorCodes.AdminShutdown,
        PostgresErrorCodes.CrashShutdown,
        PostgresErrorCodes.CannotConnectNow,

        /* The connection itself failed. 08P01 (protocol violation) and 08007 (transaction resolution
           unknown) are deliberately absent — see the class remarks. */
        PostgresErrorCodes.ConnectionException,
        PostgresErrorCodes.SqlClientUnableToEstablishSqlConnection,
        PostgresErrorCodes.ConnectionDoesNotExist,
        PostgresErrorCodes.SqlServerRejectedEstablishmentOfSqlConnection,
        PostgresErrorCodes.ConnectionFailure,

        /* The rung's transaction lost a concurrency race and rolled back whole, stamp included. */
        PostgresErrorCodes.SerializationFailure,
        PostgresErrorCodes.DeadlockDetected,
        PostgresErrorCodes.LockNotAvailable,
        PostgresErrorCodes.ObjectInUse,

        /* The store is at its connection limit right now and stops being at it when other connections
           close (#4733). The one state in class 53 that is retried; see the class remarks for why the other
           three stay terminal. */
        PostgresErrorCodes.TooManyConnections,
    };

    /// <summary><c>Process.Start</c> on a held exe. The exact type, because SocketException derives from Win32Exception.</summary>
    private static bool IsHeldProgram(Exception exception)
        => exception.GetType() == typeof(Win32Exception)
            && ((Win32Exception)exception).NativeErrorCode == ErrorSharingViolation;

    /// <summary>
    /// Whether a failure is a held file or a full disk, which pass by themselves (#14277). Narrower than
    /// <see cref="IsRetryable"/>: a timeout or a lost connection in a store upgrade can be the package's own fault.
    /// </summary>
    internal static bool IsHeldFileOrFullDisk(Exception failure)
    {
        for (Exception? current = failure; current is not null; current = current.InnerException)
        {
            if (current is ManagedStoreStartException start)
            {
                return start.MayPass;
            }

            if (IsHeldProgram(current)
                || (current is IOException && s_passingFileErrors.Contains(current.HResult)))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Whether the triaged startup step that raised this should be tried again. One predicate for all three sites,
    /// FALSE for anything not positively recognised (see the class remarks).
    /// </summary>
    /// <param name="exception">The failure. <see cref="OperationCanceledException"/> is the caller's to filter out
    /// first, since it means shutdown.</param>
    internal static bool IsRetryable(Exception? exception)
    {
        if (exception is null)
        {
            return false;
        }

        /* Walk the chain rather than testing the outermost type: Npgsql reports a refused connect as
           NpgsqlException wrapping SocketException, and a mid-statement death as NpgsqlException wrapping
           IOException wrapping SocketException, so the outermost type alone cannot tell a transport
           failure from anything else Npgsql raises.

           TWO passes, not one, and the order is the point. A PostgresException anywhere in the chain is
           the server's own verdict on the thing that failed, and nothing wrapping it adds to that — so it
           decides regardless of how deeply it sits, rather than losing to whichever transport type a
           single pass happened to reach first. Only a chain carrying no verdict at all is read as a
           transport failure. */
        for (var current = exception; current is not null; current = current.InnerException)
        {
            if (current is PostgresException postgres)
            {
                return postgres.SqlState is not null && s_retryableSqlStates.Contains(postgres.SqlState);
            }
        }

        /* pg_ctl returns one exit code for a held postgres.exe and for a bad setting, so the failure says itself
           whether a later start can succeed (#14080). */
        for (var current = exception; current is not null; current = current.InnerException)
        {
            if (current is ManagedStoreStartException start)
            {
                return start.MayPass;
            }

            if (IsHeldProgram(current))
            {
                return true;
            }
        }

        /* Three file-system verdicts that are NOT transient at any of the three sites, checked ahead of
           the transport pass because each either IS an IOException or ARRIVES WRAPPING one, so the
           IOException arm below would otherwise swallow all three. A config that is not there, a
           pg-runtime.zip that is not there, and a file this account cannot read are installs to fix, not
           moments to wait out. See the class remarks. */
        for (var current = exception; current is not null; current = current.InnerException)
        {
            if (current is FileNotFoundException or DirectoryNotFoundException or UnauthorizedAccessException)
            {
                return false;
            }
        }

        for (var current = exception; current is not null; current = current.InnerException)
        {
            if (current is SocketException or IOException or TimeoutException)
            {
                return true;
            }
        }

        return exception is NpgsqlException;
    }

    /// <summary>
    /// What a startup step's loop does with <paramref name="exception"/> on <paramref name="attempt"/> after
    /// <paramref name="elapsed"/> (#4508). A retryable failure never ends in <see cref="Stop"/>: past the fast budget it is
    /// <see cref="RetrySustained"/> on <see cref="SustainedRetryDelay"/>. A non-retryable one is always <see cref="Stop"/>.
    /// </summary>
    /// <param name="attempt">The 1-based attempt that just failed.</param>
    /// <param name="elapsed">Wall clock since the loop's first attempt.</param>
    /// <param name="exception">The failure caught. Callers filter <see cref="OperationCanceledException"/> first.</param>
    internal static NextStartupAction NextAction(int attempt, TimeSpan elapsed, Exception? exception)
    {
        if (!IsRetryable(exception))
        {
            return new NextStartupAction(StartupRetryDecision.Stop, TimeSpan.Zero);
        }

        if (attempt < Attempts && elapsed < RetryBudget)
        {
            return new NextStartupAction(StartupRetryDecision.RetryFast, RetryDelay);
        }

        return new NextStartupAction(StartupRetryDecision.RetrySustained, SustainedRetryDelay);
    }
}

/// <summary>
/// What a collection-blocking startup loop should do next, decided by <see cref="StartupFailureTriage.NextAction"/>
/// (#4508).
/// </summary>
internal enum StartupRetryDecision
{
    /// <summary>Retry inside the fast budget, after <see cref="StartupFailureTriage.RetryDelay"/>.</summary>
    RetryFast,

    /// <summary>The fast budget is spent, but the failure is still one <see cref="StartupFailureTriage.IsRetryable"/>
    /// accepts — keep retrying, slower, after <see cref="StartupFailureTriage.SustainedRetryDelay"/>, rather than
    /// standing down and never collecting.</summary>
    RetrySustained,

    /// <summary>The failure is terminal — stop, publish, and return, exactly as before #4508.</summary>
    Stop,
}

/// <summary>
/// One verdict from <see cref="StartupFailureTriage.NextAction"/>: what to do, and how long to wait first.
/// <see cref="Delay"/> is zero for <see cref="StartupRetryDecision.Stop"/>.
/// </summary>
internal readonly record struct NextStartupAction(StartupRetryDecision Decision, TimeSpan Delay);
