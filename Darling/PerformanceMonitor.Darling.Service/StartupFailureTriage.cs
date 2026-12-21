/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Net.Sockets;
using Npgsql;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Whether a failure of one of <c>DarlingWorker</c>'s three collection-blocking startup steps (config load, managed
/// Postgres bootstrap, store open with <c>PgMigrations.MigrateAsync</c>) is worth retrying, and for how long (#2936).
/// <para>After a failure the worker task completes successfully, so the host stays up and SCM recovery never fires.
/// One classifier serves all three sites so the boundary cannot drift.</para>
/// <para>Default-deny: <see cref="IsRetryable"/> is an allowlist and anything unrecognised stays terminal with the
/// critical line. A needless restart is cheaper than retrying a permanent fault and never logging what is wrong.</para>
/// <para><c>DarlingManagedPostgres.IsTransientConnectionFault</c> cannot be reused. It treats any
/// <see cref="PostgresException"/> as a verdict, but on PostgreSQL 17.11 two transient cases arrive as one
/// (<c>57P01</c> after an unclean restart, <c>57P03</c> during crash recovery). It is also Windows-only and this path
/// runs on Linux containers.</para>
/// <para>Retryable:</para>
/// <list type="bullet">
/// <item><description>Transport: no <see cref="PostgresException"/> in the chain and a <see cref="SocketException"/>,
/// <see cref="IOException"/> or <see cref="TimeoutException"/> in it, or an <see cref="NpgsqlException"/>
/// itself.</description></item>
/// <item><description>A plain <see cref="IOException"/>, such as a sharing violation on a <c>darling.json</c> being
/// written or a locked file while unpacking <c>pg-runtime.zip</c>. Not the not-found subtypes (carve-out
/// below).</description></item>
/// <item><description>A bare <see cref="TimeoutException"/> from the polling migration lock waiter (#2935), thrown
/// only against a store below this build's version. The blocking <c>pg_advisory_lock</c> timeout arrives as
/// <c>NpgsqlException -> TimeoutException</c>, which the transport rule covers.</description></item>
/// <item><description><c>57P01</c>, <c>57P02</c>, <c>57P03</c>: the server going down or coming up.</description></item>
/// <item><description><c>08000</c>, <c>08001</c>, <c>08003</c>, <c>08004</c>, <c>08006</c>: the connection failed.
/// Not <c>08P01</c> (a protocol defect that recurs) or <c>08007</c> (unknown transaction outcome).</description></item>
/// <item><description><c>40001</c>, <c>40P01</c>: safe because each rung's DDL and its <c>darling_schema_version</c>
/// stamp commit in one transaction, so a loser rolls back whole.</description></item>
/// <item><description><c>55P03</c>, <c>55006</c>: a rung's <c>ALTER TABLE</c> losing a race with live traffic under a
/// <c>lock_timeout</c>.</description></item>
/// <item><description><c>53300</c>, too many connections (#4733): the count falls as connections close. A store that
/// stays full logs a critical line once when the fast budget runs out, then a warning per attempt.</description></item>
/// </list>
/// <para>Terminal: class <c>42</c> (a rung that cannot apply), class <c>23</c> (data violating a constraint),
/// <c>28P01</c> and <c>28000</c> (credential), <c>3D000</c>, <c>55000</c>, <c>53100</c>, <c>53200</c> and
/// <c>53400</c> (capacity findings an operator must see now), class <c>58</c>, <c>57014</c> (another
/// <c>statement_timeout</c> cancels the rung every time) and <c>57P04</c> (database dropped). Class <c>57</c> and
/// class <c>53</c> are therefore classified by state, not by class. Anything that is neither an
/// <see cref="NpgsqlException"/> nor a transport fault is terminal, such as the <c>ArgumentException</c> from a
/// malformed connection string.</para>
/// <para>Carve-out: <see cref="FileNotFoundException"/> and <see cref="DirectoryNotFoundException"/> derive from
/// <see cref="IOException"/> but are terminal, because <c>DarlingConfig.Load</c> throws the former for a missing
/// config on first install. The bootstrap reaches this only through the framework, via its <c>File</c> and
/// <c>Directory</c> calls under <c>%ProgramData%</c>, where <see cref="UnauthorizedAccessException"/> is the member
/// that bites.</para>
/// <para><see cref="UnauthorizedAccessException"/> does not derive from <see cref="IOException"/> but is named too: on
/// Unix .NET raises it wrapping <c>IOException("Permission denied")</c>, so the chain walk would call an ACL problem
/// transient. A test must construct it with its real inner exception.</para>
/// <para><see cref="OperationCanceledException"/> is not classified: the call site's filter excludes it because the
/// service is stopping.</para>
/// </summary>
internal static class StartupFailureTriage
{
    /// <summary>
    /// How many times any one of the three triaged startup steps may be tried before a retryable failure becomes
    /// terminal. Each site keeps its own stopwatch, so the count is per site. <see cref="RetryBudget"/> is the real
    /// bound, since a failure that returns immediately expires both caps together.
    /// <para>Bounded rather than a supervisor loop: the callers are straight-line startup code around a store
    /// interaction that must succeed, like <c>DarlingManagedPostgres.OpenProbedMaintenanceConnectionAsync</c>. The MCP
    /// and web hosts retry config load forever (#2038) because they already are supervisor loops.</para>
    /// <para>Separate from the budgets in <c>ServiceCommandDeadlines</c>, per that file's rule that a constant is not
    /// reused across regimes.</para>
    /// </summary>
    internal const int Attempts = 25;

    /// <summary>
    /// Pause between the attempts <see cref="Attempts"/> allows. A refused connect fails in under a millisecond, so this
    /// delay is the whole cost of a poll and the notice latency. 5 s sits an order below a store's start time.
    /// </summary>
    internal static readonly TimeSpan RetryDelay = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Wall clock from the first attempt after which no further attempt is made, whatever <see cref="Attempts"/> has
    /// left.
    /// <para>An attempt cap alone is not a bound: a peer holding the migration advisory lock makes
    /// <c>PgMigrations.MigrateAsync</c> block inside <c>pg_advisory_lock</c> for up to
    /// <c>MigrationLockWaitTimeoutSeconds</c>, so 25 such attempts would delay the terminal line by hours. A store that
    /// is not listening fails each attempt fast, so the attempt count ends the retrying there.</para>
    /// <para>Two minutes is twice the 60 s allowed for a PostgreSQL start (<c>DarlingManagedPostgres.PgCtlWaitSeconds</c>).
    /// It stays finite because the process does not exit when the terminal line lands, and a wrong host or port in
    /// <c>darling.json</c> presents as a retryable <see cref="SocketException"/> forever. It sits inside the
    /// <c>DarlingWorker.ColdStartSpreadSeconds</c> stagger of the fleet's first sweep.</para>
    /// </summary>
    internal static readonly TimeSpan RetryBudget = TimeSpan.FromSeconds(120);

    /// <summary>
    /// Pause between attempts once <see cref="RetryBudget"/> has run out on an <see cref="IsRetryable"/> failure
    /// (#4508). Retrying forever is right because giving up would end collection silently for the life of the process
    /// while the host reports healthy. A minute does not hammer a store that is still down and notices one that
    /// comes back soon enough.
    /// </summary>
    internal static readonly TimeSpan SustainedRetryDelay = TimeSpan.FromSeconds(60);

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
    /// What a startup step's loop does about a caught <paramref name="exception"/> on <paramref name="attempt"/>, with
    /// <paramref name="elapsed"/> since its first attempt (#4508). The decision lives here so it can be pinned without
    /// a store, a config file or a migration to fail.
    /// <para>A retryable failure never ends in <see cref="Stop"/>: once the fast budget is spent,
    /// <see cref="RetrySustained"/> keeps the loop going on <see cref="SustainedRetryDelay"/>, so an outage past two
    /// minutes is not treated like a rung that can never apply. A non-retryable failure is always
    /// <see cref="Stop"/>, at any attempt or elapsed time.</para>
    /// </summary>
    /// <param name="attempt">The 1-based attempt that just failed.</param>
    /// <param name="elapsed">Wall clock since the loop's first attempt.</param>
    /// <param name="exception">The failure the attempt caught. <see cref="OperationCanceledException"/> is the
    /// caller's to filter out first and never reaches this method.</param>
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
