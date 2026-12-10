/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Targets;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Creates and starts the app-managed XE sessions the deadlock, blocked-process and attention (client
/// timeout, #5640) collectors read — ported from Lite's Ensure* lifecycle (session names come from the shared
/// definitions so the reader and this lifecycle can never disagree). Server-scoped sessions on
/// on-prem/MI/RDS; on Azure SQL DB a database-scoped session in EVERY monitored database (#1535
/// — a single session only ever captured the connection's own database), matching the
/// collectors' per-database ring-buffer reads. The blocked-process threshold sp_configure
/// bootstrap self-guards for platforms without sp_configure (AWS RDS). Ensure failures are
/// logged and tolerated — the collectors read zero rows until the session exists (#1251 benign
/// "already present" errors are success once the session passes the reader-visibility check),
/// and the SESSION_MISSING classification + Capture Down self-alert own the capture-is-down
/// story. Runs once per connect: a database created mid-run gets its sessions at the next
/// reconnect (its reads tolerate the missing session as zero rows until then).
///
/// <para>The opt-in long-query completion session (<see cref="ReconcileLongQueryCompletionsAsync"/>) is
/// the exception to "logged and tolerated" since #3754: its ensure failures are ACCOUNTED and handed back
/// to the worker, because that collector has no self-alert of its own and a tolerated-and-forgotten
/// ensure failure left its runs recording SUCCESS on a server where the session existed nowhere.</para>
/// </summary>
public static class DarlingXeSessions
{
    /// <summary>
    /// A client-timeout session the login was refused (#5640, H2): the message the run records on its PERMISSIONS row. Only a
    /// permission denial is carried. Any other failure leaves the session absent, and the read of an absent session records
    /// SESSION_MISSING, which is right for a capture that broke.
    /// </summary>
    public sealed record AttentionEnsureFault(string Message);

    /// <summary>
    /// The fault a failed client-timeout ensure leaves for the run, or null when the failure was not a permission denial. The
    /// login lacks ALTER ANY EVENT SESSION (CREATE ANY DATABASE EVENT SESSION on Azure SQL Database): a least-privilege choice an
    /// operator is entitled to make (#1823), so the run records PERMISSIONS (#5378) and no Capture Down fires for it.
    /// </summary>
    internal static AttentionEnsureFault? AttentionFaultFor(Exception ex, string? sessionName = null) =>
        ErrorNumbersOf(ex).Any(SqlServerPermissionErrors.IsPermissionDenied)
            ? new AttentionEnsureFault(
                $"XE session {sessionName ?? "for client timeouts"} could not be created because the monitoring login lacks the permission to create Extended Events sessions (ALTER ANY EVENT SESSION on-premises, CREATE ANY DATABASE EVENT SESSION on Azure SQL Database), so no client timeouts can be captured until it is granted: {AlwaysOnXeSessions.DescribeFailure(ex)}")
            : null;

    /// <summary>
    /// A deadlock or blocked-process session whose ensure failed (#6893): the message the run records, and whether the failure was a
    /// permission denial (the run records PERMISSIONS and no Capture Down fires) or anything else (the run records SESSION_MISSING).
    /// Either way the run does not read the absent session: the join to the session views returns no rows for it, which a run records
    /// as a SUCCESS with zero rows, the same as a quiet server.
    /// </summary>
    public sealed record XeEnsureFailure(string Message, bool IsPermission)
    {
        /// <summary>
        /// #8528: what the server itself said when the ensure failed: the exception's message alone, without the sentence about
        /// Azure SQL Database's session limits that <see cref="AlwaysOnXeSessions.DescribeFailure"/> adds for the log and the run
        /// row. <see cref="Message"/> is the service's own sentence with that text at its end. The Capture Down detail quotes this
        /// and nothing else after "The server said:". Null when the failure was built without the server's text.
        /// </summary>
        public string? ServerText { get; init; }
    }

    /// <summary>
    /// What the last ensure left for the deadlock and blocked-process runs (#6893), replaced by every ensure so a later success clears it.
    /// <see cref="Deadlock"/> and <see cref="BlockedProcess"/> are set when the session exists nowhere the collector would read. The
    /// partial notes are set on Azure SQL Database when the create failed in some databases and not in others: the survivors' read is
    /// real, and the note names the databases it does not cover, so a zero cannot pass for a quiet server (the #3754 behaviour).
    /// </summary>
    public sealed class CaptureEnsureOutcome
    {
        public XeEnsureFailure? Deadlock { get; set; }

        public XeEnsureFailure? BlockedProcess { get; set; }

        public string? DeadlockPartialNote { get; set; }

        public string? BlockedProcessPartialNote { get; set; }

        /// <summary>#7639: the same for the client-timeout (attention) session, the counterpart of Lite's client-timeout run note.</summary>
        public string? AttentionPartialNote { get; set; }

        /// <summary>
        /// #8528: the client-timeout session's ensure failure, a permission denial or any other, with what the server said. Read only by
        /// the Capture Down self-alert's detail: the run's own gate stays the permission fault alone (<see cref="AttentionEnsureFault"/>),
        /// so a session that failed for another reason is still read, and the read records what it finds.
        /// </summary>
        public XeEnsureFailure? Attention { get; set; }

        /// <summary>
        /// #8528: the collectors (by collector name) whose session this ensure found stopped or absent and started, or created. A restart
        /// or a failover leaves the sessions stopped, and a run that read one before this ensure recorded SESSION_MISSING: that row is
        /// from before the start, so the Capture Down self-alert holds its verdict for these collectors until each reads again.
        /// </summary>
        public HashSet<string> Started { get; } = new(StringComparer.OrdinalIgnoreCase);

        /// <summary>#8528: the collector whose session a capture kind is read by.</summary>
        public static string CollectorNameOf(AlwaysOnXeSessionKind kind) => kind switch
        {
            AlwaysOnXeSessionKind.Deadlock => DeadlocksCollector.Instance.Name,
            AlwaysOnXeSessionKind.BlockedProcess => BlockedProcessReportCollector.Instance.Name,
            _ => AttentionCollector.Instance.Name,
        };

        /// <summary>
        /// True when the deadlock ensure of an on-premises, Managed Instance or RDS server failed with a transient error (a timeout, a
        /// dropped connection). That is not a fault for the run: the session may well be running, so the run reads it as it did before
        /// #6893, and the worker asks again after <see cref="TransientRetryInterval"/> instead of waiting out the hour. Per capture,
        /// because the two ensures fail independently (#7164).
        /// </summary>
        public bool DeadlockTransient { get; set; }

        /// <summary>The same for the blocked-process ensure (#7164).</summary>
        public bool BlockedProcessTransient { get; set; }

        /// <summary>
        /// #8528: the same for the client-timeout ensure. A timeout of its probe says nothing about the session, so it leaves no
        /// <see cref="Attention"/> failure for the Capture Down detail to read as "could not start it".
        /// </summary>
        public bool AttentionTransient { get; set; }

        /// <summary>True when any capture's ensure failed transiently: the worker asks again in <see cref="TransientRetryInterval"/>.</summary>
        public bool TransientFailure => DeadlockTransient || BlockedProcessTransient || AttentionTransient;

        /// <summary>#8528: whether the ensure of the session this collector reads failed transiently, so nothing is known about it until the retry.</summary>
        public bool IsTransientFor(string collectorName) =>
            string.Equals(collectorName, DeadlocksCollector.Instance.Name, StringComparison.OrdinalIgnoreCase) ? DeadlockTransient
            : string.Equals(collectorName, BlockedProcessReportCollector.Instance.Name, StringComparison.OrdinalIgnoreCase) ? BlockedProcessTransient
            : string.Equals(collectorName, AttentionCollector.Instance.Name, StringComparison.OrdinalIgnoreCase) && AttentionTransient;

        /// <summary>
        /// #7164: a transient failure says nothing about the session, so it must not erase what an earlier ensure really found. For
        /// each capture whose ensure failed transiently, keeps the fault the previous outcome stored; a capture that ensured cleanly
        /// keeps its own result, so a success still clears an old fault.
        /// </summary>
        public void CarryForwardTransient(CaptureEnsureOutcome? previous)
        {
            if (previous is null)
            {
                return;
            }

            if (DeadlockTransient)
            {
                Deadlock = previous.Deadlock;
            }

            if (BlockedProcessTransient)
            {
                BlockedProcess = previous.BlockedProcess;
            }

            if (AttentionTransient)
            {
                Attention = previous.Attention;
            }
        }
    }

    /// <summary>How long after a transient ensure failure the next sweep ensures again (#7164), instead of the hourly interval.</summary>
    public static readonly TimeSpan TransientRetryInterval = TimeSpan.FromMinutes(5);

    /// <summary>
    /// #11261: the failure to open one database's connection, in a row, at which the Azure SQL Database ensure stops treating it as
    /// transient and records it as unreached. The failures before it retry in <see cref="TransientRetryInterval"/>.
    /// </summary>
    public const int MaxTransientOpenFailures = 3;

    /// <summary>
    /// Whether a failed on-premises ensure is a blip that says nothing about the session (#7164): a command timeout (-2) or a dropped
    /// or refused connection, as <see cref="SqlErrorClassification.IsTransient"/> reads them, or a transport exception the driver
    /// did not wrap in a SqlException. A permission denial is never transient.
    /// </summary>
    internal static bool IsTransientEnsureFailure(Exception ex)
    {
        var numbers = ErrorNumbersOf(ex);
        if (numbers.Any(SqlServerPermissionErrors.IsPermissionDenied))
        {
            return false;
        }

        if (numbers.Any(SqlErrorClassification.IsTransient))
        {
            return true;
        }

        for (var current = ex; current is not null; current = current.InnerException)
        {
            if (current is TimeoutException or System.IO.IOException or System.Net.Sockets.SocketException)
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// What an on-premises deadlock or blocked-process ensure failure leaves for the run (#7164): a transient failure only marks the
    /// outcome so the ensure is asked again soon, any other failure is the fault the run records (#6893). Returns the fault, or null when
    /// the failure was transient.
    /// </summary>
    internal static XeEnsureFailure? RecordOnPremCaptureFault(CaptureEnsureOutcome? outcome, bool deadlock, Exception ex)
    {
        if (IsTransientEnsureFailure(ex))
        {
            if (outcome is not null)
            {
                if (deadlock)
                {
                    outcome.DeadlockTransient = true;
                }
                else
                {
                    outcome.BlockedProcessTransient = true;
                }
            }

            return null;
        }

        var fault = CaptureFaultFor(ex, deadlock ? "deadlock" : "blocked process");
        if (outcome is not null)
        {
            if (deadlock)
            {
                outcome.Deadlock = fault;
            }
            else
            {
                outcome.BlockedProcess = fault;
            }
        }

        return fault;
    }

    /// <summary>
    /// #8528: what a failed server-scoped client-timeout ensure leaves on the outcome for the Capture Down detail. A transient failure
    /// (a timeout of the probe, a dropped connection) only marks <see cref="CaptureEnsureOutcome.AttentionTransient"/>: it says nothing
    /// about the session, so it is not a session the service "could not start". A permission denial keeps the run's PERMISSIONS
    /// message, any other failure the same sentence the other two captures get, and both carry the server's own text beside it.
    /// Returns true when the failure was transient.
    /// </summary>
    internal static bool RecordOnPremAttentionFailure(CaptureEnsureOutcome? outcome, AttentionEnsureFault? permissionFault, Exception ex)
    {
        if (permissionFault is null && IsTransientEnsureFailure(ex))
        {
            if (outcome is not null)
            {
                outcome.AttentionTransient = true;
            }

            return true;
        }

        if (outcome is not null)
        {
            outcome.Attention = permissionFault is not null
                ? new XeEnsureFailure(permissionFault.Message, IsPermission: true) { ServerText = ex.Message }
                : CaptureFaultFor(ex, "client timeout");
        }

        return false;
    }

    /// <summary>What the probe of a server-scoped capture session found (#8528).</summary>
    internal enum ServerSessionState
    {
        /// <summary>No session of that name exists: the ensure creates and starts one.</summary>
        Absent,

        /// <summary>The session exists and is not running: the ensure starts it.</summary>
        Stopped,

        /// <summary>The session is running: the ensure changes nothing.</summary>
        Running,
    }

    /// <summary>Reads the probe's scalar: no row is an absent session, 0 a stopped one, anything else a running one.</summary>
    internal static ServerSessionState ServerSessionStateOf(object? probe) =>
        probe is null ? ServerSessionState.Absent
        : probe is int isRunning && isRunning == 0 ? ServerSessionState.Stopped
        : ServerSessionState.Running;

    /// <summary>
    /// #8528: the step the three server-scoped ensures (deadlock, blocked process, client timeouts) share after their probe, and the
    /// one place that says whether the ensure changed the session. True when it started a stopped session or created an absent one,
    /// after the statement returned without error; false when the session was running. A statement that throws reports nothing.
    /// <see cref="EnsureAllAsync"/> records a true on <see cref="CaptureEnsureOutcome.Started"/>.
    /// </summary>
    internal static async Task<bool> StartOrCreateServerSessionAsync(ServerSessionState state, Func<Task> start, Func<Task> create)
    {
        switch (state)
        {
            case ServerSessionState.Running:
                return false;
            case ServerSessionState.Stopped:
                await start();
                return true;
            default:
                await create();
                return true;
        }
    }

    /// <summary>The failure a failed deadlock or blocked-process ensure leaves for the run (#6893): PERMISSIONS for a denied create, SESSION_MISSING for anything else.</summary>
    internal static XeEnsureFailure CaptureFaultFor(Exception ex, string captureName)
    {
        if (ErrorNumbersOf(ex).Any(SqlServerPermissionErrors.IsPermissionDenied))
        {
            return new XeEnsureFailure(
                $"The {captureName} XE session could not be created because the monitoring login lacks the permission to create Extended Events sessions (ALTER ANY EVENT SESSION on-premises, CREATE ANY DATABASE EVENT SESSION on Azure SQL Database), so no {captureName} events can be captured until it is granted: {AlwaysOnXeSessions.DescribeFailure(ex)}",
                IsPermission: true)
            {
                ServerText = ex.Message,
            };
        }

        return new XeEnsureFailure(
            $"The {captureName} XE session could not be created or started, so no {captureName} events can be captured until it is: {AlwaysOnXeSessions.DescribeFailure(ex)}",
            IsPermission: false)
        {
            ServerText = ex.Message,
        };
    }

    /// <summary>
    /// Whether this target can hold an Extended Events session at all (#6893). Amazon RDS refuses every create on its Web and Express
    /// editions, so nothing here is tried there: each refused attempt is also written into the instance's own error log.
    /// </summary>
    internal static bool CanHoldSessions(ServerRuntime server) => CollectorTargetInfo.XeSessionSupported(server.Target);

    /// <summary>
    /// Ensures the always-on sessions. Returns the permission fault of the client-timeout session, or null (#5640). With
    /// <paramref name="attentionEnabled"/> false the client-timeout session is neither created nor started, and nothing is
    /// dropped: the collector is off, and the session captures statement text, so it is not brought back for a server that does not
    /// read it. The deadlock and blocked-process sessions are ensured either way.
    /// </summary>
    public static async Task<AttentionEnsureFault?> EnsureAllAsync(
        ServerRuntime server, DarlingCollectorRunner runner, ILogger? logger, CancellationToken cancellationToken, bool attentionEnabled = true,
        CaptureEnsureOutcome? outcome = null, Dictionary<string, int>? openFailures = null)
    {
        /* Same self-gate as ReconcileLongQueryCompletionsAsync, same reason: this method constructs a
           SqlConnection from the engine-ambiguous connection string, so it enforces its own precondition
           rather than trusting the caller's gate (DarlingWorker's connect path) to be the only entry
           forever. XE does not exist on PostgreSQL. */
        if (server.Target.Engine != PerformanceMonitor.Collectors.CollectorTargetEngine.SqlServer)
        {
            return null;
        }

        /* #6893: Amazon RDS Web and Express refuse every session create, and write each refusal into the instance's error log. The four
           captures do not apply there (CollectorTargetInfo.XeSessionSupported), so nothing is tried and nothing is logged. */
        if (!CanHoldSessions(server))
        {
            return null;
        }

        /* A test replaces the whole ensure of one server. Null in production. */
        if (runner.XeEnsureOverrideForTests is { } ensureOverride)
        {
            await ensureOverride(server, cancellationToken);
            return null;
        }

        if (server.Target.IsAzureSqlDb)
        {
            return await EnsureDatabaseScopedAsync(
                server, runner, logger, attentionEnabled, outcome, openFailures ?? new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase), cancellationToken);
        }

        AttentionEnsureFault? attentionFault = null;
        try
        {
            using var connection = new SqlConnection(server.ConnectionString);
            await connection.OpenAsync(cancellationToken);

            /* Each capture ensures under its own filter — benign AND hard: a benign "already
               exists" (or any hard failure) from the deadlock ensure used to abort the whole
               batch, silently skipping the blocked-process ensure until the next reconnect. */
            try
            {
                /* #8528: a session this pass started or created was stopped when its collector last read it, so that run's row is from
                   before the start; the Capture Down self-alert holds its verdict for the collector until it reads again. */
                var deadlockStarted = await EnsureDeadlockOnPremAsync(connection, server, runner.RingBufferMaxEvents, logger, cancellationToken);
                if (deadlockStarted)
                {
                    outcome?.Started.Add(DeadlocksCollector.Instance.Name);
                }
            }
            catch (SqlException ex) when (IsBenignXeSessionAlreadyPresent(ex))
            {
                logger?.LogInformation("[{Server}] Deadlock XE session already present (benign, #1251)", server.Config.DisplayName);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                /* #6893: carried to the run, which records PERMISSIONS for a denied create and SESSION_MISSING for any other failure,
                   instead of reading a session that cannot exist and recording a SUCCESS with zero rows. */
                var fault = RecordOnPremCaptureFault(outcome, deadlock: true, ex);
                if (fault is null)
                {
                    LogTransientCaptureFault(logger, server, "deadlock", ex);
                }
                else
                {
                    LogCaptureFault(logger, server, "deadlock", "deadlock", fault, ex);
                }
            }

            try
            {
                var blockedProcessStarted = await EnsureBlockedProcessOnPremAsync(connection, server, runner, runner.RingBufferMaxEvents, logger, cancellationToken);
                if (blockedProcessStarted)
                {
                    outcome?.Started.Add(BlockedProcessReportCollector.Instance.Name);
                }
            }
            catch (SqlException ex) when (IsBenignXeSessionAlreadyPresent(ex))
            {
                logger?.LogInformation("[{Server}] Blocked process XE session already present (benign, #1251)", server.Config.DisplayName);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                var fault = RecordOnPremCaptureFault(outcome, deadlock: false, ex);
                if (fault is null)
                {
                    LogTransientCaptureFault(logger, server, "blocked process", ex);
                }
                else
                {
                    LogCaptureFault(logger, server, "blocked process", "blocked-process", fault, ex);
                }
            }

            /* The client-timeout capture (#5640), its own try block like the two above: a failure of one capture never
               skips another. A read of the attention session whose ensure failed records SESSION_MISSING or PERMISSIONS
               (it never reads zero rows as success). */
            if (attentionEnabled)
            {
                try
                {
                    /* #9895: this install's own session, never the shared one an older install may read. An install with no id has none to make. */
                    var attentionName = runner.AlwaysOnOwnSessionName(AlwaysOnXeSessionKind.Attention)
                        ?? throw new InvalidOperationException(AlwaysOnXeSessions.NoOwnAttentionSessionMessage);
                    var attentionStarted = await EnsureAttentionOnPremAsync(connection, server, attentionName, logger, cancellationToken);
                    if (attentionStarted)
                    {
                        outcome?.Started.Add(AttentionCollector.Instance.Name);
                    }
                }
                catch (SqlException ex) when (IsBenignXeSessionAlreadyPresent(ex))
                {
                    logger?.LogInformation("[{Server}] Attention XE session already present (benign, #1251)", server.Config.DisplayName);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    /* #5640 (H2): a denied create is a permission state, recorded as PERMISSIONS by the run, so it is a Warning and not
                       the error of a capture that broke. Any other failure leaves the session absent and the read records SESSION_MISSING. */
                    attentionFault = AttentionFaultFor(ex, runner.AlwaysOnOwnSessionName(AlwaysOnXeSessionKind.Attention));
                    var attentionTransient = RecordOnPremAttentionFailure(outcome, attentionFault, ex);

                    if (attentionTransient)
                    {
                        LogTransientCaptureFault(logger, server, "attention", ex);
                    }
                    else if (attentionFault is not null)
                    {
                        logger?.LogWarning("[{Server}] Could not ensure the attention XE session: {Message} — client-timeout collection will record PERMISSIONS until the login is granted ALTER ANY EVENT SESSION",
                            server.Config.DisplayName, ex.Message);
                    }
                    else
                    {
                        logger?.LogError(ex, "[{Server}] Failed to ensure attention XE session: {Message} — client-timeout collection will record SESSION_MISSING until resolved",
                            server.Config.DisplayName, ex.Message);
                    }
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* #7164: a connection that would not open says nothing about the sessions, so it is asked again in a few minutes and keeps
               whatever fault an earlier ensure stored, instead of leaving a fault-less outcome for the hour. */
            if (outcome is not null)
            {
                outcome.DeadlockTransient = true;
                outcome.BlockedProcessTransient = true;
                outcome.AttentionTransient = attentionEnabled;
            }

            logger?.LogError(ex, "[{Server}] Failed to ensure XE sessions: {Message} — the deadlock, blocked-process and client-timeout runs will fail to connect to read them until resolved",
                server.Config.DisplayName, ex.Message);
        }

        return attentionFault;
    }

    /// <summary>#7164: a transient ensure failure leaves no fault for the run: the session is probably running, and the ensure is asked again in a few minutes.</summary>
    private static void LogTransientCaptureFault(ILogger? logger, ServerRuntime server, string captureName, Exception ex) =>
        logger?.LogWarning("[{Server}] Could not ensure the {Capture} XE session because of a transient error: {Message} — asking again in {Minutes} minutes",
            server.Config.DisplayName, captureName, ex.Message, (int)TransientRetryInterval.TotalMinutes);

    /// <summary>#6893: a denied create is a permission state the run records as PERMISSIONS, so it is a Warning, like the client-timeout session's (#5640). Any other failure is a capture that broke.</summary>
    private static void LogCaptureFault(ILogger? logger, ServerRuntime server, string captureName, string collectorWord, XeEnsureFailure fault, Exception ex)
    {
        if (fault.IsPermission)
        {
            logger?.LogWarning("[{Server}] Could not ensure the {Capture} XE session: {Message} — {Collector} collection will record PERMISSIONS until the login is granted ALTER ANY EVENT SESSION",
                server.Config.DisplayName, captureName, ex.Message, collectorWord);
        }
        else
        {
            logger?.LogError(ex, "[{Server}] Failed to ensure {Capture} XE session: {Message} — {Collector} collection will record SESSION_MISSING until resolved",
                server.Config.DisplayName, captureName, ex.Message, collectorWord);
        }
    }

    /// <summary>
    /// Azure SQL DB: one database-scoped session pair per monitored database (#1535), using the
    /// runner's shared database list (master enumeration + fallback + ExcludedDatabases) and
    /// per-database connections. Master is skipped — database-scoped sessions can't be created in
    /// logical master. Failure isolation is per database AND per capture: one broken database (or
    /// one broken session) never blocks the rest.
    /// </summary>
    private static async Task<AttentionEnsureFault?> EnsureDatabaseScopedAsync(
        ServerRuntime server, DarlingCollectorRunner runner, ILogger? logger, bool attentionEnabled, CaptureEnsureOutcome? outcome,
        Dictionary<string, int> openFailures, CancellationToken cancellationToken)
    {
        /* #6893: how each of the deadlock and blocked-process creates went, per database. */
        var deadlockTally = new CaptureTally();
        var blockedTally = new CaptureTally();

        /* #7639: the client-timeout create per database too, for the run note Lite's client-timeout run carries. Its PERMISSIONS fault
           below keeps its own rule (every database denied). */
        var attentionTally = new CaptureTally();

        /* #5640 (H2): the databases where the client-timeout create was refused for permission, against the databases it was tried
           in. The run records PERMISSIONS only when EVERY database refused it; a refusal in some leaves the survivors' read real. */
        var attentionTried = 0;
        AttentionEnsureFault? attentionDenied = null;
        var attentionDeniedIn = 0;
        List<string> databases;
        var listMatchesNone = false;
        try
        {
            /* No #3477 scope here, deliberately: this list provisions the always-on SESSIONS for two
               collectors (deadlocks, blocked_process_report), each of which may carry a DIFFERENT
               scope — the scope is a COLLECTION predicate on each collector's own read fan-out, while
               the session inventory stays server-shaped. An unread session's ring buffer is bounded
               server-side; a session dropped because ONE collector was scoped would blind the other.
               The opt-in long-query trace is the other rule: it follows its own collector's scope
               (ReconcileLongQueryCompletionsAzureAsync). */
            databases = runner.AzureDatabaseListOverrideForTests is { } listOverride
                ? await listOverride(server, cancellationToken)
                : await runner.GetAzureDatabaseListAsync(server, databaseScope: null, cancellationToken);

            /* #7639: the server's "Databases that get Extended Events sessions" list narrows the creates, after the excluded databases
               (the list above already leaves those out, so they win). Empty = every database. A database left off is never attempted, so
               it is neither refused nor in any run note, and a per-install session already there is left alone. */
            var beforeTheList = databases;
            databases = XeSessionDatabaseList.Apply(databases, server.Config.XeSessionDatabases).ToList();
            listMatchesNone = XeSessionDatabaseList.MatchesNone(beforeTheList, server.Config.XeSessionDatabases, databases);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogError(ex, "[{Server}] Failed to enumerate databases for XE sessions: {Message} — the deadlock and blocked-process runs fail the same enumeration until resolved",
                server.Config.DisplayName, ex.Message);
            return null;
        }

        foreach (var databaseName in databases)
        {
            cancellationToken.ThrowIfCancellationRequested();

            /* Logical master can't host database-scoped event sessions. */
            if (string.Equals(databaseName, "master", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            SqlConnection? connection = null;
            IAlwaysOnXeDatabase? database = null;
            var opened = false;
            try
            {
                if (runner.AlwaysOnXeDatabaseForTests is { } open)
                {
                    database = await open(server, databaseName, cancellationToken);
                }
                else if (runner.AlwaysOnXeConnectionForTests is { } openConnection)
                {
                    database = DarlingAlwaysOnXeSessions.WithReadOnlyIntent(
                        runner, server, databaseName,
                        await openConnection(server, databaseName, LongQueryTraceConnectionString(server, databaseName), cancellationToken));
                }
                else
                {
                    connection = await runner.OpenAzureDatabaseConnectionAsync(server, databaseName, cancellationToken);
                    database = DarlingAlwaysOnXeSessions.WithReadOnlyIntent(
                        runner, server, databaseName, new DarlingAlwaysOnXeSessions.Database(connection));
                }

                opened = true;
                openFailures.Remove(databaseName);

                /* #4961: the shared session when it is usable, this install's own when it is not, and back again. */
                deadlockTally.Record(databaseName, await DarlingAlwaysOnXeSessions.EnsureAsync(
                    database, runner, server, databaseName, AlwaysOnXeSessionKind.Deadlock, "deadlock", logger, cancellationToken, outcome));
                blockedTally.Record(databaseName, await DarlingAlwaysOnXeSessions.EnsureAsync(
                    database, runner, server, databaseName, AlwaysOnXeSessionKind.BlockedProcess, "blocked process", logger, cancellationToken, outcome));
                if (attentionEnabled)
                {
                    attentionTried++;
                    var denied = await DarlingAlwaysOnXeSessions.EnsureAsync(
                        database, runner, server, databaseName, AlwaysOnXeSessionKind.Attention, "client timeout", logger, cancellationToken, outcome);
                    attentionTally.Record(databaseName, denied);
                    if (denied is { IsPermission: true })
                    {
                        attentionDenied ??= new AttentionEnsureFault(denied.Message);
                        attentionDeniedIn++;
                    }
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                /* #11261: the open failures of this database in a row, this one included. */
                var openFailuresInARow = 0;
                if (!opened)
                {
                    openFailures.TryGetValue(databaseName, out openFailuresInARow);
                    openFailures[databaseName] = ++openFailuresInARow;
                }

                var pastTheLimit = openFailuresInARow >= MaxTransientOpenFailures;
                logger?.LogWarning("[{Server}] [{Database}] Failed to open a connection for XE session ensure: {Message}{Cadence}",
                    server.Config.DisplayName, databaseName, ex.Message,
                    pastTheLimit
                        ? $" (failed to open {openFailuresInARow} times in a row, so its sessions are recorded as not ensured and it is asked again at the hourly ensure)"
                        : string.Empty);

                /* #11242: a connection that would not open says nothing about the sessions (a firewall that was down for a minute, a
                   database that was paused), so the database records no fault and the outcome is transient: the runs read the sessions
                   as they did before the ensure and the worker asks again in TransientRetryInterval, not at the hourly ensure. The
                   databases that did open keep their results. Error 40615 is deliberately not in SqlErrorClassification's transient
                   list, so the open's own failure is what marks this, whatever the error number. A failure after the open (a create
                   refused, a probe that failed) is recorded below as before.
                   #11261: that holds for the first MaxTransientOpenFailures - 1 failures in a row. A database the login can never open
                   (error 4060 or 916) fails the same way for as long as the service runs, and the error number cannot tell it from a
                   failover or a serverless resume (4060 is both), so the count does. From the limit on, the database is recorded as
                   unreached below, the way it was before #11242, and it no longer holds the worker to the five-minute retry. A
                   successful open resets the count. */
                if (!opened && !pastTheLimit)
                {
                    if (outcome is not null)
                    {
                        outcome.DeadlockTransient = true;
                        outcome.BlockedProcessTransient = true;
                        outcome.AttentionTransient |= attentionEnabled;
                    }

                    continue;
                }

                /* #6893: a database that failed after it opened has neither session ensured. */
                var unreached = new XeEnsureFailure($"The database could not be reached to create its XE sessions: {ex.Message}", IsPermission: false);
                deadlockTally.Record(databaseName, unreached);
                blockedTally.Record(databaseName, unreached);
                if (attentionEnabled)
                {
                    attentionTally.Record(databaseName, unreached);
                }
            }
            finally
            {
                (database as IDisposable)?.Dispose();
                connection?.Dispose();
            }
        }

        if (outcome is not null)
        {
            (outcome.Deadlock, outcome.DeadlockPartialNote) = deadlockTally.Result();
            (outcome.BlockedProcess, outcome.BlockedProcessPartialNote) = blockedTally.Result();

            /* The note is the run's: a client-timeout create refused everywhere is the PERMISSIONS fault returned below, or no fault at all.
               #8528: the whole-server failure, permission or not, is kept for the Capture Down detail alone. */
            (outcome.Attention, outcome.AttentionPartialNote) = attentionTally.Result();

            /* A list that names no database the server has attempts nothing and refuses nothing, so the tallies are empty. The two
               runs say so in their note instead of recording SUCCESS with no rows and no reason. */
            if (listMatchesNone)
            {
                outcome.DeadlockPartialNote = XeSessionDatabaseList.MatchesNoDatabaseNote;
                outcome.BlockedProcessPartialNote = XeSessionDatabaseList.MatchesNoDatabaseNote;
                outcome.AttentionPartialNote = attentionEnabled ? XeSessionDatabaseList.MatchesNoDatabaseNote : null;
            }
        }

        return attentionTried > 0 && attentionDeniedIn == attentionTried ? attentionDenied : null;
    }

    /// <summary>
    /// #6893: how one capture's create went across the monitored databases. A session that exists in no database the collector would
    /// read is a fault for the run (PERMISSIONS when every refusal was a denial, otherwise SESSION_MISSING with the first refusal's
    /// message). A session missing from only some is a partial note on the run, in the wording every other partial loss uses.
    /// </summary>
    private sealed class CaptureTally
    {
        private readonly List<string> _failed = new();
        private readonly HashSet<string> _seen = new(StringComparer.OrdinalIgnoreCase);
        private XeEnsureFailure? _first;
        private bool _allPermission = true;

        public void Record(string database, XeEnsureFailure? failure)
        {
            /* A database counts once: an unreachable one is recorded by the catch, after the ensure may already have recorded it. */
            if (!_seen.Add(database))
            {
                return;
            }

            if (failure is not null)
            {
                _failed.Add(database);
                _first ??= failure;
                _allPermission &= failure.IsPermission;
            }
        }

        public (XeEnsureFailure? Fault, string? PartialNote) Result()
        {
            if (_seen.Count == 0 || _failed.Count == 0)
            {
                return (null, null);
            }

            if (_failed.Count == _seen.Count)
            {
                return (_first! with { IsPermission = _allPermission }, null);
            }

            return (null, EnumeratedCollectorDriver.BuildPartialFailureNote(_failed.Count, _seen.Count, _failed, _first!.Message));
        }
    }

    /// <summary>The deadlock session's create and start (#8146): the ring_buffer clause carries <c>max_events_limit</c> through <see cref="RingBufferTarget.Sql"/>.</summary>
    internal static string BuildDeadlockOnPremCreateSql(int ringBufferMaxEvents) => $@"
CREATE EVENT SESSION [{DeadlocksCollector.XeSessionName}]
ON SERVER
ADD EVENT sqlserver.xml_deadlock_report
{RingBufferTarget.Sql(ringBufferMaxEvents)}
WITH
(
    MAX_DISPATCH_LATENCY = 5 SECONDS,
    EVENT_RETENTION_MODE = ALLOW_SINGLE_EVENT_LOSS,
    MEMORY_PARTITION_MODE = NONE,
    STARTUP_STATE = ON
);

ALTER EVENT SESSION [{DeadlocksCollector.XeSessionName}] ON SERVER STATE = START;";

    /// <summary>Ensures the deadlock session. Returns true when it started a stopped session or created a missing one (#8528), false when the session was running.</summary>
    private static async Task<bool> EnsureDeadlockOnPremAsync(
        SqlConnection connection, ServerRuntime server, int ringBufferMaxEvents, ILogger? logger, CancellationToken cancellationToken)
    {
        ServerSessionState state;
        using (var cmd = new SqlCommand(@"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

SELECT /* PerformanceMonitorDarling */
    is_running = CASE WHEN dxs.name IS NOT NULL THEN 1 ELSE 0 END
FROM sys.server_event_sessions AS ses
LEFT JOIN sys.dm_xe_sessions AS dxs
  ON dxs.name = ses.name
WHERE ses.name = @session_name;", connection))
        {
            cmd.CommandTimeout = 60;
            cmd.Parameters.Add(new SqlParameter("@session_name", SqlDbType.NVarChar, 128) { Value = DeadlocksCollector.XeSessionName });
            state = ServerSessionStateOf(await cmd.ExecuteScalarAsync(cancellationToken));
        }

        return await StartOrCreateServerSessionAsync(
            state,
            start: async () =>
            {
                using var startCmd = new SqlCommand(
                    $"ALTER EVENT SESSION [{DeadlocksCollector.XeSessionName}] ON SERVER STATE = START;", connection);
                startCmd.CommandTimeout = 60;
                await startCmd.ExecuteNonQueryAsync(cancellationToken);
                logger?.LogInformation("[{Server}] Started deadlock XE session", server.Config.DisplayName);
            },
            create: async () =>
            {
                /* MEMORY_PARTITION_MODE = NONE for AWS RDS compatibility (mirrors Lite). */
                using var createCmd = new SqlCommand(BuildDeadlockOnPremCreateSql(ringBufferMaxEvents), connection);
                createCmd.CommandTimeout = 60;
                await createCmd.ExecuteNonQueryAsync(cancellationToken);
                logger?.LogInformation("[{Server}] Created and started deadlock XE session", server.Config.DisplayName);
            });
    }

    /// <summary>The blocked-process session's create and start (#8146): the ring_buffer clause carries <c>max_events_limit</c> through <see cref="RingBufferTarget.Sql"/>.</summary>
    internal static string BuildBlockedProcessOnPremCreateSql(int ringBufferMaxEvents) => $@"
CREATE EVENT SESSION [{BlockedProcessReportCollector.XeSessionName}]
ON SERVER
ADD EVENT sqlserver.blocked_process_report
{RingBufferTarget.Sql(ringBufferMaxEvents)}
WITH
(
    MAX_DISPATCH_LATENCY = 5 SECONDS,
    STARTUP_STATE = ON
);

ALTER EVENT SESSION [{BlockedProcessReportCollector.XeSessionName}] ON SERVER STATE = START;";

    /// <summary>Ensures the blocked-process session. Returns true when it started a stopped session or created a missing one (#8528), false when the session was running.</summary>
    private static async Task<bool> EnsureBlockedProcessOnPremAsync(
        SqlConnection connection, ServerRuntime server, DarlingCollectorRunner runner, int ringBufferMaxEvents, ILogger? logger, CancellationToken cancellationToken)
    {
        /* Blocked process threshold bootstrap. A server that answers is read on every ensure, so one that fails over to a replica
           with a threshold of 0 behind the same connection string is configured on the next ensure (#9743). A server that refuses it
           is asked once per process and once more after its connection settings change: sp_configure is unavailable on AWS RDS
           (parameter groups there), and a login without ALTER SETTINGS is refused too. The refusal is tolerated, logged once with
           the platform's remedy, and not repeated (mirrors Lite). */
        var bootstrap = await runner.BlockedProcessThresholdBootstrap.RunAsync(server.ServerId, server.ConnectionString, async () =>
        {
            using var thresholdCmd = new SqlCommand(@"
DECLARE
    @threshold integer;

SELECT
    @threshold = CONVERT(integer, c.value_in_use)
FROM sys.configurations AS c
WHERE c.name = N'blocked process threshold (s)';

IF @threshold = 0
BEGIN
    EXECUTE sys.sp_configure
        N'show advanced options',
        1;

    RECONFIGURE;

    EXECUTE sys.sp_configure
        N'blocked process threshold (s)',
        5;

    RECONFIGURE;
END;

SELECT @threshold;", connection);
            thresholdCmd.CommandTimeout = 60;
            var result = await thresholdCmd.ExecuteScalarAsync(cancellationToken);
            return result as int? ?? 0;
        }, ErrorNumbersOf);

        if (bootstrap.Outcome == BlockedProcessThresholdOutcome.Configured)
        {
            logger?.LogInformation("[{Server}] Configured blocked process threshold to 5 seconds", server.Config.DisplayName);
        }
        else if (bootstrap.Refusal is { } refusal)
        {
            logger?.LogInformation("[{Server}] {Message}", server.Config.DisplayName, BlockedProcessThresholdBootstrap.RefusalMessage(server.Target, ErrorMessagesOf(refusal)));
        }

        ServerSessionState state;
        using (var cmd = new SqlCommand(@"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

SELECT /* PerformanceMonitorDarling */
    is_running = CASE WHEN dxs.name IS NOT NULL THEN 1 ELSE 0 END
FROM sys.server_event_sessions AS ses
LEFT JOIN sys.dm_xe_sessions AS dxs
  ON dxs.name = ses.name
WHERE ses.name = @session_name;", connection))
        {
            cmd.CommandTimeout = 60;
            cmd.Parameters.Add(new SqlParameter("@session_name", SqlDbType.NVarChar, 128) { Value = BlockedProcessReportCollector.XeSessionName });
            state = ServerSessionStateOf(await cmd.ExecuteScalarAsync(cancellationToken));
        }

        return await StartOrCreateServerSessionAsync(
            state,
            start: async () =>
            {
                using var startCmd = new SqlCommand(
                    $"ALTER EVENT SESSION [{BlockedProcessReportCollector.XeSessionName}] ON SERVER STATE = START;", connection);
                startCmd.CommandTimeout = 60;
                await startCmd.ExecuteNonQueryAsync(cancellationToken);
                logger?.LogInformation("[{Server}] Started blocked process XE session", server.Config.DisplayName);
            },
            create: async () =>
            {
                using var createCmd = new SqlCommand(BuildBlockedProcessOnPremCreateSql(ringBufferMaxEvents), connection);
                createCmd.CommandTimeout = 60;
                await createCmd.ExecuteNonQueryAsync(cancellationToken);
                logger?.LogInformation("[{Server}] Created and started blocked process XE session", server.Config.DisplayName);
            });
    }

    /// <summary>
    /// The client-timeout session (#5640), server-scoped, through the shared builder (<see cref="AlwaysOnXeSessions.BuildAttentionServerCreateSql"/>):
    /// start it when it exists but is not running, create and start it when it does not exist, and replace it when a session of
    /// that name has another definition (L4). Gated on the attention collector being enabled for the server by the caller
    /// (<see cref="EnsureAllAsync"/>): the session captures statement text, so it is not brought back for a server that does not
    /// read it. Turning the collector on again ensures it at the next sweep.
    /// </summary>
    /// <returns>True when it started a stopped session or created one (#8528); false when the session was running, or was left with another definition.</returns>
    private static async Task<bool> EnsureAttentionOnPremAsync(SqlConnection connection, ServerRuntime server, string sessionName, ILogger? logger, CancellationToken cancellationToken)
    {
        ServerSessionState state;
        async Task<object?> ProbeAsync(bool committedRead, CancellationToken token)
        {
            using var cmd = new SqlCommand(AlwaysOnXeSessions.BuildAttentionServerProbeSql("PerformanceMonitorDarling", committedRead), connection);
            cmd.CommandTimeout = 60;
            cmd.Parameters.Add(new SqlParameter("@session_name", SqlDbType.NVarChar, 128) { Value = sessionName });
            return await cmd.ExecuteScalarAsync(token);
        }

        {
            /* #9675: the first probe is a dirty read, so it can read another entry's session, still being created on the same instance,
               as another definition. A mismatch is read again, committed, before anything is dropped. */
            var result = await AlwaysOnXeSessions.ConfirmAttentionMismatchAsync(
                await ProbeAsync(committedRead: false, cancellationToken),
                token => ProbeAsync(committedRead: true, token),
                AlwaysOnXeSessions.AttentionMismatchConfirmPause,
                cancellationToken);
            state = ServerSessionStateOf(result);

            /* #5640 (L4): the name is ours, so a session of it with other events, actions or targets is an older definition of our
               own session. Without the event_counter the count is NULL on every read, and without the ring buffer the read returns
               zero rows as SUCCESS forever. Dropped and recreated once per connect, logged once; if the recreated session still
               reads as another definition, it is left alone. */
            if (result is int mismatch && mismatch == AlwaysOnXeSessions.AttentionDefinitionMismatch)
            {
                if (server.AttentionXeDefinitionReplaced)
                {
                    logger?.LogDebug("[{Server}] The attention XE session still has another definition after it was replaced on this connection; left as it is", server.Config.DisplayName);
                    return false;
                }

                server.AttentionXeDefinitionReplaced = true;
                logger?.LogWarning("[{Server}] The attention XE session {Session} has a definition other than this version's (events, actions or targets): dropping it and creating it again", server.Config.DisplayName, sessionName);
                await AlwaysOnXeSessions.DropAttentionMismatchAsync(
                    async token =>
                    {
                        using var dropCmd = new SqlCommand(AlwaysOnXeSessions.BuildAttentionServerDropSql(sessionName), connection);
                        dropCmd.CommandTimeout = 60;
                        await dropCmd.ExecuteNonQueryAsync(token);
                    },
                    token => ProbeAsync(committedRead: true, token),
                    cancellationToken);

                /* The dropped session is created again below. */
                state = ServerSessionState.Absent;
            }
        }

        return await StartOrCreateServerSessionAsync(
            state,
            start: async () =>
            {
                using var startCmd = new SqlCommand(AlwaysOnXeSessions.BuildAttentionServerStartSql(sessionName), connection);
                startCmd.CommandTimeout = 60;
                await startCmd.ExecuteNonQueryAsync(cancellationToken);
                logger?.LogInformation("[{Server}] Started attention XE session", server.Config.DisplayName);
            },
            create: async () =>
            {
                using var createCmd = new SqlCommand(AlwaysOnXeSessions.BuildAttentionServerCreateSql(sessionName), connection);
                createCmd.CommandTimeout = 60;
                await createCmd.ExecuteNonQueryAsync(cancellationToken);
                logger?.LogInformation("[{Server}] Created and started attention XE session", server.Config.DisplayName);
            });
    }

    /// <summary>
    /// Reconciles the OPT-IN long-query completion XE session (#1496) to the collector's enabled flag —
    /// Erik's dedicated switch, default OFF. ENABLED: create/start the session (server-scoped on
    /// on-prem/MI/RDS; database-scoped in every monitored database on Azure SQL DB, #1535). DISABLED:
    /// DROP the session on the monitored server(s) — the server-side session is the actual busy-server
    /// cost, so merely skipping collection is not enough. Unlike <see cref="EnsureAllAsync"/> (which is
    /// unconditional create-only, run once per connect), this is called from the per-server sweep and
    /// its lifecycle FOLLOWS the flag both ways; the DarlingWorker state-tracks the last-applied value so
    /// this only opens a connection when the desired state actually changes. Failures propagate to the
    /// caller (the worker logs + leaves the applied state unchanged so the next sweep retries).
    ///
    /// <para><b>Returns the run-record note the reconcile owes the collector (#3754), or null.</b> On Azure
    /// SQL DB the session is per database, so "reconciled" has a middle state a server-scoped session
    /// cannot have: created in SOME monitored databases and refused in others. Before #3754 the Azure arm
    /// caught every per-database failure, logged it, and returned as if it had succeeded — so the worker
    /// latched the state as applied and never retried, and the collector's run then read the databases
    /// whose session did not exist, found nothing (the tolerant ring-buffer read returns zero rows for an
    /// absent session, by design), and recorded SUCCESS. On the issue's server that was EVERY database,
    /// every sweep: the CREATE was rejected in each one and <c>get_collection_health</c> reported the
    /// collector HEALTHY. Now: every database refused THROWS the first failure, exactly as the
    /// server-scoped arm has always thrown its one CREATE failure and as the runners' per-database loops
    /// throw when all databases fail (#2623), so the worker does not latch and the run is classified
    /// <c>SESSION_MISSING</c>; some databases refused returns the #2623 partial note naming them, which the
    /// worker merges onto the run's row. Null is the clean reconcile, and the disabled (DROP) arm's answer.
    /// A drop failure is not a capture outage, so it is not scored; on Azure SQL DB it throws
    /// <see cref="LongQueryTraceDropException"/> after every database was tried, and on every other engine the drop of the
    /// server's session throws it too, and the worker retries it with a cap, as Lite does.</para>
    /// <para><paramref name="pass"/>: which part runs (<see cref="LongQueryTracePass"/>). It changes only the Azure
    /// SQL DB arm, because the server-scoped arm has no drop while enabled.</para>
    /// <para><paramref name="createFailureWarned"/>: a create that already logged its failure at Warning (#4964). The
    /// Azure arm then logs the create side's failures at Debug, so a create that fails on every sweep warns once.</para>
    /// <para><paramref name="instanceGuard"/>: for a server's own session (every engine but Azure SQL Database), says whether
    /// another registration of this install keeps the trace on the same instance (#4961). It is called only when the trace is
    /// off and the drop is about to run, and a positive match leaves the session in place. Null means no registration keeps it.</para>
    /// <para><paramref name="outcome"/>: what the reconcile leaves for the worker beyond the note
    /// (<see cref="LongQueryTraceReconcileOutcome"/>, #4961). Null when the caller reads none.</para>
    /// </summary>
    public static async Task<string?> ReconcileLongQueryCompletionsAsync(
        ServerRuntime server,
        DarlingCollectorRunner runner,
        bool enabled,
        LongQueryTracePass pass,
        IReadOnlyList<LongQueryTraceRegistration> registrations,
        IReadOnlyList<string> serverSeparatelyMonitored,
        bool createFailureWarned,
        ILogger? logger,
        CancellationToken cancellationToken,
        Func<Task<LongQueryTraceInstanceGuard>>? instanceGuard = null,
        LongQueryTraceReconcileOutcome? outcome = null)
    {
        /* Belt to the worker's braces: the caller gates on engine (a PostgreSQL target has no XE to
           reconcile), but this method constructs a SqlConnection from the engine-ambiguous connection
           string below, so it enforces its own precondition rather than trusting every present and future
           caller — the exact trust that put "Keyword not supported: 'host'" in the sweep log once a minute. */
        if (server.Target.Engine != PerformanceMonitor.Collectors.CollectorTargetEngine.SqlServer)
        {
            return null;
        }

        /* #4961: no install id, no session. Nothing is created and the session is never named from the legacy constant: an
           enabled trace throws, so the worker records the fault and the run reads SESSION_MISSING; a disabled one has no
           session of this install's to drop. */
        var sessionName = runner.LongQuerySessionName();
        if (sessionName is null)
        {
            if (!enabled)
            {
                return null;
            }

            throw new InvalidOperationException("The long-query trace was not created: this install has no id to name its Extended Events session.");
        }

        if (server.Target.IsAzureSqlDb)
        {
            return await ReconcileLongQueryCompletionsAzureAsync(server, runner, sessionName, enabled, pass, registrations, serverSeparatelyMonitored, createFailureWarned, logger, outcome, cancellationToken);
        }

        /* #4961: the session older versions shared between installs is dropped once, whether the trace is on or off, and the
           drop is recorded. Its failure waits until the per-install work has run, then takes the retry cap. */
        var legacy = runner.LegacyLongQuery;
        var legacyPass = await legacy.BeginPassAsync(server, pass, logger, cancellationToken);
        Task DropLegacyOnServer(string legacyName, CancellationToken token) => DropSessionOnServerAsync(server, runner, legacyName, token);

        if (!enabled)
        {
            await legacyPass.DropAsync(string.Empty, DropLegacyOnServer, cancellationToken);

            /* #4961: two registrations of this install can reach one instance under different host names, and one drop
               stops the trace the other keeps. A positive match leaves the session, and the reconcile counts as done, so
               no later sweep connects for it: the registration that keeps it drops it when it turns its own trace off. A
               name that is not known matches nothing, and the drop runs as it always did. The guard is resolved here, not
               before, so a server that never reaches this drop reads nothing. The legacy session was dropped above either way. */
            var keptByAnother = instanceGuard is not null && (await instanceGuard()).Kept;
            if (keptByAnother)
            {
                logger?.LogInformation(
                    "[{Server}] Long-query completion XE session left in place: another registration of this install keeps it on the same instance",
                    server.Config.DisplayName);
            }
            else
            {
                await DropLongQueryCompletionsOnServerAsync(server, runner, sessionName, cancellationToken);
            }

            if (legacyPass.ToException(Array.Empty<string>(), createNote: null, onServer: true) is { } legacyDropFailure)
            {
                throw legacyDropFailure;
            }

            /* A removal logs its own line. */
            if (!keptByAnother && pass != LongQueryTracePass.Removal)
            {
                logger?.LogInformation("[{Server}] Long-query completion XE session reconciled OFF (collector disabled)", server.Config.DisplayName);
            }

            return null;
        }

        await legacyPass.DropAsync(string.Empty, DropLegacyOnServer, cancellationToken);

        await EnsureLongQueryCompletionsOnServerAsync(server, runner, sessionName, logger, cancellationToken);

        /* One server-scoped session: it either exists now or the CREATE above threw. There is no partial. A failed legacy
           drop is the one thing left to report, after the create it did not stop. */
        if (legacyPass.ToException(Array.Empty<string>(), createNote: null, onServer: true) is { } legacyCreateFailure)
        {
            throw legacyCreateFailure;
        }

        return null;
    }

    /// <summary>
    /// The connection string for one database on an Azure SQL Database server: the registration's own, so a registration
    /// with read-only intent opens a read-only connection (#4961).
    /// </summary>
    internal static string LongQueryTraceConnectionString(ServerRuntime server, string databaseName) =>
        SqlServerTargetProvider.Instance.WithDatabase(server.ConnectionString, databaseName);

    /// <summary>Whether the connection string asks for read-only intent (#4961).</summary>
    internal static bool HasReadOnlyIntent(string connectionString) =>
        new SqlConnectionStringBuilder(connectionString).ApplicationIntent == ApplicationIntent.ReadOnly;

    /// <summary>
    /// The registration's own connection string with the read-only intent forced off (#4961): the connection a session's
    /// definition is created and dropped over. A session cannot be created or dropped over a read-only connection, and a
    /// definition made on the primary replicates to the replicas.
    /// </summary>
    internal static string WithoutReadOnlyIntent(string connectionString)
    {
        var builder = new SqlConnectionStringBuilder(connectionString);
        builder.ApplicationIntent = ApplicationIntent.ReadWrite;
        return builder.ConnectionString;
    }

    /// <summary>
    /// The steps one Azure SQL Database database's drop takes for a registration, in order, with the connection string each
    /// one opens (#4961). A session that runs on a read-only replica is stopped over a connection to that replica, and only
    /// then dropped over a connection to the primary: so a registration with read-only intent stops it over its own
    /// connection and drops it over one without the intent, and every other registration drops it once over its own. Pure,
    /// so the production drop and the test seam read the same plan.
    /// </summary>
    internal static IReadOnlyList<(LongQueryTraceStep Step, string ConnectionString)> LongQueryTraceDropStepsFor(string ownConnectionString)
    {
        if (!HasReadOnlyIntent(ownConnectionString))
        {
            return new[] { (LongQueryTraceStep.Drop, ownConnectionString) };
        }

        return new[]
        {
            (LongQueryTraceStep.Stop, ownConnectionString),
            (LongQueryTraceStep.Drop, WithoutReadOnlyIntent(ownConnectionString)),
        };
    }

    /// <summary>
    /// Whether a failed create is a read-only database's refusal (error 3906): the error itself, or the one an exception
    /// wraps (#4961).
    /// </summary>
    internal static bool IsReadOnlyDatabaseRefusal(Exception? ex) =>
        LongQueryTraceDatabases.IsReadOnlyDatabaseRefusal(ErrorNumbersOf(ex));

    /// <summary>
    /// The numbers of the SQL errors a failure carries: its own and those of the exceptions it wraps. The shared project has
    /// no SqlClient, so each app reads them off its own exception (#4961).
    /// </summary>
    internal static List<int> ErrorNumbersOf(Exception? ex)
    {
        var numbers = new List<int>();
        for (var current = ex; current is not null; current = current.InnerException)
        {
            if (current is SqlException sql)
            {
                numbers.AddRange(sql.Errors.Cast<SqlError>().Select(e => e.Number));
            }
        }

        return numbers;
    }

    /// <summary>
    /// The messages of the SQL errors a failure carries, in the order the server sent them: its own and those of the exceptions it
    /// wraps. A SqlException's Message joins them with line breaks, so the blocked process threshold refusal line names each one
    /// from here (#9818). The shared project has no SqlClient, so each app reads them off its own exception.
    /// </summary>
    internal static List<string> ErrorMessagesOf(Exception? ex)
    {
        var messages = new List<string>();
        for (var current = ex; current is not null; current = current.InnerException)
        {
            if (current is SqlException sql)
            {
                messages.AddRange(sql.Errors.Cast<SqlError>().Select(e => e.Message));
            }
        }

        return messages;
    }

    /// <summary>
    /// Whether a failed start is the replica's answer for a definition it does not show (error 15151): the error itself, or
    /// the one an exception wraps (#4961).
    /// </summary>
    internal static bool IsEventSessionNotVisible(Exception? ex) =>
        LongQueryTraceDatabases.IsEventSessionNotVisible(ErrorNumbersOf(ex));

    /// <summary>
    /// The Azure SQL Database create for a registration with read-only intent in one database (#4961). Over its own
    /// connection, one batch reads whether the definition is visible on its replica, whether the session runs there, and the
    /// legacy probe. The definition is created over a connection without the intent only when the replica shows none: a
    /// session cannot be created on a read-only replica, and the definition replicates from the primary. The session is
    /// started over the registration's own connection when it does not run there, because run state is per replica. So a
    /// cycle where the definition exists and the session runs opens only the registration's own connection. A test replaces
    /// each step's open and work, and what the check reads (<see cref="DarlingCollectorRunner.LongQueryTraceReplicaStateForTests"/>).
    /// <para>The replica may not show the primary's definition yet, one this cycle created or one already there (#8146: the
    /// recreate's, before its follow-up create pass). A start it then refuses with
    /// <see cref="LongQueryTraceDatabases.EventSessionNotVisibleErrorNumber"/> is logged at Debug and records no fault: the
    /// next sweep checks again and starts the session. That grace lasts <see cref="LongQueryTraceDatabases.RetryInterval"/> from
    /// the first such refusal (<see cref="DarlingCollectorRunner.LongQueryStartRefusalWithinGrace"/>); after it the refusal is a
    /// failure, and a start that succeeds or a replica that shows the definition ends it. Any other refusal, and the same
    /// refusal after a definition the replica already showed, is a failure like any other.</para>
    /// </summary>
    /// <returns>True when that start was refused and left for the next sweep.</returns>
    private static async Task<bool> EnsureLongQueryCompletionsReadOnlyIntentAsync(
        ServerRuntime server, DarlingCollectorRunner runner, string databaseName, string sessionName, ILogger? logger, CancellationToken cancellationToken)
    {
        var own = LongQueryTraceConnectionString(server, databaseName);
        var stepOverride = runner.LongQueryTraceStepOverrideForTests;

        /* Production holds its own connection for the check and the start; a test opens none. */
        using var ownConnection = stepOverride is null ? new SqlConnection(own) : null;

        LongQueryTraceReplicaState replica;
        if (ownConnection is null)
        {
            await stepOverride!(server, databaseName, own, LongQueryTraceStep.Check, sessionName, cancellationToken);
            replica = runner.LongQueryTraceReplicaStateForTests?.Invoke(server, databaseName) ?? default;
            if (runner.LegacyLongQueryPresentForTests is { } present && await present(server, databaseName, cancellationToken))
            {
                runner.LegacyLongQuery.NoteFound(server, databaseName, logger);
            }
        }
        else
        {
            await ownConnection.OpenAsync(cancellationToken);
            replica = await CheckLongQueryCompletionsReplicaAsync(ownConnection, server, databaseName, sessionName, runner.LegacyLongQuery, logger, cancellationToken);
        }

        /* #8146: the replica shows the definition, so a lag it had is over; a refusal from here on is a failure at once. */
        if (replica.DefinitionExists)
        {
            runner.ClearLongQueryStartRefusal(server.ServerId, databaseName);
        }

        if (!replica.DefinitionExists)
        {
            var withoutIntent = WithoutReadOnlyIntent(own);
            try
            {
                if (ownConnection is null)
                {
                    if (runner.LongQueryTraceDefinitionOnPrimaryForTests?.Invoke(server, databaseName) != true)
                    {
                        await RunLongQueryTraceStepAsync(stepOverride!, server, databaseName, withoutIntent, LongQueryTraceStep.CreateDefinition, sessionName, cancellationToken);
                    }
                }
                else
                {
                    using var definition = new SqlConnection(withoutIntent);
                    await definition.OpenAsync(cancellationToken);
                    await CreateLongQueryCompletionsDefinitionAzureAsync(definition, server, databaseName, sessionName, runner.RingBufferMaxEvents, logger, cancellationToken);
                }
            }
            catch (SqlException ex) when (IsBenignXeSessionAlreadyPresent(ex))
            {
                /* Already present per the engine: the reader tolerates it (#1251). */
            }
        }
        else if (replica.Running)
        {
            return false;
        }

        try
        {
            if (ownConnection is null)
            {
                await RunLongQueryTraceStepAsync(stepOverride!, server, databaseName, own, LongQueryTraceStep.Start, sessionName, cancellationToken);
            }
            else
            {
                await StartLongQueryCompletionsAzureAsync(ownConnection, sessionName, cancellationToken);
            }
        }
        catch (SqlException ex) when (IsBenignXeSessionAlreadyPresent(ex))
        {
            /* Already started per the engine: the reader tolerates it (#1251). */
        }
        /* #4961, #8146: the replica showed no definition, and the primary holds one now, whether this pass created it or found it
           (a recreate's, or an earlier pass's, that the replica has not caught up with). For up to an hour from the first such
           refusal it is taken for the replica's lag, and the start waits for the next sweep. Past that it is rethrown, a failure
           like any other, so a replica that never shows the definition is reported. A refusal after a definition the replica
           already showed is a failure at once. */
        catch (Exception ex) when (!replica.DefinitionExists && ex is not OperationCanceledException && IsEventSessionNotVisible(ex))
        {
            if (!runner.LongQueryStartRefusalWithinGrace(server.ServerId, databaseName, runner.LongQueryUtcNow()))
            {
                throw;
            }

            logger?.LogDebug("[{Server}] [{Database}] The replica does not show the long-query completion XE session's definition yet, so the start waits for the next sweep: {Message}",
                server.Config.DisplayName, databaseName, ex.Message);
            return true;
        }

        /* #8146: the session started, or runs already: the replica's lag, if it had one, is over. */
        runner.ClearLongQueryStartRefusal(server.ServerId, databaseName);
        return false;
    }

    /// <summary>
    /// One batch over the registration's own connection: whether the session's definition is visible on its replica, whether the
    /// session runs there, and whether an older install created the legacy session again (#4961).
    /// </summary>
    private static async Task<LongQueryTraceReplicaState> CheckLongQueryCompletionsReplicaAsync(
        SqlConnection connection, ServerRuntime server, string databaseName, string sessionName, DarlingLegacyLongQuerySession legacy, ILogger? logger, CancellationToken cancellationToken)
    {
        var definitionExists = false;
        var running = false;
        var legacyPresent = false;

        using (var cmd = new SqlCommand(@"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

SELECT /* PerformanceMonitorDarling */
    definition_exists = CASE WHEN EXISTS (SELECT 1/0 FROM sys.database_event_sessions AS des WHERE des.name = @session_name) THEN 1 ELSE 0 END,
    is_running = CASE WHEN EXISTS (SELECT 1/0 FROM sys.dm_xe_database_sessions AS xes WHERE xes.name = @session_name) THEN 1 ELSE 0 END;

SELECT /* PerformanceMonitorDarling */
    legacy_present = CASE WHEN EXISTS (SELECT 1/0 FROM sys.database_event_sessions AS les WHERE les.name = @legacy_name) THEN 1 ELSE 0 END;", connection))
        {
            cmd.CommandTimeout = 60;
            cmd.Parameters.Add(new SqlParameter("@session_name", SqlDbType.NVarChar, 128) { Value = sessionName });
            cmd.Parameters.Add(new SqlParameter("@legacy_name", SqlDbType.NVarChar, 128) { Value = DarlingLegacyLongQuerySession.SessionName });
            using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                definitionExists = reader.GetInt32(0) == 1;
                running = reader.GetInt32(1) == 1;
            }

            if (await reader.NextResultAsync(cancellationToken) && await reader.ReadAsync(cancellationToken))
            {
                legacyPresent = reader.GetInt32(0) == 1;
            }
        }

        if (legacyPresent)
        {
            legacy.NoteFound(server, databaseName, logger);
        }

        return new LongQueryTraceReplicaState(definitionExists, running);
    }

    /// <summary>
    /// A test's stand-in for one create or start statement of the Azure per-database ensure: the step handed to
    /// <see cref="DarlingCollectorRunner.LongQueryTraceStepOverrideForTests"/> with the connection string it would open. Its
    /// failure is marked like the statement's (<see cref="MarkLongQueryAzureFailure"/>).
    /// </summary>
    private static async Task RunLongQueryTraceStepAsync(
        Func<ServerRuntime, string, string, LongQueryTraceStep, string, CancellationToken, Task> step,
        ServerRuntime server, string databaseName, string connectionString, LongQueryTraceStep kind, string sessionName, CancellationToken cancellationToken)
    {
        try
        {
            await step(server, databaseName, connectionString, kind, sessionName, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            MarkLongQueryAzureFailure(ex);
            throw;
        }
    }

    /// <summary>
    /// Creates the session's definition when the connection shows none, and does not start it. Returns true when it created
    /// one, false when the definition was already there.
    /// </summary>
    private static async Task<bool> CreateLongQueryCompletionsDefinitionAzureAsync(
        SqlConnection connection, ServerRuntime server, string databaseName, string sessionName, int ringBufferMaxEvents, ILogger? logger, CancellationToken cancellationToken)
    {
        using (var cmd = new SqlCommand(@"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

SELECT /* PerformanceMonitorDarling */
    session_state = des.name
FROM sys.database_event_sessions AS des
WHERE des.name = @session_name;", connection))
        {
            cmd.CommandTimeout = 60;
            cmd.Parameters.Add(new SqlParameter("@session_name", SqlDbType.NVarChar, 128) { Value = sessionName });
            if (await cmd.ExecuteScalarAsync(cancellationToken) != null)
            {
                return false;
            }
        }

        /* #8146: max_events_limit is unverified on Azure SQL Database, so a refused create is retried once without it. */
        await RingBufferTarget.CreateWithoutLimitOnRefusalAsync(ringBufferMaxEvents, async limit =>
        {
            using var createCmd = new SqlCommand(
                LongQueryCompletionsCollector.BuildCreateSessionSql(sessionName, databaseScoped: true, LongQueryCompletionsCollector.DefaultDurationThresholdMicroseconds, limit), connection);
            createCmd.CommandTimeout = 60;
            await ExecuteLongQueryAzureDdlAsync(createCmd, cancellationToken);
        }, ErrorNumbersOf);
        logger?.LogInformation("[{Server}] [{Database}] Created the long-query completion XE session's definition over a connection without read-only intent (database-scoped)", server.Config.DisplayName, databaseName);
        return true;
    }

    /// <summary>Stops the session when it runs on the connection's replica (<see cref="LongQueryCompletionsCollector.BuildStopSessionSql"/>).</summary>
    private static async Task StopLongQueryCompletionsAsync(SqlConnection connection, string sessionName, CancellationToken cancellationToken)
    {
        /* Hyperscale limit (#4961): with several high-availability replicas, a read-only connection lands on one replica the app
           cannot choose, so this stop reaches only that one, and a copy of the session that runs on another replica is not stopped.
           Microsoft Learn describes no way to address one HA replica; it says the read-intent workload is "distributed arbitrarily
           across all available HA replicas": https://learn.microsoft.com/azure/azure-sql/database/service-tier-hyperscale-replicas#connect-to-an-ha-replica */
        using var cmd = new SqlCommand(LongQueryCompletionsCollector.BuildStopSessionSql(sessionName), connection);
        cmd.CommandTimeout = 60;
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    private static async Task StartLongQueryCompletionsAzureAsync(SqlConnection connection, string sessionName, CancellationToken cancellationToken)
    {
        using var startCmd = new SqlCommand($@"
IF NOT EXISTS
(
    SELECT
        1/0
    FROM sys.dm_xe_database_sessions AS xes
    WHERE xes.name = N'{sessionName}'
)
BEGIN
    {LongQueryCompletionsCollector.BuildStartSessionSql(sessionName, databaseScoped: true)}
END;", connection);
        startCmd.CommandTimeout = 60;
        await ExecuteLongQueryAzureDdlAsync(startCmd, cancellationToken);
    }

    /// <summary>
    /// #4961: marks the failure of one create or start of the long-query session in an Azure SQL Database, so the failure line,
    /// the all-refused rethrow's message and the fault the run records carry the caps sentence
    /// (<see cref="AlwaysOnXeSessions.AzureCapsSentence"/>), as the deadlock and blocked-process sessions' do. The engine's
    /// "already there" is no failure, and a read-only database's refusal says its own reason, so neither is marked. Called only
    /// on the Azure SQL Database arm: no cap limits the server-scoped session of any other engine.
    /// </summary>
    private static void MarkLongQueryAzureFailure(Exception ex)
    {
        if (ex is SqlException sql && IsBenignXeSessionAlreadyPresent(sql))
        {
            return;
        }

        AlwaysOnXeSessions.MarkAzureCapsFailure(ex, ErrorNumbersOf(ex));
    }

    /// <summary>Runs one create or start statement of the Azure per-database ensure, and marks its failure (<see cref="MarkLongQueryAzureFailure"/>).</summary>
    private static async Task ExecuteLongQueryAzureDdlAsync(SqlCommand command, CancellationToken cancellationToken)
    {
        try
        {
            await command.ExecuteNonQueryAsync(cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            MarkLongQueryAzureFailure(ex);
            throw;
        }
    }

    /// <summary>
    /// Drops the server-scoped long-query session, on every engine but Azure SQL Database. A failure, the connection's
    /// included, throws <see cref="LongQueryTraceDropException"/> (<see cref="LongQueryTraceDropException.ForServer"/>) like
    /// the Azure arm's drops do, so the worker's cap applies to it (#4964). Left as it was, it reached the worker's general
    /// catch, which warns on every sweep with no end while the trace is off.
    /// </summary>
    private static async Task DropLongQueryCompletionsOnServerAsync(ServerRuntime server, DarlingCollectorRunner runner, string sessionName, CancellationToken cancellationToken)
    {
        try
        {
            await DropSessionOnServerAsync(server, runner, sessionName, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            throw LongQueryTraceDropException.ForServer(ex);
        }
    }

    /// <summary>Drops one session on the server, and lets the failure through as it is.</summary>
    private static async Task DropSessionOnServerAsync(ServerRuntime server, DarlingCollectorRunner runner, string sessionName, CancellationToken cancellationToken)
    {
        /* A test replaces the server-scoped drop, called with no database name. Null in production. */
        if (runner.LongQueryTraceDatabaseOverrideForTests is { } dropOnServer)
        {
            await dropOnServer(server, string.Empty, false, sessionName, cancellationToken);
            return;
        }

        /* Below it, a test replaces the open and the work, and sees the registration's own connection string (#4961). */
        if (runner.LongQueryTraceStepOverrideForTests is { } stepOnServer)
        {
            await stepOnServer(server, string.Empty, server.ConnectionString, LongQueryTraceStep.Drop, sessionName, cancellationToken);
            return;
        }

        using var connection = new SqlConnection(server.ConnectionString);
        await connection.OpenAsync(cancellationToken);
        await DropLongQueryCompletionsAsync(connection, sessionName, databaseScoped: false, cancellationToken);
    }

    private static async Task EnsureLongQueryCompletionsOnPremAsync(SqlConnection connection, ServerRuntime server, string sessionName, DarlingLegacyLongQuerySession legacy, int ringBufferMaxEvents, ILogger? logger, CancellationToken cancellationToken)
    {
        int? isRunning = null;
        var legacyPresent = false;

        /* The second SELECT asks whether an older install created the legacy session again, in the same batch (#4961). */
        using (var cmd = new SqlCommand(@"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

SELECT /* PerformanceMonitorDarling */
    is_running = CASE WHEN dxs.name IS NOT NULL THEN 1 ELSE 0 END
FROM sys.server_event_sessions AS ses
LEFT JOIN sys.dm_xe_sessions AS dxs
  ON dxs.name = ses.name
WHERE ses.name = @session_name;

SELECT /* PerformanceMonitorDarling */
    legacy_present = CASE WHEN EXISTS (SELECT 1/0 FROM sys.server_event_sessions AS les WHERE les.name = @legacy_name) THEN 1 ELSE 0 END;", connection))
        {
            cmd.CommandTimeout = 60;
            cmd.Parameters.Add(new SqlParameter("@session_name", SqlDbType.NVarChar, 128) { Value = sessionName });
            cmd.Parameters.Add(new SqlParameter("@legacy_name", SqlDbType.NVarChar, 128) { Value = DarlingLegacyLongQuerySession.SessionName });
            using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                isRunning = reader.GetInt32(0);
            }

            if (await reader.NextResultAsync(cancellationToken) && await reader.ReadAsync(cancellationToken))
            {
                legacyPresent = reader.GetInt32(0) == 1;
            }
        }

        if (legacyPresent)
        {
            legacy.NoteFound(server, string.Empty, logger);
        }

        if (isRunning is not null)
        {
            if (isRunning == 0)
            {
                using var startCmd = new SqlCommand(LongQueryCompletionsCollector.BuildStartSessionSql(sessionName, databaseScoped: false), connection);
                startCmd.CommandTimeout = 60;
                await startCmd.ExecuteNonQueryAsync(cancellationToken);
                logger?.LogInformation("[{Server}] Started long-query completion XE session", server.Config.DisplayName);
            }

            return;
        }

        using var createCmd = new SqlCommand(
            LongQueryCompletionsCollector.BuildCreateSessionSql(sessionName, databaseScoped: false, LongQueryCompletionsCollector.DefaultDurationThresholdMicroseconds, ringBufferMaxEvents)
            + "\n\n" + LongQueryCompletionsCollector.BuildStartSessionSql(sessionName, databaseScoped: false), connection);
        createCmd.CommandTimeout = 60;
        await createCmd.ExecuteNonQueryAsync(cancellationToken);
        logger?.LogInformation("[{Server}] Created and started long-query completion XE session", server.Config.DisplayName);
    }

    /// <summary>
    /// The Azure SQL DB arm: one database-scoped session per monitored database, in the databases
    /// <see cref="LongQueryTraceDatabases.Plan"/> names (shared with Lite). ENABLED: created in each monitored
    /// database, then dropped from each listed database outside that set. DISABLED: dropped from every listed
    /// database, exclusions and scope included. Neither touches a database monitored as its own server, and neither
    /// drops the session from a database where another registration of the server keeps it
    /// (<see cref="LongQueryTraceDatabases.KeptElsewhere"/>). Returns the #2623 partial note when the ENABLE was refused in some databases, throws the first failure
    /// when it was refused in all of them, and returns null otherwise — see
    /// <see cref="ReconcileLongQueryCompletionsAsync"/> for why the middle state exists only here and what each
    /// answer makes the worker do (#3754). A failed listing throws too. A failed drop throws
    /// <see cref="LongQueryTraceDropException"/> after every database was tried, carrying the partial note, so
    /// the worker retries it up to <see cref="LongQueryTraceDatabases.DropAttemptCap"/> times in a row, then once an
    /// hour. A <see cref="LongQueryTracePass.CreateOnly"/> pass stops after the create side.
    /// <para>The create side has no cap on its attempts, on purpose. Its listing failure rethrows as it is, so the worker
    /// leaves the trace unapplied and a login that cannot read master on a logical server retries the create on every
    /// sweep: the fault is recorded again, and the run reads <c>SESSION_MISSING</c>. The CREATE path where every database
    /// refuses has the same cadence. What is capped is the log: the first failed pass logs its lines at Warning, and the
    /// passes after it log them at Debug (<paramref name="createFailureWarned"/>, #4964) until a create succeeds or the
    /// server reconnects. The drop side has its own cap, because its failures, the listing included, arrive as
    /// <see cref="LongQueryTraceDropException"/>.</para>
    /// </summary>
    private static async Task<string?> ReconcileLongQueryCompletionsAzureAsync(
        ServerRuntime server,
        DarlingCollectorRunner runner,
        string sessionName,
        bool enabled,
        LongQueryTracePass pass,
        IReadOnlyList<LongQueryTraceRegistration> registrations,
        IReadOnlyList<string> serverSeparatelyMonitored,
        bool createFailureWarned,
        ILogger? logger,
        LongQueryTraceReconcileOutcome? outcome,
        CancellationToken cancellationToken)
    {
        /* The hourly attempt after the cap logs each failed drop at Debug, so the cap's one warning is not repeated. */
        var afterTheCap = pass == LongQueryTracePass.RetryAfterCap;

        /* #4964: the level of every failure the create side logs in this pass. A create that already warned logs its
           repeats at Debug; the retry and the fault the worker records do not change. */
        var createFailureLevel = createFailureWarned ? LogLevel.Debug : LogLevel.Warning;

        /* Two lifecycle rules live in this class, on purpose. The always-on deadlock and blocked-process
           sessions (EnsureDatabaseScopedAsync) follow the inventory: every database the server lists, with no
           #3477 scope, because they are cheap, the alerts read them, and one list provisions both while each
           collector may carry its own scope. This opt-in trace follows the monitored set: the inventory narrowed by the scope its
           own read loop resolves (DarlingCollectorRunner.DatabaseScopeFor), minus the databases monitored as
           their own servers, whose registrations own those sessions. The trace costs overhead, so it must not
           run in a database the user left out. */
        var separatelyMonitored = runner.SeparatelyMonitoredDatabasesFor(server);

        /* The databases where another registration of this logical server keeps the session: a drop here would
           remove it for that registration too, since the session is one object per database. */
        IReadOnlyList<string> KeptElsewhere(IEnumerable<string> candidates) =>
            LongQueryTraceDatabases.KeptElsewhere(
                server.ServerId.ToString(CultureInfo.InvariantCulture), server.Config.Host, candidates, registrations, serverSeparatelyMonitored);

        /* #4961: the legacy session is dropped once in each database, then recorded (DarlingLegacyLongQuerySession). */
        var legacyPass = await runner.LegacyLongQuery.BeginPassAsync(server, pass, logger, cancellationToken);

        /* Every listed database but master and the databases monitored as their own servers, which own their own drops. */
        IReadOnlyList<string> LegacyDatabases(IEnumerable<string> listed) =>
            LongQueryTraceDatabases.Plan(enabled: false, listed, Array.Empty<string>(), separatelyMonitored, keptElsewhere: Array.Empty<string>()).Drop;

        if (!enabled)
        {
            var listed = await ListEveryDatabaseForTheTraceAsync(server, runner, createNote: null, cancellationToken);
            var off = LongQueryTraceDatabases.Plan(
                enabled: false,
                listed,
                Array.Empty<string>(),
                separatelyMonitored,
                KeptElsewhere(listed));

            /* #4961: the legacy session goes from every listed database but master, whoever else keeps a session there: it
               is not the per-install session. The same one listing serves both drops. */
            var legacyOff = LegacyDatabases(listed);
            foreach (var legacyDatabase in legacyOff)
            {
                await legacyPass.DropAsync(legacyDatabase, (legacyName, token) => DropSessionInDatabaseAsync(server, runner, legacyName, legacyDatabase, token), cancellationToken);
            }

            LongQueryTraceDropException? offFailure = null;
            try
            {
                await DropLongQueryTraceInEachAsync(server, runner, sessionName, off.Drop, createNote: null, afterTheCap, logger, cancellationToken);
            }
            catch (LongQueryTraceDropException ex)
            {
                offFailure = ex;
            }

            if (LegacyLongQueryDropPass.Merge(offFailure, legacyPass.ToException(legacyOff, createNote: null, onServer: false)) is { } offFailed)
            {
                throw offFailed;
            }

            return null;
        }

        List<string> monitored;
        try
        {
            monitored = await runner.ListLongQueryTraceDatabasesAsync(
                server,
                allDatabases: false,
                runner.DatabaseScopeFor(LongQueryCompletionsCollector.Instance.Name, server.ServerId),
                cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* Thrown, not returned: a return here made the worker count the trace applied with no session
               created, until the next reconnect. Now the next sweep tries again. */
            logger?.Log(createFailureLevel, "[{Server}] Failed to enumerate databases for the long-query completion XE session: {Message}", server.Config.DisplayName, ex.Message);
            throw;
        }

        /* #3754: the per-database account, in the shape both runners' Azure loops keep (#2623) - attempted
           against failed, the names, the first exception whole. Only the ENABLE side is scored: a database
           whose session could not be created is a database whose completions will never be captured,
           which is the fact the collector's run record has to carry. */
        var attempted = 0;
        var failed = 0;
        var failedDatabases = new List<string>();
        Exception? firstFailure = null;

        /* Every database the server lists, read once for both drops of this pass: the legacy session's, in each database before
           that database's create, and the per-install session's outside the monitored set after the creates. A listing that
           fails does not stop the creates. It fails the pass after them, as it always has. */
        List<string>? listedForTheDrop = null;
        Exception? listFailure = null;
        if (pass != LongQueryTracePass.CreateOnly)
        {
            try
            {
                listedForTheDrop = await runner.ListLongQueryTraceDatabasesAsync(server, allDatabases: true, databaseScope: null, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                listFailure = ex;
            }
        }

        var legacyDatabases = listedForTheDrop is null ? Array.Empty<string>() : LegacyDatabases(listedForTheDrop);
        var legacyBeforeCreate = new HashSet<string>(legacyDatabases, StringComparer.OrdinalIgnoreCase);
        var created = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        /* #7639: the "Databases that get Extended Events sessions" list narrows the creates only. The monitored set the drop reads stays whole, so a
           session this install made in a database left off the list is kept, not dropped. The ownerless legacy session is not governed by the list:
           its drop below reaches every listed database, left off or not, because it holds an Azure session slot that nothing owns. */
        var plannedCreates = LongQueryTraceDatabases.Plan(enabled: true, Array.Empty<string>(), monitored, separatelyMonitored, keptElsewhere: Array.Empty<string>()).Create;
        var narrowedCreates = XeSessionDatabaseList.Apply(plannedCreates, server.Config.XeSessionDatabases);

        foreach (var databaseName in narrowedCreates)
        {
            cancellationToken.ThrowIfCancellationRequested();
            attempted++;
            created.Add(databaseName);

            /* The legacy drop comes first, so it frees the slot the create needs. Its failure does not stop the create. */
            if (legacyBeforeCreate.Contains(databaseName))
            {
                await legacyPass.DropAsync(databaseName, (legacyName, token) => DropSessionInDatabaseAsync(server, runner, legacyName, databaseName, token), cancellationToken);
            }

            try
            {
                if (await EnsureLongQueryCompletionsInDatabaseAsync(server, runner, databaseName, sessionName, logger, cancellationToken) && outcome is not null)
                {
                    outcome.StartPending = true;
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                /* Still tolerated per database - one database that cannot host the session must not stop
                   the others from getting theirs - and still logged here, at the database, because this is
                   the one line that names which database refused. #3754 adds the ACCOUNT beside the log so
                   the failure reaches the run record and not only the service log. The database name rides
                   on the exception (#2997) for the all-failed rethrow: the worker composes the run's
                   SESSION_MISSING message from it, and its only other source of a name is the runtime's
                   connected database, which is master here and never the one that refused. */
                failed++;
                failedDatabases.Add(databaseName);
                CollectorFaultDatabase.Stamp(ex, databaseName);
                firstFailure ??= ex;

                /* #4961: a read-only database gets the one message that says why and what to change, in place of the
                   server's own. */
                if (IsReadOnlyDatabaseRefusal(ex))
                {
                    logger?.Log(createFailureLevel, "[{Server}] [{Database}] {Message}",
                        server.Config.DisplayName, databaseName, LongQueryTraceDatabases.ReadOnlyDatabaseMessage());
                }
                else
                {
                    logger?.Log(createFailureLevel, "[{Server}] [{Database}] Failed to reconcile the long-query completion XE session: {Message}",
                        server.Config.DisplayName, databaseName, AlwaysOnXeSessions.DescribeFailure(ex));
                }
            }
        }

        /* Every database refused: capture is dead on this server, and returning normally here is what let the
           worker latch "applied" and the collector record SUCCESS. Surface the first failure raw - its type
           and number are what the worker's fault arms classify on - after the one summary line the runners'
           all-failed arms also write. Mirrors Lite's EnsureDatabaseScopedXeSessionsAsync, which throws on
           healthy == 0 for the same reason. */
        if (attempted > 0 && failed == attempted && firstFailure is not null)
        {
            logger?.Log(IsReadOnlyDatabaseRefusal(firstFailure) ? LogLevel.Debug : createFailureLevel, "[{Server}] long_query_completions XE session could not be ensured in all {Count} database(s); surfacing the first failure",
                server.Config.DisplayName, attempted);
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(firstFailure).Throw();
        }

        /* Some refused: the session exists where it could, and the run that reads those databases is a real
           read - SUCCESS is right for it - but its row must say that the others are not in it. The shared
           #2623 composer, so this loss is worded exactly as the runners word theirs; null when nothing
           failed, which is the ordinary sweep. The first failure is worded as the per-database line above words it, so a
           create or start refused on Azure SQL Database carries the caps sentence in the note too (#4961). */
        var partialNote = EnumeratedCollectorDriver.BuildPartialFailureNote(failed, attempted, failedDatabases, firstFailure is null ? null : AlwaysOnXeSessions.DescribeFailure(firstFailure))
            ?? (XeSessionDatabaseList.MatchesNone(plannedCreates, server.Config.XeSessionDatabases, narrowedCreates) ? XeSessionDatabaseList.MatchesNoDatabaseNote : null);

        /* The worker's hourly pass while the trace is on stops here: it brings back a session dropped from outside,
           and leaves the drop side to a connect, a change of the state key, or an attempt after the cap. */
        if (pass == LongQueryTracePass.CreateOnly)
        {
            return partialNote;
        }

        /* Then drop the session from each listed database outside the monitored set: a database excluded, or
           taken out of the scope, since the session was created there. */
        if (listedForTheDrop is null)
        {
            throw new LongQueryTraceDropException(Array.Empty<string>(), listFailure!, partialNote);
        }

        var outside = LongQueryTraceDatabases.Plan(
            enabled: true,
            listedForTheDrop,
            monitored,
            separatelyMonitored,
            KeptElsewhere(listedForTheDrop));

        /* The legacy drops the creates did not reach: the databases outside the monitored set. */
        foreach (var legacyDatabase in legacyDatabases.Where(database => !created.Contains(database)))
        {
            await legacyPass.DropAsync(legacyDatabase, (legacyName, token) => DropSessionInDatabaseAsync(server, runner, legacyName, legacyDatabase, token), cancellationToken);
        }

        LongQueryTraceDropException? outsideFailure = null;
        try
        {
            await DropLongQueryTraceInEachAsync(server, runner, sessionName, outside.Drop, partialNote, afterTheCap, logger, cancellationToken);
        }
        catch (LongQueryTraceDropException ex)
        {
            outsideFailure = ex;
        }

        if (LegacyLongQueryDropPass.Merge(outsideFailure, legacyPass.ToException(legacyDatabases, partialNote, onServer: false)) is { } cleanupFailure)
        {
            throw cleanupFailure;
        }

        return partialNote;
    }

    /// <summary>
    /// Every online database, with no exclusions and no scope, for a drop. A failure to list them throws
    /// <see cref="LongQueryTraceDropException"/> with no names, so the worker retries it like a failed drop.
    /// </summary>
    private static async Task<List<string>> ListEveryDatabaseForTheTraceAsync(ServerRuntime server, DarlingCollectorRunner runner, string? createNote, CancellationToken cancellationToken)
    {
        try
        {
            return await runner.ListLongQueryTraceDatabasesAsync(server, allDatabases: true, databaseScope: null, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            throw new LongQueryTraceDropException(Array.Empty<string>(), ex, createNote);
        }
    }

    /// <summary>
    /// Drops the session in each database, tries every one, and logs a warning that names each database where the
    /// drop failed (<see cref="LongQueryTraceDatabases.DropEachAsync"/>). The hourly attempt after the cap logs it at
    /// Debug instead.
    /// </summary>
    private static Task DropLongQueryTraceInEachAsync(ServerRuntime server, DarlingCollectorRunner runner, string sessionName, IReadOnlyList<string> databases, string? createNote, bool afterTheCap, ILogger? logger, CancellationToken cancellationToken) =>
        LongQueryTraceDatabases.DropEachAsync(
            databases,
            (databaseName, token) => DropSessionInDatabaseAsync(server, runner, sessionName, databaseName, token),
            (databaseName, ex) => logger?.Log(
                afterTheCap ? LogLevel.Debug : LogLevel.Warning,
                "[{Server}] [{Database}] Failed to drop the long-query completion XE session: {Message}",
                server.Config.DisplayName, databaseName, ex.Message),
            createNote,
            cancellationToken);

    /// <summary>Drops one session in one database, and lets the failure through as it is.</summary>
    private static async Task DropSessionInDatabaseAsync(ServerRuntime server, DarlingCollectorRunner runner, string sessionName, string databaseName, CancellationToken cancellationToken)
    {
        if (runner.LongQueryTraceDatabaseOverrideForTests is { } inDatabase)
        {
            await inDatabase(server, databaseName, false, sessionName, cancellationToken);
            return;
        }

        /* #4961: a session that runs on a read-only replica is stopped over a connection to that replica, then dropped over a
           connection to the primary. A registration with read-only intent takes both steps; every other takes one drop. */
        var own = LongQueryTraceConnectionString(server, databaseName);
        foreach (var (step, connectionString) in LongQueryTraceDropStepsFor(own))
        {
            /* Below it, a test replaces each step's open and work, and sees the connection string the step would have opened. */
            if (runner.LongQueryTraceStepOverrideForTests is { } stepInDatabase)
            {
                await stepInDatabase(server, databaseName, connectionString, step, sessionName, cancellationToken);
                continue;
            }

            using var connection = string.Equals(connectionString, own, StringComparison.Ordinal)
                ? await runner.OpenAzureDatabaseConnectionAsync(server, databaseName, cancellationToken)
                : new SqlConnection(connectionString);
            if (connection.State != ConnectionState.Open)
            {
                await connection.OpenAsync(cancellationToken);
            }

            if (step == LongQueryTraceStep.Stop)
            {
                await StopLongQueryCompletionsAsync(connection, sessionName, cancellationToken);
            }
            else
            {
                await DropLongQueryCompletionsAsync(connection, sessionName, databaseScoped: true, cancellationToken);
            }
        }
    }

    private static async Task EnsureLongQueryCompletionsAzureAsync(SqlConnection connection, ServerRuntime server, string databaseName, string sessionName, DarlingLegacyLongQuerySession legacy, int ringBufferMaxEvents, ILogger? logger, CancellationToken cancellationToken)
    {
        string? existing = null;
        var legacyPresent = false;

        /* The second SELECT asks whether an older install created the legacy session again, in the same batch (#4961). */
        using (var cmd = new SqlCommand(@"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

SELECT /* PerformanceMonitorDarling */
    session_state = des.name
FROM sys.database_event_sessions AS des
WHERE des.name = @session_name;

SELECT /* PerformanceMonitorDarling */
    legacy_present = CASE WHEN EXISTS (SELECT 1/0 FROM sys.database_event_sessions AS les WHERE les.name = @legacy_name) THEN 1 ELSE 0 END;", connection))
        {
            cmd.CommandTimeout = 60;
            cmd.Parameters.Add(new SqlParameter("@session_name", SqlDbType.NVarChar, 128) { Value = sessionName });
            cmd.Parameters.Add(new SqlParameter("@legacy_name", SqlDbType.NVarChar, 128) { Value = DarlingLegacyLongQuerySession.SessionName });
            using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                existing = reader.GetString(0);
            }

            if (await reader.NextResultAsync(cancellationToken) && await reader.ReadAsync(cancellationToken))
            {
                legacyPresent = reader.GetInt32(0) == 1;
            }
        }

        if (legacyPresent)
        {
            legacy.NoteFound(server, databaseName, logger);
        }

        if (existing != null)
        {
            using var startCmd = new SqlCommand($@"
IF NOT EXISTS
(
    SELECT
        1/0
    FROM sys.dm_xe_database_sessions AS xes
    WHERE xes.name = N'{sessionName}'
)
BEGIN
    ALTER EVENT SESSION [{sessionName}] ON DATABASE STATE = START;
END;", connection);
            startCmd.CommandTimeout = 60;
            await ExecuteLongQueryAzureDdlAsync(startCmd, cancellationToken);
            return;
        }

        /* #8146: max_events_limit is unverified on Azure SQL Database, so a refused create is retried once without it. */
        await RingBufferTarget.CreateWithoutLimitOnRefusalAsync(ringBufferMaxEvents, async limit =>
        {
            using var createCmd = new SqlCommand(
                LongQueryCompletionsCollector.BuildCreateSessionSql(sessionName, databaseScoped: true, LongQueryCompletionsCollector.DefaultDurationThresholdMicroseconds, limit)
                + "\n\n" + LongQueryCompletionsCollector.BuildStartSessionSql(sessionName, databaseScoped: true), connection);
            createCmd.CommandTimeout = 60;
            await ExecuteLongQueryAzureDdlAsync(createCmd, cancellationToken);
        }, ErrorNumbersOf);
        logger?.LogInformation("[{Server}] [{Database}] Created and started long-query completion XE session (database-scoped)", server.Config.DisplayName, databaseName);
    }

    /// <summary>
    /// Ensures the server-scoped session, on every engine but Azure SQL Database: creates it when it is missing (with
    /// <see cref="DarlingCollectorRunner.RingBufferMaxEvents"/>) and starts it when it is stopped. The reconcile's create and
    /// the #8146 recreate both run it.
    /// </summary>
    private static async Task EnsureLongQueryCompletionsOnServerAsync(ServerRuntime server, DarlingCollectorRunner runner, string sessionName, ILogger? logger, CancellationToken cancellationToken)
    {
        /* A test replaces the server-scoped create, called with no database name. Null in production. */
        if (runner.LongQueryTraceDatabaseOverrideForTests is { } createOnServer)
        {
            await createOnServer(server, string.Empty, true, sessionName, cancellationToken);
            if (runner.LegacyLongQueryPresentForTests is { } presentOnServer && await presentOnServer(server, string.Empty, cancellationToken))
            {
                runner.LegacyLongQuery.NoteFound(server, string.Empty, logger);
            }

            return;
        }

        /* Below it, a test replaces the open and the work, and sees the registration's own connection string (#4961). */
        if (runner.LongQueryTraceStepOverrideForTests is { } stepOnServer)
        {
            await stepOnServer(server, string.Empty, server.ConnectionString, LongQueryTraceStep.CreateAndStart, sessionName, cancellationToken);
            return;
        }

        using var connection = new SqlConnection(server.ConnectionString);
        await connection.OpenAsync(cancellationToken);
        await EnsureLongQueryCompletionsOnPremAsync(connection, server, sessionName, runner.LegacyLongQuery, runner.RingBufferMaxEvents, logger, cancellationToken);
    }

    /// <summary>
    /// Ensures the session in one Azure SQL Database database. Returns true when, for a registration with read-only intent, the
    /// primary holds the definition and the replica, which does not show it yet, refused the start within the grace window
    /// (<see cref="LongQueryTraceReconcileOutcome.StartPending"/>). The
    /// reconcile's per-database create and the #8146 recreate both run it.
    /// </summary>
    private static async Task<bool> EnsureLongQueryCompletionsInDatabaseAsync(
        ServerRuntime server, DarlingCollectorRunner runner, string databaseName, string sessionName, ILogger? logger, CancellationToken cancellationToken)
    {
        if (runner.LongQueryTraceDatabaseOverrideForTests is { } inDatabase)
        {
            await inDatabase(server, databaseName, true, sessionName, cancellationToken);
            if (runner.LegacyLongQueryPresentForTests is { } presentInDatabase && await presentInDatabase(server, databaseName, cancellationToken))
            {
                runner.LegacyLongQuery.NoteFound(server, databaseName, logger);
            }

            return false;
        }

        /* #4961: a registration with read-only intent checks over its own connection, creates the definition over a
           connection without the intent only when its replica shows none, and starts the session over its own. A start the
           replica refuses because it does not show the primary's definition yet is left for the next sweep, for up to an hour
           from the first refusal (#8146): the outcome tells the worker not to latch. */
        if (HasReadOnlyIntent(LongQueryTraceConnectionString(server, databaseName)))
        {
            return await EnsureLongQueryCompletionsReadOnlyIntentAsync(server, runner, databaseName, sessionName, logger, cancellationToken);
        }

        /* Below the per-database override, a test replaces the step's open and work, and sees the connection string the
           step would have opened (#4961). */
        if (runner.LongQueryTraceStepOverrideForTests is { } stepInDatabase)
        {
            await RunLongQueryTraceStepAsync(stepInDatabase, server, databaseName, LongQueryTraceConnectionString(server, databaseName), LongQueryTraceStep.CreateAndStart, sessionName, cancellationToken);
            return false;
        }

        using var connection = await runner.OpenAzureDatabaseConnectionAsync(server, databaseName, cancellationToken);

        try
        {
            await EnsureLongQueryCompletionsAzureAsync(connection, server, databaseName, sessionName, runner.LegacyLongQuery, runner.RingBufferMaxEvents, logger, cancellationToken);
        }
        catch (SqlException ex) when (IsBenignXeSessionAlreadyPresent(ex))
        {
            /* Already present per the engine — the reader tolerates it (#1251). */
            logger?.LogDebug("[{Server}] [{Database}] Long-query completion XE session already present (benign, #1251)", server.Config.DisplayName, databaseName);
        }

        return false;
    }

    /// <summary>
    /// #8146: recreates this install's own long-query session where the run's read found its <c>max_events_limit</c> below
    /// <see cref="DarlingCollectorRunner.RingBufferMaxEvents"/> (<see cref="CollectorContext.SessionRecreates"/>). The runner
    /// calls it after the run's rows and state are stored, so the events the session held are kept. The drop and the create
    /// are the reconcile's own: the server's session on every engine but Azure SQL Database, the database's session there
    /// (stopped on its replica first for a registration with read-only intent), then the create with the setting and the
    /// start. Only the own long-query session is named here; the shared deadlock and blocked-process sessions are never
    /// dropped or altered.
    ///
    /// <para>On Azure SQL Database only a database on the long-query create list is recreated
    /// (<see cref="LongQuerySessionRecreate.IsOnCreateList"/>): an older own session in a database left off the list is left
    /// alone.</para>
    ///
    /// <para>A completed attempt is final for its server, database and setting value for the life of the process, so an engine
    /// that refuses or ignores the option is not recreated again; a failed one is tried again after an hour
    /// (<see cref="LongQuerySessionRecreateThrottle"/>). A failure is logged at Warning and never fails the run: the session is
    /// either still there as it was, or missing. A failure, and a start the replica refused, ask the worker for its create pass
    /// (<see cref="LongQueryTracePass.CreateOnly"/>) on the next collection sweep (<see cref="DarlingCollectorRunner.RequestLongQueryCreatePass"/>),
    /// which creates a missing session with the setting and starts a stopped one, instead of leaving it to the hourly pass.</para>
    /// </summary>
    internal static async Task RecreateLongQuerySessionsBelowSettingAsync(
        ServerRuntime server, DarlingCollectorRunner runner, IReadOnlyList<LongQuerySessionRecreateRequest> requests, ILogger? logger, CancellationToken cancellationToken)
    {
        var sessionName = runner.LongQuerySessionName();
        if (sessionName is null || server.Target.Engine != PerformanceMonitor.Collectors.CollectorTargetEngine.SqlServer)
        {
            return;
        }

        var limit = runner.RingBufferMaxEvents;
        var serverKey = server.ServerId.ToString(CultureInfo.InvariantCulture);
        foreach (var request in requests)
        {
            /* A database-scoped session lives only on Azure SQL Database, and the server's own everywhere else. */
            if (server.Target.IsAzureSqlDb != (request.DatabaseName is not null))
            {
                continue;
            }

            if (!LongQuerySessionRecreate.IsOnCreateList(request, server.Config.XeSessionDatabases))
            {
                continue;
            }

            var utcNow = runner.LongQueryUtcNow();
            if (!runner.LongQuerySessionRecreateThrottle.TryBegin(serverKey, request.DatabaseName, limit, utcNow))
            {
                continue;
            }

            var where = request.DatabaseName is { } database ? $"[{server.Config.DisplayName}] [{database}]" : $"[{server.Config.DisplayName}]";
            try
            {
                var startPending = false;
                if (request.DatabaseName is { } databaseName)
                {
                    await DropSessionInDatabaseAsync(server, runner, sessionName, databaseName, cancellationToken);
                    startPending = await EnsureLongQueryCompletionsInDatabaseAsync(server, runner, databaseName, sessionName, logger, cancellationToken);
                }
                else
                {
                    await DropSessionOnServerAsync(server, runner, sessionName, cancellationToken);
                    await EnsureLongQueryCompletionsOnServerAsync(server, runner, sessionName, logger, cancellationToken);
                }

                /* #8146: the definition now carries the setting, so this value is not recreated again, even when the start below is
                   still pending: what is left is a start, which the create pass does, not another drop. */
                runner.LongQuerySessionRecreateThrottle.Completed(serverKey, request.DatabaseName, limit);

                /* #8146: a registration with read-only intent created the definition, and its replica refused the start because
                   it does not show the definition yet. The recreate runs outside the worker's latch, so nothing else would start
                   it before the hourly create pass: ask for that pass on the next sweep, as the reconcile keeps its latch open for
                   the same refusal (#4961). Say so rather than "recreated". */
                if (startPending)
                {
                    runner.RequestLongQueryCreatePass(server.ServerId);
                    logger?.LogInformation(
                        "{Where} Recreated long-query session {Session} to apply max_events_limit {Limit} (was {Was}); the replica refused its start for now, and the next collection sweep starts it",
                        where, sessionName, limit, request.CurrentLimit);
                }
                else
                {
                    logger?.LogInformation(
                        "{Where} Recreated long-query session {Session} to apply max_events_limit {Limit} (was {Was})",
                        where, sessionName, limit, request.CurrentLimit);
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                /* #8146: the drop and the create run on separate connections, so the drop may have succeeded and the session be
                   missing now. The next sweep's create pass creates it if so, and finds it in place otherwise. */
                runner.RequestLongQueryCreatePass(server.ServerId);
                logger?.LogWarning(
                    ex,
                    "{Where} Failed to recreate long-query session {Session} to apply max_events_limit {Limit} (was {Was}); the next collection sweep creates it if it is missing, and the recreate is tried again in an hour: {Message}",
                    where, sessionName, limit, request.CurrentLimit, AlwaysOnXeSessions.DescribeFailure(ex));
            }
        }
    }

    private static async Task DropLongQueryCompletionsAsync(SqlConnection connection, string sessionName, bool databaseScoped, CancellationToken cancellationToken)
    {
        using var cmd = new SqlCommand(LongQueryCompletionsCollector.BuildDropSessionSql(sessionName, databaseScoped), connection);
        cmd.CommandTimeout = 60;
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>
    /// True when every error is a benign "the session is already there" extended-events error:
    /// 25631 (already exists) or 25705 (already started) — on Azure SQL DB the XE existence
    /// catalogs are visibility-scoped per principal, so CREATE/START can report these even when
    /// the pre-check came back empty; they confirm the session is up (#1251, verbatim from Lite).
    /// </summary>
    internal static bool IsBenignXeSessionAlreadyPresent(SqlException ex)
    {
        if (ex.Errors.Count == 0)
        {
            return false;
        }

        foreach (SqlError error in ex.Errors)
        {
            if (error.Number != 25631 && error.Number != 25705)
            {
                return false;
            }
        }

        return true;
    }
}

/// <summary>
/// What one long-query reconcile leaves for the worker beyond its note (<see cref="DarlingXeSessions.ReconcileLongQueryCompletionsAsync"/>, #4961).
/// <see cref="StartPending"/> is set when, for a registration with read-only intent, the primary holds the session's definition
/// (this reconcile created it, or it was already there) and the replica refused the start because it does not show it yet,
/// within an hour of the first such refusal (#8146). The worker then leaves its latch where it was, so the next sweep tries
/// again instead of waiting for the hourly create pass.
/// </summary>
public sealed class LongQueryTraceReconcileOutcome
{
    /// <summary>A start was refused, within the grace window, because the replica does not show the primary's definition yet.</summary>
    public bool StartPending { get; set; }
}

/// <summary>
/// Which part of the long-query trace's reconcile runs (<see cref="DarlingXeSessions.ReconcileLongQueryCompletionsAsync"/>).
/// The worker's latch decides, in <c>DarlingWorker.ReconcileLongQueryTraceAsync</c>.
/// </summary>
public enum LongQueryTracePass
{
    /// <summary>The whole reconcile: after a connect, or after a change of the state key.</summary>
    Full,

    /// <summary>
    /// The hourly pass while the trace is on: the create side alone, so a session dropped from outside comes back.
    /// </summary>
    CreateOnly,

    /// <summary>
    /// The hourly attempt after the cleanup's cap (<see cref="LongQueryTraceDropRetry"/>): the whole reconcile, with
    /// each failed drop logged at Debug.
    /// </summary>
    RetryAfterCap,

    /// <summary>
    /// A removed server's drop (#4961): the per-install session only. It runs no legacy drop
    /// (<see cref="DarlingLegacyLongQuerySession.BeginPassAsync"/>), which belongs to the reconcile, and it is tried once.
    /// </summary>
    Removal,
}
