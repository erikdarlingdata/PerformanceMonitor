/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Runtime.Versioning;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

public static partial class DarlingManagedRoles
{
    /// <summary>
    /// The advisory-lock key every role-provisioning write takes (#5560): "DARLROLE" in ASCII. Distinct from the
    /// migration lock's key on purpose, so a long migration never makes a provisioning start wait for it.
    /// </summary>
    internal const long ProvisioningLockKey = 0x4441524C_524F4C45;

    /// <summary>
    /// How long a provisioning write waits for <see cref="ProvisioningLockKey"/> before running without it (#5560). A real sibling's batch
    /// takes well under this, so the wait runs out only when something else holds the key, and the write must not stall behind that.
    /// </summary>
    internal const int ProvisioningLockWaitSeconds = 12;

    /// <summary>How often the wait for <see cref="ProvisioningLockKey"/> asks again.</summary>
    internal const int ProvisioningLockPollMilliseconds = 1000;

    /// <summary>
    /// How many times a write that fails with a concurrent-write code (<see cref="IsConcurrentProvisioningConflict"/>) is run again, each time in a fresh
    /// transaction (#5560). Three runs in all.
    /// </summary>
    internal const int ProvisioningConcurrentUpdateRetries = 2;

    /// <summary>The savepoint a read inside the locked transaction takes, so a read that fails and is answered with a
    /// default does not leave the transaction aborted for the batch that follows it.</summary>
    private const string ReadSavepoint = "darling_provisioning_read";

    /// <summary>
    /// Runs a role-provisioning batch in ONE transaction that first takes <see cref="ProvisioningLockKey"/> (#5560), for a caller with the
    /// command already built. The callback overload below has the whole contract.
    /// </summary>
    /// <remarks>
    /// Takes the caller's command so each call site keeps its own <c>CommandTimeout</c> (the startup-deadline census reads it there).
    /// </remarks>
    internal static Task ExecuteSerializedAsync(
        NpgsqlCommand command, ILogger logger, CancellationToken cancellationToken, TimeSpan? lockWait = null)
    {
        ArgumentNullException.ThrowIfNull(command);
        var connection = command.Connection ?? throw new ArgumentException("The command has no connection.", nameof(command));
        return ExecuteSerializedCoreAsync(
            connection,
            (transaction, _) =>
            {
                command.Transaction = transaction;
                return Task.FromResult<NpgsqlCommand?>(command);
            },
            disposeCommand: false, logger, lockWait, cancellationToken);
    }

    /// <summary>
    /// Runs a role-provisioning write in ONE transaction that first takes <see cref="ProvisioningLockKey"/> and lets the caller read and plan
    /// INSIDE it (#5560). PostgreSQL does not lock the shared-catalog row a GRANT, DROP OWNED or ALTER ROLE rewrites, so a concurrent second
    /// session fails with XX000 "tuple concurrently updated". The loser waits, and <paramref name="prepare"/> runs after the lock.
    ///
    /// <para>The lock never fails the write. It is polled with <c>pg_try_advisory_xact_lock</c> for <see cref="ProvisioningLockWaitSeconds"/>,
    /// since any login with a session in the database can take an advisory lock. On timeout one warning names the key and holder, and the write
    /// runs without the lock. A concurrent-write failure (<see cref="IsConcurrentProvisioningConflict"/>) is retried up to
    /// <see cref="ProvisioningConcurrentUpdateRetries"/> times in a fresh transaction, because Npgsql closes the connection on an XX-class
    /// error. Every write is idempotent.</para>
    ///
    /// <para>The lock serializes only sessions on the store's database. That suffices because the managed store always uses database
    /// <c>darling</c> and the compose path refuses a cluster with another non-template database (<c>RefuseComposeStore</c>).
    /// <c>ProvisioningSerializationTests</c> pins both.</para>
    /// </summary>
    /// <param name="connection">An open connection with no transaction on it.</param>
    /// <param name="prepare">Runs inside the transaction, after the lock, and returns the command to run (the helper disposes it) or
    /// <see langword="null"/>. It runs again on a retry, so it must not keep state. A read in it that fails and is answered with a default must
    /// roll back to the read savepoint. A callback whose read failed must throw, never return null, because a null return commits.</param>
    /// <param name="lockWait">The wait for the key, defaulting to <see cref="ProvisioningLockWaitSeconds"/>.</param>
    internal static Task ExecuteSerializedAsync(
        NpgsqlConnection connection, Func<NpgsqlTransaction, CancellationToken, Task<NpgsqlCommand?>> prepare,
        ILogger logger, CancellationToken cancellationToken, TimeSpan? lockWait = null)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(prepare);
        return ExecuteSerializedCoreAsync(connection, prepare, disposeCommand: true, logger, lockWait, cancellationToken);
    }

    private static async Task ExecuteSerializedCoreAsync(
        NpgsqlConnection connection, Func<NpgsqlTransaction, CancellationToken, Task<NpgsqlCommand?>> prepare,
        bool disposeCommand, ILogger logger, TimeSpan? lockWait, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(logger);
        var wait = lockWait ?? TimeSpan.FromSeconds(ProvisioningLockWaitSeconds);
        var lockGivenUp = false;

        for (var retries = 0; ; retries++)
        {
            try
            {
                if (!lockGivenUp)
                {
                    if (await RunUnderLockAsync(connection, prepare, disposeCommand, wait, logger, cancellationToken))
                    {
                        return;
                    }

                    lockGivenUp = true;
                }

                await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
                await RunInTransactionAsync(transaction, prepare, disposeCommand, cancellationToken);
                return;
            }
            catch (PostgresException ex) when (IsConcurrentProvisioningConflict(ex) && retries < ProvisioningConcurrentUpdateRetries)
            {
                logger.LogInformation(
                    "Role provisioning write failed with {SqlState} ({Message}), which a concurrent catalog rewrite causes; running it again in a new transaction (retry {Retry} of {Retries})",
                    ex.SqlState, ex.MessageText, retries + 1, ProvisioningConcurrentUpdateRetries);

                /* Npgsql breaks the connection on an XX-class error (it closes it, and the server rolls the transaction
                   back), so the retry needs it opened again: the same object draws a new session from the pool. */
                if (connection.State != System.Data.ConnectionState.Open)
                {
                    await connection.OpenAsync(cancellationToken);

                    /* #11529: the reopen starts from the pool's name, so the session is named again. Every production caller
                       opens its connection as RoleProvisioning; NameAsync does nothing on a connection the pool did not name. */
                    await StoreSessionNames.NameAsync(connection, StoreSessionNames.RoleProvisioning, cancellationToken);
                }
            }
        }
    }

    /// <summary>Whether a failed provisioning write is the kind two sessions running the batch together cause, so a rerun in a fresh
    /// transaction is right: XX000, 23505, 42710 and 40P01. Any other code reaches the caller on the first failure. Matched on the code, never
    /// the message, which <c>lc_messages</c> translates.</summary>
    internal static bool IsConcurrentProvisioningConflict(PostgresException ex)
    {
        ArgumentNullException.ThrowIfNull(ex);
        return ex.SqlState is PostgresErrorCodes.InternalError
            or PostgresErrorCodes.UniqueViolation
            or PostgresErrorCodes.DuplicateObject
            or PostgresErrorCodes.DeadlockDetected;
    }

    /// <summary>One run with the key taken. False when the wait for the key ran out (after the one warning), in which
    /// case nothing ran.</summary>
    private static async Task<bool> RunUnderLockAsync(
        NpgsqlConnection connection, Func<NpgsqlTransaction, CancellationToken, Task<NpgsqlCommand?>> prepare,
        bool disposeCommand, TimeSpan wait, ILogger logger, CancellationToken cancellationToken)
    {
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        var clock = System.Diagnostics.Stopwatch.StartNew();
        while (true)
        {
            await using (var poll = new NpgsqlCommand(
                $"SELECT pg_try_advisory_xact_lock({ProvisioningLockKey})", connection, transaction) { CommandTimeout = ServiceCommandDeadlines.SerialLoopSeconds })
            {
                if ((bool)(await poll.ExecuteScalarAsync(cancellationToken))!)
                {
                    break;
                }
            }

            var remaining = wait - clock.Elapsed;
            if (remaining <= TimeSpan.Zero)
            {
                await WarnLockHeldAsync(connection, transaction, wait, logger, cancellationToken);
                await transaction.RollbackAsync(cancellationToken);
                return false;
            }

            var pause = TimeSpan.FromMilliseconds(ProvisioningLockPollMilliseconds);
            await Task.Delay(remaining < pause ? remaining : pause, cancellationToken);
        }

        await RunInTransactionAsync(transaction, prepare, disposeCommand, cancellationToken);
        return true;
    }

    private static async Task RunInTransactionAsync(
        NpgsqlTransaction transaction, Func<NpgsqlTransaction, CancellationToken, Task<NpgsqlCommand?>> prepare,
        bool disposeCommand, CancellationToken cancellationToken)
    {
        var command = await prepare(transaction, cancellationToken);
        try
        {
            if (command is not null)
            {
                command.Transaction = transaction;
                await command.ExecuteNonQueryAsync(cancellationToken);
            }
        }
        finally
        {
            if (disposeCommand && command is not null)
            {
                await command.DisposeAsync();
            }
        }

        await transaction.CommitAsync(cancellationToken);
    }

    /// <summary>The one warning for a wait that ran out: the key and the session holding it, from <c>pg_locks</c> joined to
    /// <c>pg_stat_activity</c>. A login that is not a superuser sees many holder columns as null, but pid, session user and application name stay
    /// visible to everyone (https://www.postgresql.org/docs/current/monitoring-stats.html), so "(not visible)" shows only for a row with no name.</summary>
    private static async Task WarnLockHeldAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, TimeSpan wait, ILogger logger, CancellationToken cancellationToken)
    {
        var holder = "no holder found (it may have just let go)";
        try
        {
            await using var command = new NpgsqlCommand(
                $@"SELECT a.pid, a.usename, a.application_name
FROM pg_catalog.pg_locks AS l
JOIN pg_catalog.pg_stat_activity AS a ON a.pid = l.pid
WHERE l.locktype = 'advisory' AND l.granted AND l.objsubid = 1
  AND l.classid::bigint = {ProvisioningLockKey >> 32} AND l.objid::bigint = {ProvisioningLockKey & 0xFFFFFFFFL}
  AND l.database = (SELECT d.oid FROM pg_catalog.pg_database AS d WHERE d.datname = current_database())
LIMIT 1", connection, transaction) { CommandTimeout = ServiceCommandDeadlines.SerialLoopSeconds };
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                holder = string.Format(
                    CultureInfo.InvariantCulture, "pid {0}, user '{1}', application '{2}'",
                    reader.GetInt32(0), reader.IsDBNull(1) ? "(not visible)" : reader.GetString(1), reader.IsDBNull(2) ? "(not visible)" : reader.GetString(2));
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            holder = "the holder could not be read (" + ex.Message + ")";
        }

        logger.LogWarning(
            "Role provisioning could not take its advisory lock 0x{Key} within {Seconds}s; it is held by {Holder}. Running the provisioning write without it. Releasing the lock from that session (or ending the session) restores the serialization.",
            ProvisioningLockKey.ToString("X16", CultureInfo.InvariantCulture), (int)wait.TotalSeconds, holder);
    }

    /// <summary>Takes the read savepoint before a read inside the locked transaction (nothing without one).</summary>
    private static Task TakeReadSavepointAsync(NpgsqlTransaction? transaction, CancellationToken cancellationToken) =>
        transaction is null ? Task.CompletedTask : transaction.SaveAsync(ReadSavepoint, cancellationToken);

    /// <summary>Rolls the transaction back to the read savepoint after a read that failed and was answered with a
    /// default, so the batch after it does not meet "current transaction is aborted". Never throws: a connection that is
    /// gone fails the batch with its own error.</summary>
    private static async Task RecoverFromReadAsync(NpgsqlTransaction? transaction)
    {
        if (transaction is null)
        {
            return;
        }

        try
        {
            await transaction.RollbackAsync(ReadSavepoint, CancellationToken.None);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* The connection is unusable; the next command on it reports that. */
        }
    }

    /// <summary>
    /// The rest of provisioning once each role's password is in hand, shared by <see cref="EnsureProvisionedAsync"/> and
    /// <see cref="EnsureComposeStoreProvisionedAsync"/> (#3914). Returns the compose statement_timeout it wrote onto the roles.
    /// </summary>
    private static async Task<int> ProvisionRolesAsync(
        NpgsqlDataSource dataSource, string adminPassword, string viewerPassword, string mcpPassword, string webPassword,
        ProvisioningTarget target, ILogger logger, CancellationToken cancellationToken)
    {
        await using var connection = await dataSource.OpenConnectionAsync(StoreSessionNames.RoleProvisioning, cancellationToken);

        /* #5560: the two reads, the plan and the batch all run inside the provisioning lock's transaction, so a sibling
           service's batch cannot rewrite the same catalog rows at once and what this one planned from is read after
           the wait rather than before it. The callback runs again on a retry, so it only assigns these. */
        int? composeTimeoutSeconds = null;
        var reassert = PasswordReassert.None;
        await ExecuteSerializedAsync(connection, async (transaction, token) =>
        {
            /* #2357: read the live knob rather than a constant. Ordering is what makes this safe -- migrations
               run before provisioning at startup, so the column exists by now -- and because this DDL is re-run
               on every managed start, a changed value reaches an existing install on its next restart without
               any new machinery. A store whose config row is not seeded yet answers with the default. */
            composeTimeoutSeconds = await ReadComposeStatementTimeoutAsync(connection, transaction, logger, token);

            /* #3910: the batch carries SCRAM-SHA-256 VERIFIERS, never a password, so no surface that records
               statement text (the server log's STATEMENT lines, log_statement, auto_explain, pg_stat_statements
               with utility tracking on) can capture a credential. And a role whose stored verifier already accepts
               its credential file's password is not re-asserted at all: a steady-state start sends no PASSWORD
               clause. The CREATE branch still carries a fresh verifier, for a role that does not exist yet. */
            var stored = await ReadStoredRoleSecretsAsync(connection, transaction, logger, token);
            reassert = PlanPasswordReassert(stored, adminPassword, viewerPassword, mcpPassword, webPassword);

            return new NpgsqlCommand(
                BuildProvisioningSql(
                    ScramSha256Verifier.Create(adminPassword),
                    ScramSha256Verifier.Create(viewerPassword),
                    ScramSha256Verifier.Create(mcpPassword),
                    composeTimeoutSeconds,
                    reassert,
                    target,
                    ScramSha256Verifier.Create(webPassword)),
                connection, transaction) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };
        }, logger, cancellationToken);

        logger.LogInformation(
            "Role passwords: {Reasserted} (sent as SCRAM-SHA-256 verifiers, never as the password)",
            reassert == PasswordReassert.None
                ? "unchanged, the stored verifiers already accept every credential file"
                : "re-asserted for " + DescribeReassert(reassert));

        logger.LogInformation(
            "Least-privilege roles ready (admin: read both schemas + write config; viewer: read-only, the login for remote and locked-down Viewer seats; web: viewer's reads + the narrow web-surface writes (custom_views, custom_alert_rules, database_state_expected, config_mute_rules + the reload beacon + the config_alert_log dismissed column + server_tags, server_tag_map + INSERT on config_monitored_servers and the edit function); mcp: viewer's reads + INSERT on analysis_findings/analysis_muted + write config.custom_views + tune alerting (config_mute_rules, config_alert_settings, config_notification.email_cooldown_minutes, config_service reload beacon) + onboard servers (config_monitored_servers) + tag servers (server_tags, server_tag_map)) — the Viewer, the web dashboard and the MCP host no longer connect as the superuser");

        /* CLAMPED, not raw: the batch above wrote the clamped form, so returning the raw read would hand the
           caller a baseline that differs from what the roles actually carry (a stored 0 provisions '15s').

           And when the read FAILED, the batch above deliberately wrote nothing, so there is no applied value
           to report. ComposeStatementTimeoutUnknown is the negative "not yet known" sentinel
           ShouldReassertComposeStatementTimeout already documents: it can never equal a clamped store value,
           so the next control-plane reload re-asserts rather than concluding the roles are already correct. */
        return composeTimeoutSeconds is int read
            ? StoreConfigProvider.ClampComposeStatementTimeoutSeconds(read)
            : ComposeStatementTimeoutUnknown;
    }

}
