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
    /// The <c>statement_timeout</c> backstop on the two composed-query identities as SQL, with the slow-statement line derived from it
    /// (#3899, <see cref="SlowStatementThresholdMs"/>). The single renderer for <see cref="BuildProvisioningSql"/> and
    /// <see cref="ReassertComposeStatementTimeoutAsync"/> (#2918). Clamped via <see cref="StoreConfigProvider.ClampComposeStatementTimeoutSeconds"/>
    /// because 0 or negative would remove the backstop. <c>temp_file_limit</c> (#4605) is rendered apart, so an unreadable timeout cannot drop
    /// it (<see cref="BuildComposeTempFileLimitSql"/>).
    /// </summary>
    public static string BuildComposeStatementTimeoutSql(int composeStatementTimeoutSeconds)
    {
        const string viewer = DarlingManagedPostgres.ViewerRoleName;
        const string web = DarlingManagedPostgres.WebRoleName;
        const string mcp = DarlingManagedPostgres.McpRoleName;
        var statementTimeout =
            $"{StoreConfigProvider.ClampComposeStatementTimeoutSeconds(composeStatementTimeoutSeconds)}s";
        var slowStatement = $"{SlowStatementThresholdMs(composeStatementTimeoutSeconds).ToString(CultureInfo.InvariantCulture)}ms";

        return $@"ALTER ROLE {viewer} SET statement_timeout = '{statementTimeout}';
ALTER ROLE {web}    SET statement_timeout = '{statementTimeout}';
ALTER ROLE {mcp}    SET statement_timeout = '{statementTimeout}';
ALTER ROLE {viewer} SET log_min_duration_statement = '{slowStatement}';
ALTER ROLE {web}    SET log_min_duration_statement = '{slowStatement}';
ALTER ROLE {mcp}    SET log_min_duration_statement = '{slowStatement}';";
    }

    /// <summary>
    /// The <c>temp_file_limit</c> backstop on the two composed-query identities (#4605, <see cref="ComposeLimits.TempFileLimit"/>): the cap on
    /// on-disk spill before the store cancels with SQLSTATE 53400. A constant, so it is emitted even when the compose timeout could not be read.
    /// </summary>
    public static string BuildComposeTempFileLimitSql()
    {
        const string viewer = DarlingManagedPostgres.ViewerRoleName;
        const string web = DarlingManagedPostgres.WebRoleName;
        const string mcp = DarlingManagedPostgres.McpRoleName;

        return $@"ALTER ROLE {viewer} SET temp_file_limit = '{ComposeLimits.TempFileLimit}';
ALTER ROLE {web}    SET temp_file_limit = '{ComposeLimits.TempFileLimit}';
ALTER ROLE {mcp}    SET temp_file_limit = '{ComposeLimits.TempFileLimit}';";
    }

    /// <summary>
    /// The slow-statement line on the two read identities (#3899), in milliseconds: a statement running this long is written to the store log
    /// for the sweep (<c>slow_statement</c>). A third of the clamped <c>statement_timeout</c>, capped at 5000 ms (#4442). Derived because a
    /// cancel logs no duration, so a fixed 5 s line could never fire when the ceiling is 5 s.
    /// </summary>
    public static int SlowStatementThresholdMs(int composeStatementTimeoutSeconds) =>
        Math.Min(5000, StoreConfigProvider.ClampComposeStatementTimeoutSeconds(composeStatementTimeoutSeconds) * 1000 / 3);

    /// <summary>
    /// <c>log_parameter_max_length = 0</c> on the <c>viewer</c> and <c>mcp</c> roles (#3899): the slow-statement line would otherwise carry
    /// bind parameters, and <c>mcp</c> writes alert settings holding webhook URLs and SMTP credentials. Superuser-only, which the provisioning
    /// owner is. The sweep masks statement literals (<c>StoreLogClassifier.SlowStatementClass</c>).
    /// </summary>
    public static string BuildSlowStatementParameterSql()
    {
        const string viewer = DarlingManagedPostgres.ViewerRoleName;
        const string web = DarlingManagedPostgres.WebRoleName;
        const string mcp = DarlingManagedPostgres.McpRoleName;

        return $@"ALTER ROLE {viewer} SET log_parameter_max_length = 0;
ALTER ROLE {web}    SET log_parameter_max_length = 0;
ALTER ROLE {mcp}    SET log_parameter_max_length = 0;";
    }

    /// <summary>
    /// The <c>appliedSeconds</c> value meaning "provisioning did not write a <c>statement_timeout</c> this start". Negative so it never equals
    /// a clamped value, which makes <see cref="ShouldReassertComposeStatementTimeout"/> converge on the next reload.
    /// </summary>
    internal const int ComposeStatementTimeoutUnknown = -1;

    /// <summary>
    /// Whether a control-plane reload should re-assert the compose <c>statement_timeout</c> onto the roles (#2918). Pure, so it is testable
    /// outside a hosted worker loop.
    /// </summary>
    /// <param name="storeSeconds">The value the store view just reported.</param>
    /// <param name="appliedSeconds">The value last WRITTEN onto the roles, or a negative sentinel for "not yet known". Compared unclamped.</param>
    /// <param name="managedStore">Managed mode. Any other store names its own roles, unless <paramref name="composeStoreProvisioned"/> says otherwise.</param>
    /// <param name="isWindows">Mirrors managed provisioning's gate: it creates these roles, so off-Windows they may not exist.</param>
    /// <param name="composeStoreProvisioned">This process provisioned the roles on the compose store at startup (#3914).</param>
    public static bool ShouldReassertComposeStatementTimeout(
        int storeSeconds, int appliedSeconds, bool managedStore, bool isWindows, bool composeStoreProvisioned = false) =>
        ((managedStore && isWindows) || composeStoreProvisioned) && storeSeconds != appliedSeconds;

    /// <summary>
    /// Re-asserts the compose <c>statement_timeout</c> on the viewer/mcp roles from a control-plane reload (#2918), not the whole batch. A role
    /// SET applies to the NEXT session. Non-throwing: a failure must not kill a reload that already applied the rest of the store view.
    /// </summary>
    public static async Task<bool> ReassertComposeStatementTimeoutAsync(
        NpgsqlDataSource dataSource, int composeStatementTimeoutSeconds, ILogger logger,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(logger);

        try
        {
            await using var connection = await dataSource.OpenConnectionAsync(StoreSessionNames.RoleProvisioning, cancellationToken);
            /* #5560: the same lock as provisioning, so a reload cannot rewrite a role row a starting sibling is
               rewriting. The wait is the serial-loop deadline, not the full provisioning wait, because this runs at
               the top of a sweep: a key something else is holding delays the reload by that wait, then the lines run
               without it, so the bound is that wait plus the batch at its own CommandTimeout (and a rerun if it
               hits a concurrent-write failure). */
            await using var command = new NpgsqlCommand(
                BuildComposeStatementTimeoutSql(composeStatementTimeoutSeconds) + "\n" + BuildComposeTempFileLimitSql(),
                connection) { CommandTimeout = ServiceCommandDeadlines.SerialLoopSeconds };
            await ExecuteSerializedAsync(
                command, logger, cancellationToken, lockWait: TimeSpan.FromSeconds(ServiceCommandDeadlines.SerialLoopSeconds));

            logger.LogInformation(
                "Compose statement_timeout re-asserted on the viewer/mcp roles at {Seconds}s, with slow-statement logging at {SlowMs} ms and a temp_file_limit of {TempFileLimit} — takes effect on each role's next session (an already-connected viewer keeps the old ceiling until it reconnects)",
                StoreConfigProvider.ClampComposeStatementTimeoutSeconds(composeStatementTimeoutSeconds),
                SlowStatementThresholdMs(composeStatementTimeoutSeconds),
                ComposeLimits.TempFileLimit);
            return true;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger.LogError(ex, 
                "Could not re-assert the compose statement_timeout/temp_file_limit on the viewer/mcp roles ({Message}) — the live ceilings are whatever the last successful provisioning set, and the next service start will converge them.",
                ex.Message);
            return false;
        }
    }

    /// <summary>
    /// The store's compose <c>statement_timeout</c> in seconds (#2357), or 15 when the store has no opinion (no <c>config_service</c> row yet,
    /// since this runs BEFORE <c>StoreConfigProvider.SeedIfEmptyAsync</c>, or a store predating the column).
    ///
    /// <para>A failed read returns <c>null</c> and the caller leaves the roles alone: writing 15 would overwrite the operator's value and
    /// desync the ceiling from <c>McpCommandDeadlines.ResolveComposedQuerySecondsAsync</c> (#2931). Cancellation propagates.</para>
    /// </summary>
    internal static async Task<int?> ReadComposeStatementTimeoutAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, ILogger logger, CancellationToken cancellationToken)
    {
        try
        {
            await TakeReadSavepointAsync(transaction, cancellationToken);
            await using var command = new NpgsqlCommand(
                "SELECT compose_statement_timeout_seconds FROM config.config_service WHERE id = 1", connection, transaction) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };
            var value = await command.ExecuteScalarAsync(cancellationToken);

            /* No row, or a NULL column: the store has not been seeded yet. The shipped default is the
               answer, and the seed that runs a moment later inserts darling.json's value. */
            return value is int seconds ? seconds : McpCommandDeadlines.ComposedQueryFallbackSeconds;
        }
        catch (PostgresException ex)
            when (ex.SqlState is PostgresErrorCodes.UndefinedColumn or PostgresErrorCodes.UndefinedTable)
        {
            /* A store older than the column or the table. Also "no opinion", and expected on a first start
               against a pre-#2357 store, so it is not a warning. */
            await RecoverFromReadAsync(transaction);
            logger.LogDebug(
                "config_service.compose_statement_timeout_seconds is not present on this store ({SqlState}) — provisioning the roles with the shipped {Seconds}s default",
                ex.SqlState, McpCommandDeadlines.ComposedQueryFallbackSeconds);

            return McpCommandDeadlines.ComposedQueryFallbackSeconds;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            await RecoverFromReadAsync(transaction);
            logger.LogWarning(
                "Could not read config_service.compose_statement_timeout_seconds ({Message}) — leaving the viewer/mcp roles' statement_timeout at whatever the last successful provisioning set, rather than overwriting it with a default the operator did not choose. #2931's client-side composed-query deadline reads the same column, so writing a guess here would desync the two halves of that backstop.",
                ex.Message);

            return null;
        }
    }

}
