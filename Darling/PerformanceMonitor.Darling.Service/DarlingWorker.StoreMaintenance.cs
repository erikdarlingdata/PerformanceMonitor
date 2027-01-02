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
using System.Diagnostics;
using System.Data;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Runtime.Versioning;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Hosting.WindowsServices;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using ServerClock = PerformanceMonitor.Analysis.Baselines.ServerClock;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Notifications;
using PerformanceMonitor.PlanAnalysis;

namespace PerformanceMonitor.Darling.Service;

public sealed partial class DarlingWorker
{
    /// <summary>
    /// The start's retention pass (#14525), beside the collection loop on its own connection: it creates, converges and judges every
    /// retention policy, then logs where each superseded hourly rollup stands (#3653). Never throws but for cancellation.
    /// </summary>
    private async Task RunStartupRetentionAsync(NpgsqlDataSource postgres, CancellationToken stoppingToken)
    {
        var clock = Stopwatch.StartNew();
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.Startup, stoppingToken);
            await TimescaleSupport.EnsureRetentionPoliciesAsync(connection, _logger, stoppingToken);
            await TimescaleSupport.LogSupersededHourlyRollupCoverageAsync(connection, _logger, DateTime.UtcNow, stoppingToken);
            _logger.LogInformation(
                "Startup retention pass finished in {ElapsedMs} ms, beside the collection loop", clock.ElapsedMilliseconds);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning(
                "The startup retention pass could not finish. The store maintenance pass that follows it judges every retention policy again: {Message}",
                ex.Message);
        }
    }

    /// <summary>
    /// Materializes the baseline aggregates over existing history (#1757), concurrently with the sweep and after the start's retention
    /// pass. Takes its OWN connection because the startup one is disposed when the TimescaleDB block exits.
    /// </summary>
    private async Task RunBaselineBackfillAsync(NpgsqlDataSource postgres, Task startupRetention, CancellationToken stoppingToken)
    {
        try
        {
            await startupRetention;
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.BaselineBackfill, stoppingToken);
            var backfilled = await TimescaleSupport.BackfillBaselineAggregatesAsync(connection, _logger, stoppingToken);
            /* #8549: the daily wait totals, on the same connection and the same off-the-start-path run. */
            await TimescaleSupport.BackfillWaitStatsDailyAsync(connection, _logger, DateTime.UtcNow, stoppingToken);
            /* #8549: the oldest-run rollup under the Job History note, the same way. */
            await TimescaleSupport.BackfillJobHistoryOldestDailyAsync(connection, _logger, DateTime.UtcNow, stoppingToken);
            if (backfilled > 0)
            {
                _logger.LogInformation(
                    "TimescaleDB: baseline backfill complete — {Backfilled} aggregate(s) materialized over pre-existing history.",
                    backfilled);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning(
                "Baseline aggregate backfill could not run — baselines are computed from however much history the aggregates already hold: {Message}",
                ex.Message);
        }
    }

    /// <summary>
    /// Refreshes the rebuilt collection-health rollup once (#4812, <see cref="TimescaleSupport.WarmCollectionHealthHourlyAsync"/>),
    /// on its own connection for the reason <see cref="RunBaselineBackfillAsync"/> gives.
    /// </summary>
    private async Task RunCollectionHealthRollupWarmAsync(NpgsqlDataSource postgres, CancellationToken stoppingToken)
    {
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RollupWarm, stoppingToken);
            await TimescaleSupport.WarmCollectionHealthHourlyAsync(connection, _logger, DateTime.UtcNow, stoppingToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning(
                "Could not open a connection to refresh the collection-health rollup (#4812) - it fills on its refresh policy's first run: {Message}",
                ex.Message);
        }
    }

    /// <summary>
    /// #4391: true only with zero isolated per-aggregate failures (an off-grid aggregate whose chunk width could not be set
    /// counts, #10663). Remaining holes do not disqualify, since the raw purge trigger re-measures them.
    /// </summary>
    internal static bool RepairEpochStampAllowed(TimescaleSupport.MaterializationHoleRepairSummary summary)
        => summary.Failures == 0;

    /// <summary>
    /// #11527: whether <paramref name="ex"/> is PostgreSQL's "tuple concurrently updated" (XX000), the catalog row update lost race.
    /// An XX000 with another message is an internal fault and is not retried.
    /// </summary>
    internal static bool IsConcurrentCatalogUpdate(Exception ex)
        => ex is PostgresException { SqlState: PostgresErrorCodes.InternalError } pg
           && pg.MessageText.Contains("tuple concurrently updated", StringComparison.Ordinal);

    /// <summary>
    /// #11527: stamps one raw relation's retention job with the repair epoch, retrying after <see cref="CatalogRaceRetryPauses"/>
    /// when the write lost a race with the scheduler. Any other failure, and the last attempt's, reaches the caller.
    /// An XX-class error closes the Npgsql connection (see <c>DarlingManagedRoles.ExecuteSerializedAsync</c>), so it is reopened
    /// after any failure: the retry and later users of the shared connection (#4716, #6070) need it.
    /// </summary>
    internal static async Task RunWithCatalogRaceRetryAsync(
        NpgsqlConnection connection, Func<CancellationToken, Task> write, ILogger logger, string relation,
        CancellationToken cancellationToken, Func<TimeSpan, CancellationToken, Task>? delay = null, string? sessionName = null)
    {
        delay ??= Task.Delay;
        for (var attempt = 0; ; attempt++)
        {
            try
            {
                await write(cancellationToken);
                return;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                if (connection.State != System.Data.ConnectionState.Open)
                {
                    try
                    {
                        await connection.OpenAsync(cancellationToken);

                        /* #11529: the reopen starts from the pool's name, so the session is named again, or the rest of the repair
                           shows in pg_stat_activity under the service's default name. */
                        if (sessionName is not null)
                        {
                            await StoreSessionNames.NameAsync(connection, sessionName, cancellationToken);
                        }
                    }
                    catch (Exception reopen) when (reopen is not OperationCanceledException)
                    {
                        /* The original failure is the one to report; a store that will not reopen fails the caller's next statement. */
                    }
                }

                if (attempt >= CatalogRaceRetryPauses.Length || !IsConcurrentCatalogUpdate(ex))
                {
                    throw;
                }

                logger.LogDebug(
                    "Stamping the repair epoch on {Relation}'s raw retention job lost a race with the scheduler ({Message}) - attempt {Attempt} of {Attempts} runs again.",
                    relation, ex.Message, attempt + 2, CatalogRaceRetryPauses.Length + 1);
                await delay(CatalogRaceRetryPauses[attempt], cancellationToken);
            }
        }
    }

    /// <summary>
    /// Runs <see cref="PartialDailyHeal.RunAsync"/> (#4716) on the hole repair's connection after its completion stamp, with one
    /// INFORMATION line whatever it found (#3756). Returns true when the heal's copy-lock release closed the session (#10807).
    /// </summary>
    private async Task<bool> RunPartialDailyHealAsync(NpgsqlConnection connection, NpgsqlDataSource postgres, CancellationToken stoppingToken)
    {
        try
        {
            var summary = await PartialDailyHeal.RunAsync(connection, _logger, DateTime.UtcNow, stoppingToken, postgres);
            _logger.LogInformation(
                "Partial-daily heal (#4716): {Checked} daily rollup(s) checked, {AlreadyDone} already done, {Compared} day(s) compared, {Partial} partial, {Refreshed} refreshed ({Chained} more chained to dependent dailies), {Failures} failure(s), in {Seconds:F1} s.",
                summary.DailiesChecked, summary.DailiesAlreadyDone, summary.DaysCompared, summary.DaysPartial,
                summary.DaysRefreshed, summary.DaysChained, summary.Failures, summary.Elapsed.TotalSeconds);
            return summary.CopyLockReleaseClosedSession;
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            _logger.LogInformation(
                "Partial-daily heal (#4716) was cancelled before it could report — at shutdown that is expected, and a daily it had not finished has no marker, so the next start walks it again.");
        }
        catch (Exception ex)
        {
            var sqlState = ex is NpgsqlException { SqlState: { Length: > 0 } state } ? state : null;
            _logger.LogWarning(
                "Partial-daily heal (#4716) could not run — a daily it had not finished has no marker, so the next start walks it again: {ExceptionType}{SqlState}",
                ex.GetType().Name, sqlState is null ? "" : $", SQLSTATE {sqlState}");
        }

        return false;
    }

    /// <summary>
    /// Runs <see cref="TimescaleSupport.RepairDailyChildHolesAsync"/> (#6070) on the hole repair's own connection, writing one
    /// INFORMATION line whatever it found (#3756). A failure is one WARNING.
    /// </summary>
    private async Task RunDailyChildHoleRepairAsync(NpgsqlConnection connection, NpgsqlDataSource postgres, CancellationToken stoppingToken)
    {
        try
        {
            var summary = await TimescaleSupport.RepairDailyChildHolesAsync(connection, _logger, DateTime.UtcNow, stoppingToken, postgres);
            _logger.LogInformation(
                "Daily-child hole repair (#6070): {Scanned} daily-parented rollup(s) scanned, {Found} day(s) missing that the parent holds, {Refreshed} refreshed, {Failures} failure(s){More}, in {Seconds:F1} s",
                summary.DailiesScanned, summary.DaysFound, summary.DaysRefreshed, summary.Failures,
                summary.DaysRemaining ? " - more remain for the next start" : string.Empty, summary.Elapsed.TotalSeconds);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            _logger.LogInformation(
                "Daily-child hole repair (#6070) was cancelled before it could report - at shutdown that is expected, and the next start scans again.");
        }
        catch (Exception ex)
        {
            _logger.LogWarning(
                "Daily-child hole repair (#6070) could not run - the next start scans again: {ExceptionType}",
                ex.GetType().Name);
        }
    }

    /// <summary>
    /// Runs <see cref="PgSettingScrub.RunAsync"/> once (#4348), concurrently with startup, on its own connection and with its own
    /// catch as in <see cref="RunMaterializationHoleRepairAsync"/>. Writes one INFORMATION line whatever it found.
    /// </summary>
    private async Task RunPgSettingScrubAsync(NpgsqlDataSource postgres, CancellationToken stoppingToken)
    {
        try
        {
            var summary = await PgSettingScrub.RunAsync(postgres, _logger, stoppingToken);
            if (summary.AlreadyDone)
            {
                _logger.LogInformation("Postgres setting scrub (#4348): already scrubbed at the current rules version — nothing to do.");
            }
            else
            {
                _logger.LogInformation(
                    "Postgres setting scrub (#4348): {Candidates} candidate row(s) read, {Updated} row(s) redacted across {Days} day(s).",
                    summary.CandidatesRead, summary.RowsUpdated, summary.DaysTouched);
            }
        }
        catch (OperationCanceledException)
        {
            _logger.LogInformation(
                "Postgres setting scrub (#4348) was cancelled before it could report — at shutdown that is expected, and the next start retries from the top because the marker is only written after every batch completes.");
            throw;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning(
                "Postgres setting scrub (#4348) could not run — any row an older collector build stored unredacted stays as it is until the next start retries: {Message}",
                ex.Message);
        }
    }

    /// <summary>
    /// Runs <see cref="PgStatementTextScrub.RunAsync"/> once (#4348), concurrently with startup, isolated as in
    /// <see cref="RunPgSettingScrubAsync"/>. A store it cannot reach retries at the next start.
    /// </summary>
    private async Task RunPgStatementTextScrubAsync(NpgsqlDataSource postgres, CancellationToken stoppingToken)
    {
        try
        {
            var summary = await PgStatementTextScrub.RunAsync(postgres, _logger, stoppingToken);
            if (summary.AlreadyDone)
            {
                _logger.LogInformation("Postgres statement-text scrub (#4348): already scrubbed at the current scrub version — nothing to do.");
            }
            else
            {
                _logger.LogInformation(
                    "Postgres statement-text scrub (#4348): {StatementTextUpdated} pg_statement_text row(s) and {BlockingEdgesUpdated} pg_blocking_edges row(s) updated.",
                    summary.StatementTextRowsUpdated, summary.BlockingEdgesRowsUpdated);
            }
        }
        catch (OperationCanceledException)
        {
            _logger.LogInformation(
                "Postgres statement-text scrub (#4348) was cancelled before it could report — at shutdown that is expected, and the next start retries from the top because the marker is only written after every batch completes.");
            throw;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* Never the exception TEXT — just the exception type and SQLSTATE (when it is an NpgsqlException),
               the same discipline PgStatementTextScrub's own per-server/per-day catches apply. */
            _logger.LogWarning(
                "Postgres statement-text scrub (#4348) could not run ({ExceptionType}{SqlState}) — the scrub retries at the next start.",
                ex.GetType().Name, ex is NpgsqlException npgsqlEx ? $", SQLSTATE {npgsqlEx.SqlState}" : string.Empty);
        }
    }

    /// <summary>
    /// Runs <see cref="DeadlockDuplicateCleanup.RunAsync"/> once, concurrently with startup, isolated as in
    /// <see cref="RunPgStatementTextScrubAsync"/>. A store it cannot reach retries at the next start.
    /// </summary>
    private async Task RunDeadlockDuplicateCleanupAsync(NpgsqlDataSource postgres, CancellationToken stoppingToken)
    {
        try
        {
            var summary = await DeadlockDuplicateCleanup.RunAsync(postgres, _logger, stoppingToken);
            if (summary.AlreadyDone)
            {
                _logger.LogInformation("Deadlock duplicate cleanup: already done at the current cleanup version — nothing to do.");
            }
            else
            {
                _logger.LogInformation(
                    "Deadlock duplicate cleanup: {Removed} exact duplicate row(s) removed across {Days} (server, day) batch(es).",
                    summary.RowsRemoved, summary.DaysVisited);
            }
        }
        catch (OperationCanceledException)
        {
            _logger.LogInformation(
                "Deadlock duplicate cleanup was cancelled before it could report — at shutdown that is expected, and the next start retries because the marker is only written after every batch completes.");
            throw;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* Never the exception TEXT — just the exception type and SQLSTATE (when it is an NpgsqlException). */
            _logger.LogWarning(
                "Deadlock duplicate cleanup could not run ({ExceptionType}{SqlState}) — the cleanup retries at the next start.",
                ex.GetType().Name, ex is NpgsqlException npgsqlEx ? $", SQLSTATE {npgsqlEx.SqlState}" : string.Empty);
        }
    }

    /// <summary>
    /// Runs <see cref="PlanForceActionDetailScrub.RunAsync"/> once (#4346), concurrently with startup, isolated as in
    /// <see cref="RunPgSettingScrubAsync"/>.
    /// </summary>
    private async Task RunPlanForceActionDetailScrubAsync(NpgsqlDataSource postgres, CancellationToken stoppingToken)
    {
        try
        {
            var summary = await PlanForceActionDetailScrub.RunAsync(postgres, _logger, stoppingToken);
            if (summary.AlreadyDone)
            {
                _logger.LogInformation("Plan-force-action detail scrub (#4346): already scrubbed — nothing to do.");
            }
            else
            {
                _logger.LogInformation(
                    "Plan-force-action detail scrub (#4346): {Candidates} candidate row(s) read, {Updated} row(s) redacted.",
                    summary.CandidatesRead, summary.RowsUpdated);
            }
        }
        catch (OperationCanceledException)
        {
            _logger.LogInformation(
                "Plan-force-action detail scrub (#4346) was cancelled before it could report — at shutdown that is expected, and the next start retries from the top because the marker is only written after every batch completes.");
            throw;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* Never ex.Message here — this scrub's whole reason for existing is a row that carried
               unredacted exception text, and its own failure path must not repeat that mistake. Log the
               exception's type and SQLSTATE only, the same shape SanitizeDetailForAudit's own matched
               templates and CollectionFailure.Describe use. */
            var sqlState = ex is Npgsql.NpgsqlException { SqlState: { Length: > 0 } state } ? state : null;
            _logger.LogWarning(
                "Plan-force-action detail scrub (#4346) could not run — any legacy row stays as it is until the next start retries: {ExceptionType}{SqlState}",
                ex.GetType().Name, sqlState is null ? "" : $", SQLSTATE {sqlState}");
        }
    }
}
