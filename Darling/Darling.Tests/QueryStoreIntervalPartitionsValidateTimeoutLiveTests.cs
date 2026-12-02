/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The interval tables' VALIDATE (#5571) under its statement timeout, the rollup tables' rule (#10222): the server's cancel at the limit (57014) is a timeout of
/// the step to retry, so the transaction rolls back, the NOT VALID bound stays armed and the next pass validates. The clock is explicit and the cancel comes from
/// a held lock under a one second limit, so no test depends on timing.
/// </summary>
/* #1776 own-store: the test mints its own scratch database through ScratchPostgres and touches nothing on the shared one. */
public sealed class QueryStoreIntervalPartitionsValidateTimeoutLiveTests
{
    private const string SkipReason = "Set DARLING_TEST_PG to run the interval validate timeout live fact (the test mints its own scratch database).";

    private static readonly DateTime T0 = new(2026, 12, 10, 10, 30, 0, DateTimeKind.Unspecified);

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct) => ComposeStampLiveSupport.ExecAsync(connection, sql, ct);

    [Fact]
    public async Task AnIntervalValidateThatHitsItsStatementTimeout_IsReportedAsATimeoutToRetry_LeavesTheBoundArmed_AndValidatesOnTheNextPass()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var blocker = new NpgsqlConnection(scratch.ConnectionString);
        await blocker.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            foreach (var table in QueryStoreIntervalPartitions.All)
            {
                var armed = await QueryStoreIntervalPartitions.ArmAsync(connection, table, T0, new QueryStoreIntervalPartitionsLiveTests.ListLogger(), ct);
                Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.Done, armed.Outcome);
                var armedState = await QueryStoreIntervalPartitions.ReadStateAsync(connection, table, ct);
                Assert.True(armedState.CheckPresent);
                Assert.False(armedState.CheckValid);

                var log = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
                QueryStoreIntervalPartitions.StepResult held;
                await using (var hold = await blocker.BeginTransactionAsync(ct))
                {
                    /* The hold is SHARE UPDATE EXCLUSIVE on the legacy table, the lock a VALIDATE needs, and lasts until the VALIDATE has ended. The VALIDATE waits for it
                       under a one second statement timeout, which is shorter than the lock timeout, so the server cancels it at the statement timeout every time. */
                    await ExecAsync(blocker, $"LOCK TABLE {table.Legacy} IN SHARE UPDATE EXCLUSIVE MODE", ct);
                    held = await QueryStoreIntervalPartitions.ValidateAsync(connection, table, T0, log, 1, ct);
                    await hold.RollbackAsync(ct);
                }

                /* A timeout of the step: a retry that names the seconds, logged as a warning with the table and the seconds, and not a lock timeout. */
                Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.RetryLater, held.Outcome);
                Assert.Equal("validate timed out after 1 s", held.Detail);
                Assert.Contains(log.Lines, line => line.Level == LogLevel.Warning && line.Message.Contains(table.Parent, StringComparison.Ordinal) && line.Message.Contains("timed out after 1 s", StringComparison.Ordinal));
                Assert.DoesNotContain(log.Lines, line => line.Message.Contains("lock timeout", StringComparison.Ordinal));

                /* The transaction rolled back: the bound is still armed, not valid, and at the same S. */
                var state = await QueryStoreIntervalPartitions.ReadStateAsync(connection, table, ct);
                Assert.True(state.CheckPresent);
                Assert.False(state.CheckValid);
                Assert.Equal(armedState.CheckBound, state.CheckBound);

                /* The next pass, with the hold gone, validates. */
                var next = await QueryStoreIntervalPartitions.ValidateAsync(connection, table, T0, new QueryStoreIntervalPartitionsLiveTests.ListLogger(), ct);
                Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.Done, next.Outcome);
                Assert.True((await QueryStoreIntervalPartitions.ReadStateAsync(connection, table, ct)).CheckValid);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }
}
