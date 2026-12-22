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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #4605: <see cref="ComposePanelRunner.ResolveHourlyEdgesVerdictAsync"/> over the hour ledger, against a real store and in
/// the run's own transaction shape (REPEATABLE READ, then READ ONLY). Two states the count guard meets that are not a count:
/// <list type="bullet">
/// <item>A ledger that does not cover the window (its <c>counted_since</c> is after the window start): the guard answers -1,
/// the runner returns no verdict and notes <see cref="ReadFallback.LedgerUncovered"/> with no log line, and the transaction is
/// usable for the raw panel statement with the statement timeout put back.</item>
/// <item>A store before V164 (its schema version is below <see cref="QueryStatsHourLedger.RungVersion"/>, and it has no ledger
/// table): the runner reads the schema version after its savepoint, before the guard's SQL, so the guard never runs. It returns no
/// verdict and notes <see cref="ReadFallback.GateFailed"/> with no log line, and the transaction is usable.</item>
/// <item>A store at V164 or later whose ledger table is gone (renamed by hand): that is a real fault, not a store the migration has
/// not reached. The guard faults inside its savepoint, the runner undoes it, returns no verdict, notes
/// <see cref="ReadFallback.GateFailed"/> and logs the one Warning every other guard fault logs, and the transaction is usable.</item>
/// </list>
/// Each fact also says what is NOT recorded, because a fallback that logged a Warning per panel run would flood a store whose
/// ledger simply has not caught up yet, and what IS recorded, because a store that lost a table must not go quiet.
///
/// <para><b>#1776 own-store</b>: mints a scratch database because it needs TimescaleDB's continuous aggregate and drops a
/// table, so it is deliberately NOT in the <c>live-postgres</c> collection.</para>
/// </summary>
public sealed class ComposeHourlyEdgesLedgerGuardLiveTests
{
    private static readonly DateTime H1 = new(2026, 1, 5, 0, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime H2 = H1.AddHours(3);

    private static readonly ComposeHourlyEdgesCandidate Candidate =
        new("query_stats", TimescaleSupport.QueryStatsIntervalHourlyView, H1, H2);

    [Fact]
    public async Task ALedgerThatDoesNotCoverTheWindow_GivesNoVerdict_NotesLedgerUncovered_LogsNothing_AndLeavesTheTransactionUsable()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateScratchAsync(ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PrepareStoreAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            var timeoutOutside = await TextAsync(connection, "SHOW statement_timeout", ct);

            /* Control: counted_since far below the window and nothing in either count, so the comparison finds no pair that
               disagrees and the same candidate, transaction shape and scope give a verdict and note nothing. */
            await QueryStatsLedgerSeed.SetCountedSinceAsync(connection, QueryStatsLedgerSeed.Low, ct);
            await using (var covered = await BeginSnapshotAsync(connection, ct))
            {
                var logger = new CapturingTestLogger();
                using var scope = ReadScope.Open(logger);
                var verdict = await ComposePanelRunner.ResolveHourlyEdgesVerdictAsync(connection, Candidate, null, 30, ct);

                Assert.NotNull(verdict);
                Assert.Equal("query_stats", verdict!.SourceTable);

                /* The verdict carries the candidate's whole window and the relation the guard proved: a panel that reads the hourly for [start, end) reads
                   exactly the hours the count guard covered. */
                Assert.Equal(H1, verdict.HourStartUtc);
                Assert.Equal(H2, verdict.HourEndUtc);
                Assert.Equal(TimescaleSupport.QueryStatsIntervalHourlyView, verdict.RollupView);
                Assert.Null(scope.Fallback);
                await covered.RollbackAsync(ct);
            }

            /* The ledger starts counting one hour after the window starts: the window is uncovered. */
            await QueryStatsLedgerSeed.SetCountedSinceAsync(connection, H1.AddHours(1), ct);
            await using (var uncovered = await BeginSnapshotAsync(connection, ct))
            {
                var logger = new CapturingTestLogger();
                using var scope = ReadScope.Open(logger);
                var verdict = await ComposePanelRunner.ResolveHourlyEdgesVerdictAsync(connection, Candidate, null, 30, ct);

                Assert.Null(verdict);
                Assert.Equal(ReadFallback.LedgerUncovered, scope.Fallback);
                Assert.Equal(ReadOutcome.FallbackRaw, ReadScope.Resolve(ReadOutcome.Ok, scope.Fallback));
                Assert.True(logger.Lines.Count == 0, "an uncovered ledger is an expected state and logs nothing: " + logger.Joined);

                /* The guard's 15 s timeout was put back before the early return, and the transaction still runs statements. */
                Assert.Equal(timeoutOutside, await TextAsync(connection, "SHOW statement_timeout", ct));
                Assert.Equal(1L, await ScalarAsync(connection, "SELECT 1", ct));
                Assert.Equal(0L, await ScalarAsync(connection, "SELECT count(*) FROM collect.query_stats", ct));
                await uncovered.RollbackAsync(ct);
            }

            bodySucceeded = true;
        }
        finally
        {
            await CleanupAsync(scratch, bodySucceeded);
        }
    }

    [Fact]
    public async Task ALedgerHourTheRollupDoesNotHold_GivesNoVerdict_NotesLedgerMismatch_LogsNothing_AndAMatchingHourPasses()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateScratchAsync(ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PrepareStoreAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            /* #9883: the ledger covers the window and counts rows in one hour that the rollup does not hold, the shape of an hour whose
               rollup has not caught up. The guard counts one differing pair, so the read stays on raw, and the note says why. */
            await QueryStatsLedgerSeed.SetCountedSinceAsync(connection, QueryStatsLedgerSeed.Low, ct);
            await ExecuteAsync(connection, $"INSERT INTO {QueryStatsHourLedger.LedgerTable} (server_id, server_name, bucket, n) VALUES (1, 'lab', '{H1.AddHours(1):yyyy-MM-dd HH:mm:ss}', 7)", ct);
            await using (var mismatched = await BeginSnapshotAsync(connection, ct))
            {
                var logger = new CapturingTestLogger();
                using var scope = ReadScope.Open(logger);
                var verdict = await ComposePanelRunner.ResolveHourlyEdgesVerdictAsync(connection, Candidate, null, 30, ct);

                Assert.Null(verdict);
                Assert.Equal(ReadFallback.LedgerMismatch, scope.Fallback);
                Assert.Equal(ReadOutcome.FallbackRaw, ReadScope.Resolve(ReadOutcome.Ok, scope.Fallback));
                Assert.True(logger.Lines.Count == 0, "a count mismatch is an expected state and logs nothing: " + logger.Joined);
                Assert.Equal(1L, await ScalarAsync(connection, "SELECT 1", ct));
                await mismatched.RollbackAsync(ct);
            }

            /* With the differing ledger row gone both sides hold nothing and agree: the verdict is given and nothing is noted. */
            await ExecuteAsync(connection, $"DELETE FROM {QueryStatsHourLedger.LedgerTable}", ct);
            await using (var matched = await BeginSnapshotAsync(connection, ct))
            {
                using var scope = ReadScope.Open(new CapturingTestLogger());
                var verdict = await ComposePanelRunner.ResolveHourlyEdgesVerdictAsync(connection, Candidate, null, 30, ct);

                Assert.NotNull(verdict);
                Assert.Null(scope.Fallback);
                await matched.RollbackAsync(ct);
            }

            bodySucceeded = true;
        }
        finally
        {
            await CleanupAsync(scratch, bodySucceeded);
        }
    }

    /// <summary>
    /// #10279: a run that resolved its scoped names hands the guard the registry ids (<see cref="IntervalRollupCountGuard.SqlFor(string, bool, bool, bool)"/>),
    /// and the guard scopes both of its sides by exactly those ids, the same ids the panel statement it vouches for reads with. The ledger holds
    /// an hour for server id 1 that the rollup does not. On the ids that carry 1 the guard counts it and the read stays on raw. On another
    /// server's id it does not, although the name still matches the ledger row, so a guard fed ids other than the read's proves other rows
    /// than the read takes. An empty id array scopes no registered row (it never reads as the fleet), and the unregistered-name arm and the
    /// fleet scope see the hour as they did.
    /// </summary>
    /// <summary>#4605: the transaction the guard and the panel run in is read only, so a composed statement cannot write to the store.</summary>
    [Fact]
    public async Task TheSnapshotTheGuardAndThePanelShare_IsReadOnly()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateScratchAsync(ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

        /* The guard fails on this empty store, which leaves the snapshot open with no verdict. */
        using var scope = ReadScope.Open(new CapturingTestLogger());
        await using var snapshot = await ComposePanelRunner.BeginHourlyEdgesSnapshotAsync(dataSource, Candidate, null, 30, false, ct);
        Assert.NotNull(snapshot);
        await using var show = new NpgsqlCommand("SHOW transaction_read_only", snapshot.Connection);
        Assert.Equal("on", await show.ExecuteScalarAsync(ct));
        await CleanupAsync(scratch, true);
    }

    /// <summary>
    /// #10279: the guard counts the ids the run resolved, never the names.
    /// </summary>
    [Fact]
    public async Task TheGuardCountsExactlyTheIdsItIsGiven_NotTheNames_AndAnEmptySetIsNotTheFleet()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateScratchAsync(ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PrepareStoreAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            await QueryStatsLedgerSeed.SetCountedSinceAsync(connection, QueryStatsLedgerSeed.Low, ct);
            await ExecuteAsync(connection, $"INSERT INTO {QueryStatsHourLedger.LedgerTable} (server_id, server_name, bucket, n) VALUES (1, 'lab', '{H1.AddHours(1):yyyy-MM-dd HH:mm:ss}', 7)", ct);

            async Task<bool> GuardSeesTheHourAsync(string[]? names, int[]? ids, string[]? unregistered)
            {
                await using var snapshot = await BeginSnapshotAsync(connection, ct);
                using var scope = ReadScope.Open(new CapturingTestLogger());
                var verdict = await ComposePanelRunner.ResolveHourlyEdgesVerdictAsync(connection, Candidate, names, 30, ct, unregistered, ids);
                var seen = verdict is null;
                if (seen)
                {
                    Assert.Equal(ReadFallback.LedgerMismatch, scope.Fallback);
                }
                else
                {
                    Assert.Null(scope.Fallback);
                }

                await snapshot.RollbackAsync(ct);
                return seen;
            }

            Assert.True(await GuardSeesTheHourAsync(["lab"], [1], null), "the ids that carry server 1 count its hour");
            Assert.True(await GuardSeesTheHourAsync(["lab"], [1, 2], null), "an id set that holds server 1 counts its hour");
            Assert.False(await GuardSeesTheHourAsync(["lab"], [2], null), "another server's id does not count server 1's hour, though the name matches its ledger row");
            Assert.False(await GuardSeesTheHourAsync(["lab"], [], null), "an empty id set scopes no registered row");
            Assert.True(await GuardSeesTheHourAsync(["lab"], [], ["lab"]), "the unregistered-name arm still matches the stored name");
            Assert.True(await GuardSeesTheHourAsync(null, null, null), "a fleet scope counts every server's hours");
            Assert.True(await GuardSeesTheHourAsync([], null, null), "an empty name list is the fleet, as the panel reads it");

            bodySucceeded = true;
        }
        finally
        {
            await CleanupAsync(scratch, bodySucceeded);
        }
    }

    [Fact]
    public async Task AStoreBeforeTheLedger_ReadsItsVersion_NeverRunsTheGuard_NotesGateFailed_WithNoLogLine_AndLeavesTheTransactionUsable()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateScratchAsync(ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PrepareStoreAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            /* A store that has not reached V164 has neither ledger table, and its schema version is below the rung: the rung
               stamps darling_schema_version in the same transaction as its tables, so the two go together. */
            await ExecuteAsync(connection, $"DROP TABLE {QueryStatsHourLedger.StateTable}", ct);
            await ExecuteAsync(connection, $"DROP TABLE {QueryStatsHourLedger.LedgerTable}", ct);
            await ExecuteAsync(connection, $"DELETE FROM darling_schema_version WHERE version >= {QueryStatsHourLedger.RungVersion}", ct);
            Assert.True(await ScalarAsync(connection, "SELECT COALESCE(MAX(version), 0) FROM darling_schema_version", ct) < QueryStatsHourLedger.RungVersion);

            var timeoutOutside = await TextAsync(connection, "SHOW statement_timeout", ct);
            await using var snapshot = await BeginSnapshotAsync(connection, ct);
            var logger = new CapturingTestLogger();
            using var scope = ReadScope.Open(logger);
            var verdict = await ComposePanelRunner.ResolveHourlyEdgesVerdictAsync(connection, Candidate, null, 30, ct);

            Assert.Null(verdict);
            Assert.Equal(ReadFallback.GateFailed, scope.Fallback);
            Assert.Equal(ReadOutcome.GateFailed, ReadScope.Resolve(ReadOutcome.Ok, scope.Fallback));
            Assert.True(logger.Lines.Count == 0, "a store before V164 falls back with no log line at any level: " + logger.Joined);

            /* The guard never ran, so nothing aborted the transaction and its statement timeout was never moved: the panel's raw
               statement runs on it as it stands. */
            Assert.Equal(timeoutOutside, await TextAsync(connection, "SHOW statement_timeout", ct));
            Assert.Equal(1L, await ScalarAsync(connection, "SELECT 1", ct));
            Assert.Equal(0L, await ScalarAsync(connection, "SELECT count(*) FROM collect.query_stats", ct));
            await snapshot.RollbackAsync(ct);

            bodySucceeded = true;
        }
        finally
        {
            await CleanupAsync(scratch, bodySucceeded);
        }
    }

    [Fact]
    public async Task AStoreAtTheRungWhoseLedgerTableIsGone_FaultsInTheSavepoint_NotesGateFailed_WithTheOneWarning_AndLeavesTheTransactionUsable()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateScratchAsync(ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PrepareStoreAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            /* The store is at the rung (its schema version says the ledger exists) but the ledger table was renamed by hand.
               That is a fault, not a store the migration has not reached: it must log, and it must not be taken for the pre-V164
               state. */
            await ExecuteAsync(connection, $"ALTER TABLE {QueryStatsHourLedger.LedgerTable} RENAME TO query_stats_hour_ledger_renamed", ct);
            Assert.True(await ScalarAsync(connection, "SELECT COALESCE(MAX(version), 0) FROM darling_schema_version", ct) >= QueryStatsHourLedger.RungVersion);

            await using var snapshot = await BeginSnapshotAsync(connection, ct);
            var logger = new CapturingTestLogger();
            using var scope = ReadScope.Open(logger);
            var verdict = await ComposePanelRunner.ResolveHourlyEdgesVerdictAsync(connection, Candidate, null, 30, ct);

            Assert.Null(verdict);
            Assert.Equal(ReadFallback.GateFailed, scope.Fallback);
            Assert.Equal(ReadOutcome.GateFailed, ReadScope.Resolve(ReadOutcome.Ok, scope.Fallback));
            Assert.True(logger.CountAtLevel(LogLevel.Warning) == 1, "a store at V164 or later that lost its ledger table warns once: " + logger.Joined);

            /* The failed statement aborted the transaction; the rollback to the savepoint made it usable again, so the
               panel's raw statement can run on it. */
            Assert.Equal(1L, await ScalarAsync(connection, "SELECT 1", ct));
            Assert.Equal(0L, await ScalarAsync(connection, "SELECT count(*) FROM collect.query_stats", ct));
            await snapshot.RollbackAsync(ct);

            bodySucceeded = true;
        }
        finally
        {
            await CleanupAsync(scratch, bodySucceeded);
        }
    }

    /// <summary>
    /// #9357: the runner runs the guard for the candidate's own source. A procedure_stats candidate reads the procedure ledger: a covered,
    /// empty window gives a verdict for that source, an uncovered one notes LedgerUncovered, and a store below V300 (its two tables gone)
    /// notes GateFailed from the schema version with no guard run and no log line, while a query_stats candidate on the same store still
    /// gets its verdict, because that source's rung is V164.
    /// </summary>
    [Fact]
    public async Task AProcedureStatsCandidate_ReadsTheProcedureLedger_AndAStoreBelowV300_FailsTheGateQuietly_WhileQueryStatsStillGetsItsVerdict()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateScratchAsync(ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PrepareStoreAsync(connection, ct);
        var procedure = new ComposeHourlyEdgesCandidate("procedure_stats", TimescaleSupport.ProcedureStatsIntervalHourlyView, H1, H2);

        var bodySucceeded = false;
        try
        {
            await ExecuteAsync(connection, $"UPDATE {ProcedureStatsHourLedger.StateTable} SET counted_since = '2000-01-01'", ct);
            await using (var covered = await BeginSnapshotAsync(connection, ct))
            {
                using var scope = ReadScope.Open(new CapturingTestLogger());
                var verdict = await ComposePanelRunner.ResolveHourlyEdgesVerdictAsync(connection, procedure, null, 30, ct);
                Assert.NotNull(verdict);
                Assert.Equal("procedure_stats", verdict!.SourceTable);
                Assert.Equal(H1, verdict.HourStartUtc);
                Assert.Equal(H2, verdict.HourEndUtc);
                Assert.Equal(TimescaleSupport.ProcedureStatsIntervalHourlyView, verdict.RollupView);
                Assert.Null(scope.Fallback);
                await covered.RollbackAsync(ct);
            }

            /* Only the procedure ledger decides: a query_stats ledger that starts late does not uncover a procedure window. */
            await QueryStatsLedgerSeed.SetCountedSinceAsync(connection, H1.AddHours(1), ct);
            await using (var other = await BeginSnapshotAsync(connection, ct))
            {
                using var scope = ReadScope.Open(new CapturingTestLogger());
                Assert.NotNull(await ComposePanelRunner.ResolveHourlyEdgesVerdictAsync(connection, procedure, null, 30, ct));
                Assert.Null(scope.Fallback);
                await other.RollbackAsync(ct);
            }

            await ExecuteAsync(connection, $"UPDATE {ProcedureStatsHourLedger.StateTable} SET counted_since = '{H1.AddHours(1):yyyy-MM-dd HH:mm:ss}'", ct);
            await using (var uncovered = await BeginSnapshotAsync(connection, ct))
            {
                var logger = new CapturingTestLogger();
                using var scope = ReadScope.Open(logger);
                Assert.Null(await ComposePanelRunner.ResolveHourlyEdgesVerdictAsync(connection, procedure, null, 30, ct));
                Assert.Equal(ReadFallback.LedgerUncovered, scope.Fallback);
                Assert.True(logger.Lines.Count == 0, "an uncovered ledger logs nothing: " + logger.Joined);
                await uncovered.RollbackAsync(ct);
            }

            /* A store before V300: no procedure ledger tables and the schema version says so. */
            await ExecuteAsync(connection, $"DROP TABLE {ProcedureStatsHourLedger.StateTable}", ct);
            await ExecuteAsync(connection, $"DROP TABLE {ProcedureStatsHourLedger.LedgerTable}", ct);
            await ExecuteAsync(connection, $"DELETE FROM darling_schema_version WHERE version >= {ProcedureStatsHourLedger.RungVersion}", ct);
            await QueryStatsLedgerSeed.SetCountedSinceAsync(connection, QueryStatsLedgerSeed.Low, ct);
            await using (var below = await BeginSnapshotAsync(connection, ct))
            {
                var logger = new CapturingTestLogger();
                using var scope = ReadScope.Open(logger);
                Assert.Null(await ComposePanelRunner.ResolveHourlyEdgesVerdictAsync(connection, procedure, null, 30, ct));
                Assert.Equal(ReadFallback.GateFailed, scope.Fallback);
                Assert.True(logger.Lines.Count == 0, "a store below the rung logs nothing: " + logger.Joined);
                await below.RollbackAsync(ct);
            }

            await using (var query = await BeginSnapshotAsync(connection, ct))
            {
                using var scope = ReadScope.Open(new CapturingTestLogger());
                var verdict = await ComposePanelRunner.ResolveHourlyEdgesVerdictAsync(connection, Candidate, null, 30, ct);
                Assert.NotNull(verdict);
                Assert.Equal("query_stats", verdict!.SourceTable);
                Assert.Null(scope.Fallback);
                await query.RollbackAsync(ct);
            }

            bodySucceeded = true;
        }
        finally
        {
            await CleanupAsync(scratch, bodySucceeded);
        }
    }

    private static async Task<ScratchPostgres> CreateScratchAsync(CancellationToken ct)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live hour-ledger runner tests.");
        return await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
    }

    /// <summary>Migrates the scratch store, makes the hourly rollup the guard reads and stops the TimescaleDB scheduler.</summary>
    private static async Task PrepareStoreAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The hour-ledger runner tests need TimescaleDB: the guard reads a continuous aggregate.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));

        await ExecuteAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
    }

    /// <summary>The run's transaction shape: REPEATABLE READ, then READ ONLY.</summary>
    private static async Task<NpgsqlTransaction> BeginSnapshotAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct);
        await ExecuteAsync(connection, "SET TRANSACTION READ ONLY", ct);
        return transaction;
    }

    private static Task CleanupAsync(ScratchPostgres scratch, bool bodySucceeded) =>
        LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
        {
            await using var probe = new NpgsqlCommand(
                "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE datname = pg_catalog.current_database() " +
                "AND backend_type LIKE 'TimescaleDB Background Worker Scheduler%'", cleanup);
            var schedulers = Convert.ToInt64(await probe.ExecuteScalarAsync(cleanupCt));
            Assert.Equal(0L, schedulers);
        });

    private static async Task<long> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct));
    }

    private static async Task<string?> TextAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return Convert.ToString(await command.ExecuteScalarAsync(ct));
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }
}
