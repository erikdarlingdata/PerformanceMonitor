/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test mints its own scratch store database through ScratchPostgres. */

/// <summary>
/// #10223: the <c>collection_log</c> write. A SUCCESS row commits without waiting for the WAL flush and every other outcome commits as the
/// session is set, so a failed run's outcome is on disk when its write returns. A probe trigger on the table records the transaction's
/// <c>synchronous_commit</c> at the moment the row is inserted, which is the value the commit then uses, so the tests read the commit mode
/// itself and never a timing.
/// </summary>
public sealed class CollectionLogCommitModeLiveTests
{
    private const int ServerId = -1022310;
    private const string Collector = "wait_stats";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static ServerRuntime Runtime(int serverId, string name)
    {
        var config = new MonitoredServer { Name = name, Host = name + ".invalid" };
        return new ServerRuntime
        {
            Config = config,
            ConnectionString = "Server=tcp:" + name + ",1433;Initial Catalog=master;Encrypt=True",
            Target = new CollectorTargetInfo(),
            StorageName = name,
            ServerId = serverId,
        };
    }

    /// <summary>A pool of one, on a store whose default is a synchronous commit, so a setting that leaked from one write would show on the next
    /// lease of the same physical connection.</summary>
    private static async Task<NpgsqlDataSource> SourceAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        await using (var admin = new NpgsqlConnection(scratch.ConnectionString))
        {
            await admin.OpenAsync(ct);
            await ExecAsync(admin, $"ALTER DATABASE \"{scratch.DatabaseName}\" SET synchronous_commit = on", ct);
            await ExecAsync(admin, "CREATE TABLE public.commit_mode_probe (log_id bigint PRIMARY KEY, mode text NOT NULL)", ct);
            await ExecAsync(admin,
                "CREATE FUNCTION public.commit_mode_probe_fn() RETURNS trigger LANGUAGE plpgsql AS $f$ BEGIN "
                + "INSERT INTO public.commit_mode_probe VALUES (NEW.log_id, pg_catalog.current_setting('synchronous_commit')); RETURN NEW; END $f$", ct);
            await ExecAsync(admin,
                "CREATE TRIGGER commit_mode_probe AFTER INSERT ON collect.collection_log FOR EACH ROW EXECUTE FUNCTION public.commit_mode_probe_fn()", ct);
        }

        var builder = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { MaxPoolSize = 1, Pooling = true };
        return NpgsqlDataSource.Create(builder.ConnectionString);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task WriteAsync(NpgsqlDataSource source, string status, string? error, CancellationToken ct, int serverId = ServerId, string collector = Collector)
    {
        await DarlingObservability.LogCollectionAsync(
            source, Runtime(serverId, "commit-mode"), collector, status, rowsCollected: 7, sqlMs: 120, storageMs: 30, errorMessage: error,
            fanout: new FanoutCost(3, "db_one", 90), phases: null, drain: null, fetchPhases: null, sweepPeerMaxMs: 15, logger: null, cancellationToken: ct,
            readSource: "replica_one");
    }

    /// <summary>The commit mode each row of the status was inserted under, from a connection that is not the writer's.</summary>
    private static async Task<List<string>> ModesAsync(string connectionString, string status, CancellationToken ct, int serverId = ServerId)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var command = new NpgsqlCommand(
            "SELECT p.mode FROM collect.collection_log c JOIN public.commit_mode_probe p USING (log_id) WHERE c.server_id = $1 AND c.status = $2 ORDER BY c.log_id", connection);
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(status);
        var modes = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            modes.Add(reader.GetString(0));
        }

        return modes;
    }

    private static async Task<string> SessionModeAsync(NpgsqlDataSource source, CancellationToken ct)
    {
        await using var connection = await source.OpenConnectionAsync(ct);
        await using var command = new NpgsqlCommand("SHOW synchronous_commit", connection);
        return (string)(await command.ExecuteScalarAsync(ct))!;
    }

    [Fact]
    public async Task SuccessRow_CommitsWithoutTheFlushWait_EveryOtherOutcomeKeepsTheSessionSetting_AndNothingLeaks()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live collection log test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var source = await SourceAsync(scratch, ct);

        Assert.Equal("on", await SessionModeAsync(source, ct));

        await WriteAsync(source, "SUCCESS", null, ct);
        Assert.Equal("on", await SessionModeAsync(source, ct));

        var others = new[] { "ERROR", "PERMISSIONS", "SESSION_MISSING", "WARNING", "SKIPPED", "YIELDED", EnumeratedCollectorDriver.AbandonedStatus };
        foreach (var status in others)
        {
            await WriteAsync(source, status, "outcome text", ct);
        }

        Assert.Equal(new[] { "off" },await ModesAsync(scratch.ConnectionString, "SUCCESS", ct));
        foreach (var status in others)
        {
            Assert.Equal(new[] { "on" },await ModesAsync(scratch.ConnectionString, status, ct));
        }

        /* The pool holds one physical connection, so this lease is the writer's own: the SUCCESS write's setting ended with its transaction. */
        Assert.Equal("on", await SessionModeAsync(source, ct));

        /* The control: a plain insert, the statement as it was before the mode, records the session setting for a SUCCESS row, which is
           what the probe would read for every SUCCESS row there. */
        await using (var connection = await source.OpenConnectionAsync(ct))
        await using (var command = new NpgsqlCommand(
            "INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected) "
            + "VALUES (1022310001, $1, 'commit-mode', $2, now() AT TIME ZONE 'UTC', 1, 'SUCCESS', 1)", connection))
        {
            command.Parameters.AddWithValue(ServerId - 1);
            command.Parameters.AddWithValue(Collector);
            await command.ExecuteNonQueryAsync(ct);
        }

        Assert.Equal(new[] { "on" },await ModesAsync(scratch.ConnectionString, "SUCCESS", ct, ServerId - 1));
    }

    [Fact]
    public async Task FailedRunOutcome_IsCommittedWhenItsDataRollsBack()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live collection log test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var source = await SourceAsync(scratch, ct);

        /* The run's own connection holds its data in an open transaction. The failure path writes its outcome on a connection of its own,
           and then the run's data rolls back. */
        await using (var run = new NpgsqlConnection(scratch.ConnectionString))
        {
            await run.OpenAsync(ct);
            await using var transaction = await run.BeginTransactionAsync(ct);
            await ExecAsync(run, "INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES (-1022310, 'run_data', 'k', 'v', now() AT TIME ZONE 'UTC')", ct);

            await WriteAsync(source, "ERROR", "the run's statement failed", ct);

            await transaction.RollbackAsync(ct);
        }

        await using var check = new NpgsqlConnection(scratch.ConnectionString);
        await check.OpenAsync(ct);
        await using var data = new NpgsqlCommand("SELECT count(*) FROM collect.collector_state WHERE server_id = -1022310", check);
        Assert.Equal(0L, (long)(await data.ExecuteScalarAsync(ct))!);
        await using var outcome = new NpgsqlCommand("SELECT status, error_message FROM collect.collection_log WHERE server_id = -1022310", check);
        await using var reader = await outcome.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        Assert.Equal("ERROR", reader.GetString(0));
        Assert.Equal("the run's statement failed", reader.GetString(1));
        Assert.False(await reader.ReadAsync(ct));
        await reader.CloseAsync();

        Assert.Equal(new[] { "on" },await ModesAsync(scratch.ConnectionString, "ERROR", ct));
    }

    [Fact]
    public async Task ADroppedConnection_LosesNoOutcomeTheWriterReturnedFrom_AndOnlyARunThatNeverWroteHasNoRow()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live collection log test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);

        var source = await SourceAsync(scratch, ct);
        await WriteAsync(source, "SUCCESS", null, ct, collector: "first_run");
        await WriteAsync(source, "ERROR", "second run failed", ct, collector: "second_run");
        await WriteAsync(source, "SUCCESS", null, ct, collector: "third_run");

        /* The service dies after the third write: its data source is disposed and every backend of the store but the checker's is ended, as a
           lost process or a dropped network leaves them. */
        await source.DisposeAsync();
        NpgsqlConnection.ClearAllPools();
        await using var check = new NpgsqlConnection(scratch.ConnectionString);
        await check.OpenAsync(ct);
        await ExecAsync(check, "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid()", ct);

        /* A fourth run that was in flight when the service died never reached its write: it has no row, and no earlier row went with it. */
        await using var command = new NpgsqlCommand("SELECT collector_name, status FROM collect.collection_log WHERE server_id = $1 ORDER BY log_id", check);
        command.Parameters.AddWithValue(ServerId);
        var rows = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(reader.GetString(0) + ":" + reader.GetString(1));
        }

        Assert.Equal(new[] { "first_run:SUCCESS", "second_run:ERROR", "third_run:SUCCESS" }, rows);
    }

    [Fact]
    public async Task RowsWritten_AreColumnForColumnTheSame_WhicheverCommitMode()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live collection log test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var source = await SourceAsync(scratch, ct);

        /* The same inputs under the asynchronous mode (SUCCESS) and the session's own (ERROR): every column but the id, the stamp, the status and
           the message is equal, so the statement changed how the row commits and nothing it stores. */
        await WriteAsync(source, "SUCCESS", null, ct);
        await WriteAsync(source, "ERROR", null, ct);

        await using var check = new NpgsqlConnection(scratch.ConnectionString);
        await check.OpenAsync(ct);
        const string projection = "SELECT (to_jsonb(c) - 'log_id' - 'collection_time' - 'status' - 'error_message')::text FROM collect.collection_log c WHERE c.server_id = $1 AND c.status = $2";
        var seen = new List<string>();
        foreach (var status in new[] { "SUCCESS", "ERROR" })
        {
            await using var command = new NpgsqlCommand(projection, check);
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(status);
            seen.Add((string)(await command.ExecuteScalarAsync(ct))!);
        }

        Assert.Equal(seen[0], seen[1]);
        Assert.Contains("\"rows_collected\": 7", seen[0], StringComparison.Ordinal);
        Assert.Contains("\"duration_ms\": 150", seen[0], StringComparison.Ordinal);
        Assert.Contains("\"read_source\": \"replica_one\"", seen[0], StringComparison.Ordinal);
        Assert.Contains("\"slowest_item\": \"db_one\"", seen[0], StringComparison.Ordinal);
    }
}
