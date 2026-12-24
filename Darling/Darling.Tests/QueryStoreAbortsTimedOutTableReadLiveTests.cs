/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10687: <c>get_query_store_aborts</c> over a window whose runs live in <c>query_store_interval_wide</c> only (no raw history).
/// When the table read times out, raw answers in its place with no row, and the measured-zero probe re-runs the gate and finds the table's
/// rows. The answer must not be a measured zero: the window held failed runs the read never counted. The timeout is forced, not raced:
/// another session holds an ACCESS EXCLUSIVE lock on the wide table while the read runs under a 1 s <c>lock_timeout</c>, and the lock is
/// released at the read scope's first warning (the fallback's), so the probe that follows reads the table.
/// <para>#10565: the same window under a fault after the gate, under a pending batch cleared before the probe, and on a PostgreSQL target.</para>
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Each fact works inside its own ScratchPostgres database. */
public sealed class QueryStoreAbortsTimedOutTableReadLiveTests
{
    private const int ServerId = 1;
    private const string ServerName = "srv1";
    private const int HoursBack = 72;
    private const string AsOf = "2026-01-14T06:00:00Z";

    /* The 72-hour window ending at AsOf starts at 2026-01-11 06:00. Rows are seeded an hour apart from 01-05 through 01-14 12:00. */
    private static readonly DateTime SeedStart = new(2026, 1, 5, 0, 0, 0, DateTimeKind.Unspecified);
    private const int LastSeedHour = 24 * 9 + 12;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>The server, with interval-table coverage so the gate can choose the table, and three statements with a Regular row
    /// every hour of the seed. With <paramref name="withFailures"/> statement 1 also has an Aborted row every sixth hour.</summary>
    private static async Task SeedAsync(NpgsqlConnection connection, bool withFailures, CancellationToken ct)
    {
        await ExecAsync(connection, $"INSERT INTO collect.servers (server_id, server_name, is_enabled) VALUES ({ServerId}, '{ServerName}', TRUE)", ct);
        await ExecAsync(connection,
            $"INSERT INTO collect.query_store_interval_wide_coverage (server_id, filled_since, applied_through) VALUES ({ServerId}, TIMESTAMP '2026-01-01 00:00:00', TIMESTAMP '2026-01-01 00:00:00')", ct);
        await ExecAsync(connection, $@"
INSERT INTO collect.query_store_interval_wide
(collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
 query_hash, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads, avg_logical_io_writes, avg_physical_io_reads,
 avg_rowcount, query_plan_hash, runtime_stats_interval_id, interval_start_time_utc)
SELECT ct, {ServerId}, 'db0', q, q, t.typ, ct - interval '10 minutes', ct,
       'h' || q, t.runs, 1000, 5, 5, 5, 5, 5, 'ph', q * 100000 + h, ct
FROM
(
    SELECT q, h, TIMESTAMP '{SeedStart.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture)}' + make_interval(hours => h) AS ct
    FROM generate_series(1, 3) AS q
    CROSS JOIN generate_series(0, {LastSeedHour}) AS h
) AS s
CROSS JOIN LATERAL (SELECT 'Regular' AS typ, 10 AS runs
                    UNION ALL SELECT 'Aborted', 2 WHERE {(withFailures ? "TRUE" : "FALSE")} AND s.q = 1 AND s.h % 6 = 0) AS t;", ct);
    }

    private static async Task RunLiveAsync(bool withFailures, Func<ScratchPostgres, NpgsqlDataSource, CancellationToken, Task> body)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #10687 live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await SeedAsync(connection, withFailures, ct);
        }

        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var bodySucceeded = false;
        try
        {
            await body(scratch, source, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
        }
    }

    private static async Task<JsonElement> AbortsAsync(NpgsqlDataSource source, CancellationToken ct) =>
        JsonDocument.Parse(await DarlingMcpQueryStoreAbortsTools.GetQueryStoreAborts(
            source, ServerName, HoursBack, 20, DatabaseFilter.All, AsOf, false, 400, ct)).RootElement.Clone();

    [Fact]
    public Task ATimedOutTableRead_WithNoRawHistory_IsNotAMeasuredZero() => RunLiveAsync(withFailures: true, async (scratch, source, ct) =>
    {
        /* Non-vacuous: with nothing held, the table serves the window and lists its failed runs. */
        var served = await AbortsAsync(source, ct);
        Assert.Equal("interval_table", served.GetProperty("history_source").GetString());
        Assert.Equal(1, served.GetProperty("queries").GetArrayLength());

        var timed = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Options = "-c lock_timeout=1000" };
        await using var shortTimeout = NpgsqlDataSource.Create(timed.ConnectionString);
        await using var locker = new NpgsqlConnection(scratch.ConnectionString);
        await locker.OpenAsync(ct);
        var hold = await locker.BeginTransactionAsync(ct);
        await using (var lockCommand = new NpgsqlCommand("LOCK TABLE collect.query_store_interval_wide IN ACCESS EXCLUSIVE MODE", locker, hold))
        {
            await lockCommand.ExecuteNonQueryAsync(ct);
        }

        var release = new ReleaseOnWarning(() => hold.Commit());
        JsonElement answer;
        ReadFallback? fallback;
        try
        {
            using var scope = ReadScope.Open(release);
            answer = await AbortsAsync(shortTimeout, ct);
            fallback = scope.Fallback;
        }
        finally
        {
            release.ReleaseNow();
            await hold.DisposeAsync();
        }

        /* The table path faulted under the held lock and raw answered: the case under test, not a clean raw gate. */
        Assert.True(release.Released, "the read logged no warning, so the held lock never timed it out");
        Assert.NotNull(fallback);
        var text = answer.GetRawText();
        Assert.False(answer.TryGetProperty("queries", out _), text);
        Assert.DoesNotContain("this is a measured zero", answer.GetProperty("message").GetString(), StringComparison.OrdinalIgnoreCase);
        Assert.Equal("unavailable", answer.GetProperty("status").GetString());
        AssertOnlyMeasuredHints(answer);
    });

    /// <summary>#10565: the unavailable answer carries only history_source, the one hint the faulted read measured. No floor read or coverage
    /// probe ran for it, so it gives no effective_start, window_truncated or truncation_note.</summary>
    private static void AssertOnlyMeasuredHints(JsonElement answer)
    {
        var hints = answer.GetProperty("hints");
        Assert.Equal("raw", hints.GetProperty("history_source").GetString());
        Assert.False(hints.TryGetProperty("window_truncated", out _), hints.GetRawText());
        Assert.False(hints.TryGetProperty("effective_start", out _), hints.GetRawText());
        Assert.False(hints.TryGetProperty("truncation_note", out _), hints.GetRawText());
    }

    /// <summary>#10565: a fault after the gate chose the table (the table read itself, not the gate's floor read the lock above fails), forced
    /// by the reader's held fault hook, still answers unavailable.</summary>
    [Fact]
    public Task AFaultAfterTheGateChoseTheTable_IsNotAMeasuredZero() => RunLiveAsync(withFailures: true, async (_, source, ct) =>
    {
        JsonElement answer;
        ReadFallback? fallback;
        DarlingDataReader.TestOnlyTableReadFault.Value = () => new InvalidOperationException("injected table read fault");
        try
        {
            using var scope = ReadScope.Open(null);
            answer = await AbortsAsync(source, ct);
            fallback = scope.Fallback;
        }
        finally
        {
            DarlingDataReader.TestOnlyTableReadFault.Value = null;
        }

        /* The gate chose the table and the read after it faulted: FallbackRaw, not GateFailed. */
        Assert.Equal(ReadFallback.FallbackRaw, fallback);
        var text = answer.GetRawText();
        Assert.False(answer.TryGetProperty("queries", out JsonElement _), text);
        Assert.DoesNotContain("this is a measured zero", answer.GetProperty("message").GetString(), StringComparison.OrdinalIgnoreCase);
        Assert.Equal("unavailable", answer.GetProperty("status").GetString());
        AssertOnlyMeasuredHints(answer);
    });

    /// <summary>#10565: a pending batch sends the window to raw, which holds none of it. The test clears the pending row at the tool's held
    /// hook, after the read and before the measured-zero probe (a replay landing there). The probe reads raw, the tier the read used, so the
    /// interval table's rows, failed runs among them, never make the answer a measured zero.</summary>
    [Fact]
    public Task APendingBatchClearedBeforeTheProbe_IsNotAMeasuredZero() => RunLiveAsync(withFailures: true, async (scratch, source, ct) =>
    {
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await ExecAsync(connection,
                $"INSERT INTO collect.query_store_interval_wide_pending (server_id, collection_time, database_name, recorded_at, failure) VALUES ({ServerId}, TIMESTAMP '2026-01-12 00:00:00', 'db0', TIMESTAMP '2026-01-12 00:00:00', 'held by the test')", ct);
        }

        var cleared = false;
        JsonElement answer;
        DarlingMcpQueryStoreAbortsTools.TestOnlyBeforeRowsProbe.Value = async () =>
        {
            await using var replay = new NpgsqlConnection(scratch.ConnectionString);
            await replay.OpenAsync(ct);
            await ExecAsync(replay, $"DELETE FROM collect.query_store_interval_wide_pending WHERE server_id = {ServerId}", ct);
            cleared = true;
        };
        try
        {
            answer = await AbortsAsync(source, ct);
        }
        finally
        {
            DarlingMcpQueryStoreAbortsTools.TestOnlyBeforeRowsProbe.Value = null;
        }

        var text = answer.GetRawText();
        Assert.True(cleared, "the read listed rows, so the probe never ran: " + text);
        Assert.False(answer.TryGetProperty("queries", out _), text);
        Assert.DoesNotContain("measured zero", answer.GetProperty("message").GetString(), StringComparison.OrdinalIgnoreCase);
        /* The raw probe ran and found no run, and no collector run is logged for the window (#12948): nobody watched it, and that is not an
           error from a faulted probe. */
        Assert.True(answer.GetProperty("status").GetString() == "unavailable", text);
        Assert.Equal("not_held", answer.GetProperty("hints").GetProperty("window_state").GetString());

        /* Non-vacuous: with the pending row gone, the table serves the window and lists its failed runs. */
        var served = await AbortsAsync(source, ct);
        Assert.Equal("interval_table", served.GetProperty("history_source").GetString());
        Assert.Equal(1, served.GetProperty("queries").GetArrayLength());
    });

    /// <summary>#10565: a PostgreSQL target answers not_collected even when the gate's coverage read times out. The coverage table is held under
    /// ACCESS EXCLUSIVE for the whole call and the read runs under a 1 s lock_timeout, so the gate fails by the held lock, not by a race.</summary>
    [Fact]
    public Task APostgresTarget_WithATimedOutCoverageRead_IsNotCollected() => RunLiveAsync(withFailures: true, async (scratch, _, ct) =>
    {
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await ExecAsync(connection, $"UPDATE collect.servers SET engine_kind = 'postgres' WHERE server_id = {ServerId}", ct);
        }

        var timed = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Options = "-c lock_timeout=1000" };
        await using var shortTimeout = NpgsqlDataSource.Create(timed.ConnectionString);
        await using var locker = new NpgsqlConnection(scratch.ConnectionString);
        await locker.OpenAsync(ct);
        await using var hold = await locker.BeginTransactionAsync(ct);
        await using (var lockCommand = new NpgsqlCommand("LOCK TABLE collect.query_store_interval_wide_coverage IN ACCESS EXCLUSIVE MODE", locker, hold))
        {
            await lockCommand.ExecuteNonQueryAsync(ct);
        }

        var answer = await AbortsAsync(shortTimeout, ct);
        await hold.RollbackAsync(ct);

        Assert.Equal("not_collected", answer.GetProperty("status").GetString());
    });

    /// <summary>#10565: a SQL Server target the store now records as a readable secondary with query_store_replica off (#6554), whose store
    /// still holds aborted runs in the window (collected while it was a primary), lists those rows. The check before the read decides by the
    /// engine kind only, so the readable-secondary answer is given for an empty window alone.</summary>
    [Fact]
    public Task AReadableSecondary_WithAbortedRunsStored_ListsThem() => RunLiveAsync(withFailures: true, async (scratch, source, ct) =>
    {
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await ExecAsync(connection,
                "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, product_level, engine_edition, ag_replica_role) " +
                $"VALUES (1, TIMESTAMP '2026-01-14 05:00:00', {ServerId}, '{ServerName}', 'Enterprise', '16.0.1000.6', 'RTM', 3, 'Secondary')", ct);
        }

        /* Non-vacuous: the #6554 gate calls this server a readable secondary. */
        Assert.NotNull(await DarlingRuntimePrecondition.QueryStoreReadableSecondaryStatusAsync(source, ServerId, ServerName, ct));

        var answer = await AbortsAsync(source, ct);
        var text = answer.GetRawText();
        Assert.False(answer.TryGetProperty("status", out _), text);
        Assert.Equal("interval_table", answer.GetProperty("history_source").GetString());
        var query = Assert.Single(answer.GetProperty("queries").EnumerateArray());
        Assert.True(query.GetProperty("aborted_runs").GetInt64() > 0, text);
    });

    [Fact]
    public Task AHealthyTableRead_WithNoFailedRun_IsStillAMeasuredZero() => RunLiveAsync(withFailures: false, async (_, source, ct) =>
    {
        /* A zero is measured only over a range that somebody watched (#12948). */
        var end = DateTime.SpecifyKind(DateTimeOffset.Parse(AsOf, System.Globalization.CultureInfo.InvariantCulture).UtcDateTime, DateTimeKind.Unspecified);
        await using (var seed = await source.OpenConnectionAsync(ct))
        {
            await WindowFloorLiveHarness.SeedWatchedAsync(seed, ServerName, "query_store", end.AddHours(-HoursBack), end, ct);
        }

        var answer = await AbortsAsync(source, ct);
        Assert.Equal("empty", answer.GetProperty("status").GetString());
        Assert.Contains("this is a measured zero", answer.GetProperty("message").GetString(), StringComparison.Ordinal);
        Assert.Equal("interval_table", answer.GetProperty("hints").GetProperty("history_source").GetString());
    });

    /// <summary>Runs <c>release</c> once, at the first warning the read scope logs (the table read's fallback), or at <see cref="ReleaseNow"/>.</summary>
    private sealed class ReleaseOnWarning(Action release) : ILogger
    {
        private int _released;

        internal bool Released { get; private set; }

        internal void ReleaseNow()
        {
            if (Interlocked.Exchange(ref _released, 1) == 0)
            {
                release();
            }
        }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel >= LogLevel.Warning && Volatile.Read(ref _released) == 0)
            {
                Released = true;
                ReleaseNow();
            }
        }
    }
}
