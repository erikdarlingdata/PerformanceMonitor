/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using Microsoft.Extensions.Logging;
using PerformanceMonitorLite.Database;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #12954: DuckDB fails the second of two overlapping rebuilds of one archive view, and the loser's fallback is a view with no
/// archive part. Rebuilds therefore run one after the other. Each wait ends at <see cref="HangGuard"/>, so a failure cannot hang.
/// </summary>
[Collection(global::Lite.Tests.StoreLockRendezvousCollection.Name)]
public sealed class ArchiveViewConcurrentRebuildTests : IDisposable
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(60);

    private readonly string _dir = Directory.CreateTempSubdirectory("pm-lite-view-rebuilds-").FullName;
    private readonly CancellationTokenSource _guard = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
    private readonly string _dbPath;

    public ArchiveViewConcurrentRebuildTests()
    {
        _guard.CancelAfter(HangGuard);
        _dbPath = Path.Combine(_dir, "pm.duckdb");
        Directory.CreateDirectory(Path.Combine(_dir, "archive"));
    }

    public void Dispose()
    {
        _guard.Dispose();
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    [Fact]
    public async Task TwoRebuildsAtOnce_KeepTheArchivedRows()
    {
        var token = _guard.Token;
        using var held = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        using var committed = new ManualResetEventSlim();

        /* Reached only when the second rebuild meets the first: its view failed and the fallback comes next. The first commits before
           the fallback runs, which is the order that loses the archive part. */
        var logger = new FailureHook(() =>
        {
            if (!held.IsSet || committed.IsSet) return;
            release.Set();
            committed.Wait(token);
        });

        using var initializer = new DuckDbInitializer(_dbPath, logger);
        await initializer.InitializeAsync();
        await ArchiveOneWaitStatsRowAsync(token);

        /* The first rebuild replaces v_wait_stats in a transaction and is held, uncommitted, before the next view. */
        DuckDBConnection? first = null;
        var open = false;
        initializer.BeforeArchiveViewForTests = (connection, table) =>
        {
            first ??= connection;
            if (!ReferenceEquals(first, connection)) return;

            if (open)
            {
                open = false;
                held.Set();
                release.Wait(token);
                Execute(connection, "COMMIT");
                committed.Set();
            }
            else if (table == "wait_stats")
            {
                Execute(connection, "BEGIN TRANSACTION");
                open = true;
            }
        };

        var firstRebuild = Task.Run(() => initializer.CreateArchiveViewsAsync(), token);
        Task secondRebuild;
        try
        {
            held.Wait(token);

            /* Called on this thread: it returns once the rebuild waits its turn, or has run to its end. */
            secondRebuild = initializer.CreateArchiveViewsAsync();
        }
        finally
        {
            release.Set();
        }

        await firstRebuild.WaitAsync(token);
        await secondRebuild.WaitAsync(token);

        Assert.Equal(1L, await CountAsync("v_wait_stats", token));
    }

    [Fact]
    public async Task ARebuildThatThrows_LetsTheNextOneRun()
    {
        using var initializer = new DuckDbInitializer(_dbPath);
        await initializer.InitializeFromTemplateAsync();
        await ArchiveOneWaitStatsRowAsync(_guard.Token);

        initializer.OnArchiveViewRebuildForTests = () => throw new InvalidOperationException("rebuild failed");
        await Assert.ThrowsAsync<InvalidOperationException>(() => initializer.CreateArchiveViewsAsync());

        initializer.OnArchiveViewRebuildForTests = null;
        await initializer.CreateArchiveViewsAsync().WaitAsync(_guard.Token);

        Assert.Equal(1L, await CountAsync("v_wait_stats", _guard.Token));
    }

    /* #12967: the first build fails and every file can be read right after it. */
    [Fact]
    public async Task ABuildThatFailsOnce_KeepsTheArchivedRows()
    {
        using var initializer = new DuckDbInitializer(_dbPath);
        await initializer.InitializeFromTemplateAsync();
        await ArchiveOneWaitStatsRowAsync(_guard.Token);

        FailWaitStatsBuild(initializer, 1);
        await initializer.CreateArchiveViewsAsync();

        Assert.Equal(1L, await CountAsync("v_wait_stats", _guard.Token));
    }

    /* #12967: with a damaged file beside the good one, the second build is the one over the readable files. */
    [Fact]
    public async Task ABuildOverTheReadableFilesThatFailsOnce_KeepsTheirRows()
    {
        using var initializer = new DuckDbInitializer(_dbPath);
        await initializer.InitializeFromTemplateAsync();
        await ArchiveOneWaitStatsRowAsync(_guard.Token);
        await File.WriteAllTextAsync(Path.Combine(_dir, "archive", "20260902_0000_wait_stats.parquet"), "not parquet", _guard.Token);

        FailWaitStatsBuild(initializer, 2);
        await initializer.CreateArchiveViewsAsync();

        Assert.Equal(1L, await CountAsync("v_wait_stats", _guard.Token));
    }

    /* #12967: the file can be read, but lacks columns the view names, so the second try fails too. */
    [Fact]
    public async Task AnArchiveFileThatDoesNotFitTheView_EndsAtTheTableOnlyView()
    {
        var failures = 0;
        using var initializer = new DuckDbInitializer(_dbPath, new FailureHook(() => failures++));
        await initializer.InitializeAsync();
        using (var connection = new DuckDBConnection($"Data Source={_dbPath}"))
        {
            await connection.OpenAsync(_guard.Token);
            var file = Path.Combine(_dir, "archive", "20260901_0000_config_alert_log.parquet").Replace("\\", "/");
            Execute(connection, $"COPY (SELECT 1 AS server_id) TO '{DuckDbInitializer.EscapeSqlPath(file)}' (FORMAT PARQUET)");
            Execute(connection, "DROP VIEW v_config_alert_log");
        }

        failures = 0;
        await initializer.CreateArchiveViewsAsync();

        Assert.Equal(0L, await CountAsync("v_config_alert_log", _guard.Token));
        Assert.Equal(1, failures);
    }

    /* Fails one try to build v_wait_stats: the first, the second and so on. */
    private static void FailWaitStatsBuild(DuckDbInitializer initializer, int failOn)
    {
        var tries = 0;
        initializer.BeforeArchiveViewForTests = (_, table) =>
        {
            if (table == "wait_stats" && ++tries == failOn) throw new IOException("the file is in use");
        };
    }

    /* One row that exists only in the archive. */
    private async Task ArchiveOneWaitStatsRowAsync(CancellationToken token)
    {
        using var connection = new DuckDBConnection($"Data Source={_dbPath}");
        await connection.OpenAsync(token);
        var file = Path.Combine(_dir, "archive", "20260901_0000_wait_stats.parquet").Replace("\\", "/");
        Execute(connection, @"INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type)
VALUES (1, TIMESTAMP '2026-09-01 00:00:00', 1, 'S1', 'SOS_SCHEDULER_YIELD')");
        Execute(connection, $"COPY wait_stats TO '{DuckDbInitializer.EscapeSqlPath(file)}' (FORMAT PARQUET)");
        Execute(connection, "DELETE FROM wait_stats");
    }

    private async Task<long> CountAsync(string relation, CancellationToken token)
    {
        using var connection = new DuckDBConnection($"Data Source={_dbPath}");
        await connection.OpenAsync(token);
        using var command = connection.CreateCommand();
        command.CommandText = $"SELECT COUNT(*) FROM {relation}";
        return Convert.ToInt64(await command.ExecuteScalarAsync(token), System.Globalization.CultureInfo.InvariantCulture);
    }

    private static void Execute(DuckDBConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    /* Runs the hook for each entry that carries an exception, on the thread that logs it. */
    private sealed class FailureHook(Action onFailure) : ILogger<DuckDbInitializer>
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (exception is not null) onFailure();
        }
    }
}
