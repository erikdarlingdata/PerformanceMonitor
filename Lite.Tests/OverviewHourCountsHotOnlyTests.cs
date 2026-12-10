/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #10946: the Overview card's 1-hour blocking and deadlock counts read a table's hot rows alone when its Parquet archive holds
/// nothing in that hour, instead of opening every archive file on each 30-second refresh. The counts stay the ones the
/// <c>v_</c> views give.
///
/// <para>The first test proves the hot read by REMOVING the archive after the counts are taken: a read that touched a view
/// fails on the missing Parquet, so counts that still come back never opened it (the form
/// <see cref="OverviewNewestReadsHotFirstTests"/> uses). The second is the case that rules out "the hot table always holds the
/// hour": after the 512 MB archive-and-reset the last hour's events sit in the archive, and the counts must still find them,
/// once each when the collectors stored a copy of one again.</para>
/// </summary>
[Collection(SeparatelyMonitoredProviderCollection.Name)]
public sealed class OverviewHourCountsHotOnlyTests : IDisposable
{
    private const int BprServer = 10946001;
    private const int DmvServer = 10946002;
    private const int StraddleServer = 10946003;

    private readonly string _tempDir;
    private readonly string _dbPath;
    private readonly string _archivePath;
    private long _nextId = 1;

    public OverviewHourCountsHotOnlyTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteHourCounts_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _dbPath = Path.Combine(_tempDir, "test.duckdb");
        _archivePath = Path.Combine(_tempDir, "archive");
        Directory.CreateDirectory(_archivePath);
    }

    public void Dispose()
    {
        try
        {
            if (Directory.Exists(_tempDir))
            {
                Directory.Delete(_tempDir, recursive: true);
            }
        }
        catch
        {
            /* Best-effort cleanup */
        }
    }

    [Fact]
    public async Task ArchiveHoldingOnlyOlderEvents_HourCountsMatchTheViews_AndNeverOpenTheArchive()
    {
        var ct = TestContext.Current.CancellationToken;
        using var initializer = new DuckDbInitializer(_dbPath);
        await initializer.InitializeFromTemplateAsync();
        var now = DateTime.UtcNow;

        using (var connection = new DuckDBConnection($"Data Source={_dbPath}"))
        {
            await connection.OpenAsync(ct);

            /* The archived side: older than the hour, for every server and table the card counts. */
            var old = now.AddDays(-3);
            for (var i = 0; i < 3; i++)
            {
                await SeedBprAsync(connection, BprServer, old.AddMinutes(-i), 200 + i, "old" + i);
                await SeedDeadlockAsync(connection, BprServer, old.AddMinutes(-i), "old" + i);
            }

            for (var i = 0; i < 5; i++)
            {
                await SeedDmvAsync(connection, DmvServer, old.AddMinutes(-i), 300 + i);
            }

            await ArchiveAsync(connection, "blocked_process_reports", "deadlocks", "dmv_blocking_snapshots");

            /* The hot side: inside the hour. BprServer has XE reports, so the DMV fallback is not read for it; DmvServer
               has only DMV snapshots, so its blocking count comes from the fallback. */
            for (var i = 0; i < 4; i++)
            {
                await SeedBprAsync(connection, BprServer, now.AddMinutes(-10 - 10 * i), 100 + i, "hot" + i);
            }

            for (var i = 0; i < 3; i++)
            {
                await SeedDeadlockAsync(connection, BprServer, now.AddMinutes(-10 - 10 * i), "hot" + i);
            }

            for (var i = 0; i < 2; i++)
            {
                await SeedDmvAsync(connection, DmvServer, now.AddMinutes(-10 - 10 * i), 400 + i);
            }
        }

        await initializer.CreateArchiveViewsAsync();
        var data = new LocalDataService(initializer);

        var bpr = await data.GetServerSummaryAsync(BprServer, "bpr", registeredAtUtc: null);
        var dmv = await data.GetServerSummaryAsync(DmvServer, "dmv", registeredAtUtc: null);
        Assert.NotNull(bpr);
        Assert.NotNull(dmv);
        Assert.Equal(4, bpr!.BlockingCount);
        Assert.Equal(3, bpr.DeadlockCount);
        Assert.Equal(2, dmv!.BlockingCount);

        /* The views agree: the hour's rows are the hot ones, the archive adds nothing to it. The cutoff is a UTC instant taken in
           .NET, as the seeds and the product's own cutoff are: DuckDB's now()::TIMESTAMP follows the session time zone. */
        var hourAgo = now.AddHours(-1).ToString("yyyy-MM-dd HH:mm:ss.ffffff", System.Globalization.CultureInfo.InvariantCulture);
        Assert.Equal(4L, await ScalarAsync($"SELECT count(*) FROM v_blocked_process_reports WHERE server_id = {BprServer} AND event_time >= TIMESTAMP '{hourAgo}'"));
        Assert.Equal(3L, await ScalarAsync($"SELECT count(*) FROM v_deadlocks WHERE server_id = {BprServer} AND deadlock_time >= TIMESTAMP '{hourAgo}'"));
        Assert.Equal(2L, await ScalarAsync($"SELECT count(*) FROM v_dmv_blocking_snapshots WHERE server_id = {DmvServer} AND event_time >= TIMESTAMP '{hourAgo}'"));

        /* Take the archive away. The views still name it, so a read of one fails from here on: the precondition, asserted so
           the step below cannot pass by accident. */
        foreach (var file in Directory.GetFiles(_archivePath, "*.parquet"))
        {
            File.Delete(file);
        }

        await Assert.ThrowsAnyAsync<Exception>(() => ScalarAsync("SELECT count(*) FROM v_deadlocks"));

        var bprAgain = await data.GetServerSummaryAsync(BprServer, "bpr", registeredAtUtc: null);
        var dmvAgain = await data.GetServerSummaryAsync(DmvServer, "dmv", registeredAtUtc: null);
        Assert.Equal(4, bprAgain!.BlockingCount);
        Assert.Equal(3, bprAgain.DeadlockCount);
        Assert.Equal(2, dmvAgain!.BlockingCount);
    }

    [Fact]
    public async Task ArchiveHoldingTheLastHour_AfterAReset_StillCountsItsEvents_OnceEach()
    {
        var ct = TestContext.Current.CancellationToken;
        using var initializer = new DuckDbInitializer(_dbPath);
        await initializer.InitializeFromTemplateAsync();
        var now = DateTime.UtcNow;

        using (var connection = new DuckDBConnection($"Data Source={_dbPath}"))
        {
            await connection.OpenAsync(ct);

            /* What the reset left: three blocking waits and two deadlocks of the last hour in the archive only. */
            for (var i = 0; i < 3; i++)
            {
                await SeedBprAsync(connection, StraddleServer, now.AddMinutes(-30 + i), 500 + i, "reset" + i);
            }

            for (var i = 0; i < 2; i++)
            {
                await SeedDeadlockAsync(connection, StraddleServer, now.AddMinutes(-30 + i), "reset" + i);
            }

            await ArchiveAsync(connection, "blocked_process_reports", "deadlocks");

            /* The hot side after the collectors ran again: two newer waits and one newer deadlock, and a stored COPY of one
               archived wait and one archived deadlock (same event, new collection time and id). */
            for (var i = 0; i < 2; i++)
            {
                await SeedBprAsync(connection, StraddleServer, now.AddMinutes(-5 + i), 600 + i, "fresh" + i);
            }

            await SeedDeadlockAsync(connection, StraddleServer, now.AddMinutes(-4), "fresh0");
            await SeedBprAsync(connection, StraddleServer, now.AddMinutes(-30), 500, "reset0", collectedAt: now.AddMinutes(-1));
            await SeedDeadlockAsync(connection, StraddleServer, now.AddMinutes(-30), "reset0", collectedAt: now.AddMinutes(-1));
        }

        await initializer.CreateArchiveViewsAsync();
        var data = new LocalDataService(initializer);

        var summary = await data.GetServerSummaryAsync(StraddleServer, "straddle", registeredAtUtc: null);
        Assert.NotNull(summary);
        /* 3 archived + 2 hot waits, the stored copy counted once. 2 archived + 1 hot deadlocks, likewise. */
        Assert.Equal(5, summary!.BlockingCount);
        Assert.Equal(3, summary.DeadlockCount);
    }

    private async Task<long> ScalarAsync(string sql)
    {
        using var connection = new DuckDBConnection($"Data Source={_dbPath}");
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(TestContext.Current.CancellationToken));
    }

    /* Moves a table's rows to one Parquet file in the archive folder, the way the archive pass leaves them. */
    private async Task ArchiveAsync(DuckDBConnection connection, params string[] tables)
    {
        foreach (var table in tables)
        {
            var parquet = Path.Combine(_archivePath, $"202608_{table}.parquet").Replace("\\", "/");
            await ExecAsync(connection, $"COPY {table} TO '{parquet}' (FORMAT PARQUET)");
            await ExecAsync(connection, $"DELETE FROM {table}");
        }
    }

    private async Task SeedBprAsync(DuckDBConnection connection, int server, DateTime eventTime, int blockedSpid, string tag, DateTime? collectedAt = null) =>
        await ExecAsync(connection,
            @"INSERT INTO blocked_process_reports (blocked_report_id, collection_time, event_time, server_id, server_name, database_name, wait_time_ms, blocked_spid, blocking_spid, blocked_process_report_xml)
              VALUES ($1, $2, $3, $4, 'SRV', 'Db', 1000, $5, 50, $6)",
            _nextId++, collectedAt ?? eventTime, eventTime, server, blockedSpid, "<blocked-process-report>" + tag + "</blocked-process-report>");

    private async Task SeedDeadlockAsync(DuckDBConnection connection, int server, DateTime eventTime, string tag, DateTime? collectedAt = null) =>
        await ExecAsync(connection,
            @"INSERT INTO deadlocks (deadlock_id, collection_time, server_id, server_name, deadlock_time, deadlock_graph_xml)
              VALUES ($1, $2, $3, 'SRV', $4, $5)",
            _nextId++, collectedAt ?? eventTime, server, eventTime, "<deadlock>" + tag + "</deadlock>");

    private async Task SeedDmvAsync(DuckDBConnection connection, int server, DateTime eventTime, int blockedSpid) =>
        await ExecAsync(connection,
            @"INSERT INTO dmv_blocking_snapshots (collection_id, collection_time, event_time, server_id, server_name, database_name, monitor_loop, wait_time_ms, blocked_spid, blocking_spid)
              VALUES ($1, $2, $2, $3, 'SRV', 'Db', 1, 1000, $4, 50)",
            _nextId++, eventTime, server, blockedSpid);

    private static async Task ExecAsync(DuckDBConnection connection, string sql, params object[] args)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        foreach (var arg in args)
        {
            cmd.Parameters.Add(new DuckDBParameter { Value = arg });
        }

        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }
}
