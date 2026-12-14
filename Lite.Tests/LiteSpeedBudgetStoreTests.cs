/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11715: the seeded 7-day store (<see cref="LiteSpeedBudgetStore"/>) at a small scale. One store is seeded for the class. The tests read
/// it back the way Lite does: the hot tables for the newest hour, and the <c>v_</c> views, which are the table plus the archive files,
/// for the oldest day.
/// </summary>
public sealed class LiteSpeedBudgetStoreTests : IClassFixture<LiteSpeedBudgetStoreTests.SeedFixture>
{
    private readonly SeedFixture _fixture;

    public LiteSpeedBudgetStoreTests(SeedFixture fixture) => _fixture = fixture;

    public sealed class SeedFixture : IAsyncLifetime
    {
        internal string Root { get; } = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);

        internal LiteSpeedBudgetStore.Seeded Seeded { get; private set; } = null!;

        public async ValueTask InitializeAsync() =>
            Seeded = await LiteSpeedBudgetStore.SeedAsync(Root, DateTime.UtcNow, 0.02, TestContext.Current.CancellationToken);

        public ValueTask DisposeAsync()
        {
            try
            {
                if (Directory.Exists(Root)) Directory.Delete(Root, recursive: true);
            }
            catch
            {
                /* Best-effort cleanup */
            }

            return ValueTask.CompletedTask;
        }
    }

    private static string Ts(DateTime t) => "TIMESTAMP '" + t.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) + "'";

    /// <summary>Opens the seeded store the way a test opens one and runs <paramref name="read"/> over a connection under the read lock.</summary>
    private T Read<T>(Func<DuckDBConnection, T> read)
    {
        using var duckDb = new DuckDbInitializer(_fixture.Seeded.StorePath);
        duckDb.InitializeAsync().GetAwaiter().GetResult();
        /* Synchronous on purpose: the database lock is thread-affine (#2463). */
        using var readLock = duckDb.AcquireReadLock();
        using var connection = duckDb.CreateConnection();
        connection.Open();
        return read(connection);
    }

    private static long Count(DuckDBConnection connection, string sql)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        return Convert.ToInt64(cmd.ExecuteScalar(), CultureInfo.InvariantCulture);
    }

    [Fact]
    public void EveryCollectorTableHasRowsInTheNewestHour()
    {
        var seeded = _fixture.Seeded;
        Assert.Equal(PerformanceMonitor.Common.ServerIdHelper.GetDeterministicHashCode(seeded.StorageName), seeded.ServerId);

        var empty = Read(connection => ArchiveService.ArchivableTables
            .Where(t => Count(connection,
                $"SELECT count(*) FROM {t.Table} WHERE {t.TimeColumn} > {Ts(seeded.WindowEndUtc.AddHours(-1))} AND {t.TimeColumn} <= {Ts(seeded.WindowEndUtc)}" +
                $" AND {(t.Table == "collection_log" ? "server_id" : "server_id")} = {seeded.ServerId}") == 0)
            .Select(t => t.Table)
            .ToList());

        Assert.Empty(empty);
        Assert.True(seeded.RowsByTable.Count >= ArchiveService.ArchivableTables.Length);
    }

    [Fact]
    public void TheOldestDayIsReadBackThroughTheArchiveFiles()
    {
        var seeded = _fixture.Seeded;
        var firstDayEnd = seeded.WindowStartUtc.AddDays(1);
        Assert.True(seeded.ArchiveFileCount >= ArchiveService.ArchivableTables.Length);

        var problems = Read(connection =>
        {
            var found = new List<string>();
            foreach (var (table, timeColumn) in ArchiveService.ArchivableTables)
            {
                var hot = Count(connection, $"SELECT count(*) FROM {table} WHERE {timeColumn} <= {Ts(firstDayEnd)}");
                var viaView = Count(connection, $"SELECT count(*) FROM v_{table} WHERE {timeColumn} <= {Ts(firstDayEnd)}");
                var all = Count(connection, $"SELECT count(*) FROM v_{table}");
                if (hot != 0) found.Add($"{table}: {hot} rows of the oldest day are still in the hot table");
                if (viaView == 0) found.Add($"{table}: the oldest day is not in the view");
                if (all != seeded.RowsByTable[table]) found.Add($"{table}: the view holds {all} rows, {seeded.RowsByTable[table]} were seeded");
            }

            return found;
        });

        Assert.Empty(problems);
    }
}
