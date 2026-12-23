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
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #12935: the data-start floor looks for an older row first and reads a minimum only when there is none. These are its
/// answers over the hot table and the archive, and over archive files the direct read cannot take.
/// </summary>
[Collection(global::Lite.Tests.StoreLockRendezvousCollection.Name)]
public sealed class DataStartFloorProbeTests : IDisposable
{
    private const int ServerId = 12935;
    private const int OtherServerId = 12936;

    private static readonly DateTime End = new(2026, 9, 20, 0, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime Start = End.AddDays(-7);

    private readonly string _tempDir;
    private readonly string _archiveDir;
    private readonly DuckDbInitializer _duckDb;
    private readonly LocalDataService _service;
    private long _nextId = 1;

    public DataStartFloorProbeTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        _archiveDir = Path.Combine(_tempDir, "archive");
        Directory.CreateDirectory(_archiveDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _duckDb.InitializeFromTemplateAsync().GetAwaiter().GetResult();
        _service = new LocalDataService(_duckDb);
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try
        {
            if (Directory.Exists(_tempDir))
                Directory.Delete(_tempDir, recursive: true);
        }
        catch
        {
            /* Best-effort cleanup */
        }
    }

    private static string Ts(DateTime t) => $"TIMESTAMP '{t:yyyy-MM-dd HH:mm:ss}'";

    /* Synchronous on purpose: the database lock is thread-affine (#2463). */
    private void Execute(params string[] statements)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        connection.Open();
        foreach (var sql in statements)
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = sql;
            cmd.ExecuteNonQuery();
        }
    }

    private void Row(DateTime collected, int serverId = ServerId) => Execute(
        $@"INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
     last_execution_time, delta_execution_count, delta_worker_time, delta_elapsed_time, max_dop, query_text)
VALUES ({_nextId++}, {Ts(collected)}, {serverId}, 'TestSrv', 'Db', 'h', 'h', {Ts(collected)}, 1, 1, 1, 1, 'SELECT 1')");

    private void Run(DateTime collected) => Execute(
        $@"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES ({_nextId++}, {ServerId}, 'TestSrv', 'plan_correction', {Ts(collected)}, 1, 'SUCCESS', 0)");

    private string ArchivePath(string table, string prefix) =>
        Path.Combine(_archiveDir, $"{prefix}_{table}.parquet").Replace("\\", "/");

    /// <summary>Moves the table's hot rows that match <paramref name="where"/> into one archive file.
    /// <paramref name="columns"/> is the file's column list.</summary>
    private string Archive(string table, string prefix, string where = "true", string columns = "*")
    {
        var path = ArchivePath(table, prefix);
        Execute(
            $"COPY (SELECT {columns} FROM {table} WHERE {where}) TO '{DuckDbInitializer.EscapeSqlPath(path)}' (FORMAT PARQUET)",
            $"DELETE FROM {table} WHERE {where}");
        return path;
    }

    private Task RebuildViewsAsync() => _duckDb.CreateArchiveViewsAsync();

    private Task<DateTime?> FloorAsync(QueryWindowRelation relation = QueryWindowRelation.QueryStats) =>
        _service.GetQueryWindowFloorAsync(relation, ServerId, Start, End);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AnOlderRow_InTheHotTableOrTheArchive_AnswersTheStart(bool archived)
    {
        Row(Start.AddDays(-2));
        if (archived)
            Archive("query_stats", "20260912_000000");
        Row(Start.AddDays(1));
        await RebuildViewsAsync();

        Assert.Equal(Start, await FloorAsync());
    }

    [Fact]
    public async Task ARowExactlyAtTheStart_AnswersTheStart()
    {
        Row(Start);
        Archive("query_stats", "20260913_000000");
        Row(Start.AddDays(1));
        await RebuildViewsAsync();

        Assert.Equal(Start, await FloorAsync());
    }

    [Fact]
    public async Task NoOlderRow_AnswersTheEarlierOfTheHotAndArchivedFirstRows()
    {
        Row(Start.AddDays(2));
        Archive("query_stats", "20260915_000000");
        Row(Start.AddDays(3));
        await RebuildViewsAsync();

        Assert.Equal(Start.AddDays(2), await FloorAsync());
    }

    [Fact]
    public async Task ArchiveFilesNamedOutOfTimeOrder_StillAnswerTheEarliestRow()
    {
        Row(Start.AddDays(3));
        Archive("query_stats", "20260914_000000");
        Row(Start.AddDays(1));
        Archive("query_stats", "20260918_000000");
        await RebuildViewsAsync();

        Assert.Equal(Start.AddDays(1), await FloorAsync());
    }

    [Fact]
    public async Task AnOlderRowButNoneInTheWindow_AnswersNull()
    {
        Row(Start.AddDays(-2));
        Archive("query_stats", "20260912_000000");
        Row(End.AddDays(1));
        await RebuildViewsAsync();

        Assert.Null(await FloorAsync());
    }

    [Fact]
    public async Task AnotherServersOlderRows_DoNotCount()
    {
        Row(Start.AddDays(-2), OtherServerId);
        Archive("query_stats", "20260912_000000");
        Row(Start.AddDays(-1), OtherServerId);
        Row(Start.AddDays(2));
        await RebuildViewsAsync();

        Assert.Equal(Start.AddDays(2), await FloorAsync());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AnOlderRun_CoversAQuietWindowThatHoldsARun(bool archived)
    {
        Run(Start.AddDays(-2));
        if (archived)
            Archive("collection_log", "20260912_000000");
        Run(Start.AddDays(2));
        await RebuildViewsAsync();

        Assert.Equal(Start, await FloorAsync(QueryWindowRelation.PlanCorrection));
    }

    [Fact]
    public async Task NoOlderRowOrRun_AnswersTheFirstArchivedRun()
    {
        Run(Start.AddDays(2));
        Archive("collection_log", "20260916_000000");
        Run(Start.AddDays(3));
        await RebuildViewsAsync();

        Assert.Equal(Start.AddDays(2), await FloorAsync(QueryWindowRelation.PlanCorrection));
    }

    [Theory]
    [InlineData("20260914_000000")]
    [InlineData("20260918_000000")]
    public async Task AnArchiveFileWithoutAProbedColumn_GivesTheViewsAnswer(string prefixOfTheOldShape)
    {
        /* The old-shape file has no collection_time, whether the direct read meets it first or second. */
        Row(Start.AddDays(-2));
        Archive("query_stats", prefixOfTheOldShape, columns: "* EXCLUDE (collection_time)");
        Row(Start.AddDays(2));
        Archive("query_stats", "20260916_000000");
        await RebuildViewsAsync();

        Assert.Equal(Start.AddDays(2), await FloorAsync());
    }

    [Fact]
    public async Task AnArchiveFileThatCannotBeRead_IsLeftOut()
    {
        Row(Start.AddDays(2));
        Archive("query_stats", "20260915_000000");
        File.WriteAllText(ArchivePath("query_stats", "20260917_000000"), "not a parquet file");
        await RebuildViewsAsync();

        Assert.Equal(Start.AddDays(2), await FloorAsync());
    }

    [Fact]
    public async Task AFileTheViewLeavesOut_DoesNotCount_WhenItCanBeReadAgain()
    {
        Row(Start.AddDays(-2));
        var older = Archive("query_stats", "20260912_000000");
        var good = File.ReadAllBytes(older);
        File.WriteAllText(older, "not a parquet file");
        Row(Start.AddDays(2));
        Archive("query_stats", "20260915_000000");
        await RebuildViewsAsync();
        File.WriteAllBytes(older, good);

        /* The pages read the view, which leaves the older row out until the next rebuild. */
        Assert.Equal(Start.AddDays(2), await FloorAsync());

        await RebuildViewsAsync();
        Assert.Equal(Start, await FloorAsync());
    }

    [Fact]
    public async Task TheFirstArchiveFile_CountsOnceTheViewReadsIt()
    {
        await RebuildViewsAsync();
        Row(Start.AddDays(-2));
        Archive("query_stats", "20260912_000000");
        Row(Start.AddDays(2));

        /* The view has no archive part until the rebuild, so the pages do not show the older row. */
        Assert.Equal(Start.AddDays(2), await FloorAsync());

        await RebuildViewsAsync();
        Assert.Equal(Start, await FloorAsync());
    }

    [Fact]
    public async Task AWindowThatHoldsNothing_ReadsNoArchive()
    {
        /* The archive ends before the window. */
        Row(Start.AddDays(-2), OtherServerId);
        Archive("query_stats", "20260912_000000");
        await RebuildViewsAsync();
        Assert.Null(await FloorAsync());

        var commands = 0;
        _service.CommandCreated = () => commands++;
        Assert.Null(await FloorAsync());

        /* The hot table alone: an older row, then a row in the window. */
        Assert.Equal(2, commands);
    }

    [Fact]
    public async Task ACancelledScope_EndsTheProbe_AtTheArchiveRead()
    {
        Row(Start.AddDays(-2));
        Archive("query_stats", "20260912_000000");
        Row(Start.AddDays(1));
        await RebuildViewsAsync();

        /* The first probe also reads the archive's span, which later ones have cached. */
        Assert.Equal(Start, await FloorAsync());
        var commands = 0;
        _service.CommandCreated = () => commands++;
        Assert.Equal(Start, await FloorAsync());
        var archiveRead = commands;

        /* The last command of the probe is the archive read. The pass is superseded as it starts, and the view is not read after it. */
        using var pass = new CancellationTokenSource();
        commands = 0;
        _service.CommandCreated = () =>
        {
            if (++commands == archiveRead)
            {
                pass.Cancel();
            }
        };

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Task.Run(async () =>
        {
            ReadScope.Enter(pass.Token);
            await FloorAsync();
        }, TestContext.Current.CancellationToken));
        Assert.Equal(archiveRead, commands);
    }

    [Fact]
    public async Task AnOlderArchivedRow_IsFoundWithoutReadingTheOtherArchiveFiles()
    {
        Row(Start.AddDays(-3));
        Archive("query_stats", "20260911_000000");
        Row(Start.AddDays(-2));
        var second = Archive("query_stats", "20260912_000000");
        Row(Start.AddDays(2));
        await RebuildViewsAsync();

        /* Caches the archive's span for this generation. One thread, so a LIMIT 1 read opens the files one at a time. */
        Assert.Equal(Start, await FloorAsync());
        Execute("SET threads = 1");

        /* A read over the view, or over every footer, opens this file and throws. */
        File.WriteAllText(second, "not a parquet file");

        Assert.Equal(Start, await FloorAsync());
    }
}
