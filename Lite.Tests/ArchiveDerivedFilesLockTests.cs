/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #9994 part 2: the derived newest-row files are built after the archive pass has released its lock. The first pass after an
/// upgrade reads every Query Store archive file on one thread, and while it held <c>s_archiveLock</c> and <c>IsArchiving</c> the
/// size reset skipped and the maintenance loop waited. The build is held at its pre-move hook while the test reads the flag.
/// </summary>
[Collection("CollectionResetGate")]
public sealed class ArchiveDerivedFilesLockTests : IDisposable
{
    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
    private readonly string _archiveDir;
    private readonly DuckDbInitializer _duckDb;

    public ArchiveDerivedFilesLockTests()
    {
        Directory.CreateDirectory(_tempDir);
        _archiveDir = Path.Combine(_tempDir, "archive");
        Directory.CreateDirectory(_archiveDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
    }

    public void Dispose()
    {
        _duckDb.Dispose();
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

    private void WriteQueryStoreSource()
    {
        var path = Path.Combine(_archiveDir, "202610_query_store_stats.parquet").Replace("\\", "/");
        using var connection = new DuckDBConnection("DataSource=:memory:");
        connection.Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText =
            "CREATE TABLE s (server_id INTEGER, database_name VARCHAR, query_id BIGINT, plan_id BIGINT, replica_role VARCHAR, " +
            "runtime_stats_interval_id BIGINT, first_execution_time TIMESTAMP, execution_type_desc VARCHAR, collection_time TIMESTAMP, " +
            "execution_count BIGINT, collection_id BIGINT, query_plan_hash VARCHAR, avg_cpu_time_us BIGINT, avg_duration_us BIGINT, " +
            "avg_rowcount BIGINT, last_execution_time TIMESTAMP, is_forced_plan BOOLEAN, force_failure_count BIGINT); " +
            "INSERT INTO s VALUES (1, 'db1', 1, 1, NULL, 10, TIMESTAMP '2026-10-01 00:00:00', 'Regular', TIMESTAMP '2026-10-01 10:00:00', " +
            "5, 1, 'h1', 100, 5, 6, TIMESTAMP '2026-10-01 09:50:00', false, 0); " +
            $"COPY s TO '{path}' (FORMAT PARQUET)";
        cmd.ExecuteNonQuery();
    }

    /// <summary>
    /// The archive pass reaches the derived-file build only after it released the archive lock, so a size reset or the next pass is
    /// not held out by a build, and the build still runs and leaves its file.
    /// </summary>
    [Fact]
    public async Task TheArchivePass_BuildsDerivedFiles_AfterItReleasesTheArchiveLock()
    {
        await _duckDb.InitializeFromTemplateAsync();
        WriteQueryStoreSource();
        using var release = new ManualResetEventSlim();
        var inBuild = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var service = new ArchiveService(_duckDb, _archiveDir)
        {
            BeforeDerivedFileMoveForTests = _ =>
            {
                inBuild.TrySetResult();
                release.Wait(TimeSpan.FromSeconds(30));
            },
        };

        var pass = Task.Run(() => service.ArchiveOldDataAsync(hotDataDays: 7), TestContext.Current.CancellationToken);
        bool archivingDuringBuild;
        try
        {
            await inBuild.Task.WaitAsync(TimeSpan.FromSeconds(60), TestContext.Current.CancellationToken);
            archivingDuringBuild = ArchiveService.IsArchiving;
        }
        finally
        {
            release.Set();
        }

        await pass.WaitAsync(TimeSpan.FromSeconds(60), TestContext.Current.CancellationToken);

        Assert.False(archivingDuringBuild, "the archive lock must be free while a derived file builds");
        Assert.Single(Directory.GetFiles(QueryStoreDerivedFiles.FolderFor(_archiveDir)));
    }
}
