using System;
using System.Collections.Generic;
using System.IO;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// A read through an archive view neither misses nor repeats a row while the archive changes: a write between the two locks of a size
/// reset (#13366), a table's first archive, a killed pass, and a merged input that cannot be deleted at once (#13367).
/// </summary>
[Collection("CollectionResetGate")]
public sealed class ArchiveReadsStayCompleteTests : IDisposable
{
    private readonly List<DuckDbInitializer> _initializers = [];
    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
    private readonly string _archiveDir;

    public ArchiveReadsStayCompleteTests()
    {
        _archiveDir = Path.Combine(_tempDir, "archive");
        Directory.CreateDirectory(_archiveDir);
    }

    public void Dispose()
    {
        ArchiveService.BetweenPreserveCopyAndResetForTests = null;
        foreach (var initializer in _initializers) initializer.Dispose();
        try { Directory.Delete(_tempDir, recursive: true); } catch { /* best-effort cleanup */ }
    }

    private async Task<DuckDbInitializer> OpenAsync()
    {
        var initializer = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _initializers.Add(initializer);
        await initializer.InitializeFromTemplateAsync();
        return initializer;
    }

    private static void Exec(DuckDbInitializer initializer, string sql)
    {
        using var connection = initializer.CreateConnection();
        connection.Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        cmd.ExecuteNonQuery();
    }

    private static long Scalar(DuckDbInitializer initializer, string sql)
    {
        using var connection = initializer.CreateConnection();
        connection.Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        return Convert.ToInt64(cmd.ExecuteScalar());
    }

    private static void AddLogRows(DuckDbInitializer initializer, int from, int to) => Exec(initializer, $@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, status)
SELECT i, 1, 'S1', 'wait_stats', TIMESTAMP '2026-09-01 00:00:00' + INTERVAL (i) MINUTE, 'SUCCESS' FROM range({from}, {to}) t(i)");

    private static void AddAlerts(DuckDbInitializer initializer, int from, int to) => Exec(initializer, $@"
INSERT INTO config_alert_log (alert_time, server_id, server_name, metric_name, current_value, threshold_value)
SELECT TIMESTAMP '2026-09-01 00:00:00' + INTERVAL (i) MINUTE, 1, 'S1', 'Blocking Detected', i, 10 FROM range({from}, {to}) t(i)");

    private static void AddQueryStoreRows(DuckDbInitializer initializer, int from, int to) => Exec(initializer, $@"
INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id)
SELECT i, TIMESTAMP '2026-09-01 00:00:00' + INTERVAL (i) MINUTE, 1, 'S1', 'SalesDb', i, i FROM range({from}, {to}) t(i)");

    [Theory]
    [InlineData(3)]
    [InlineData(0)]
    public async Task AnAlertRecordedOrDismissedBetweenTheLocksOfAReset_IsKept(int alertsBefore)
    {
        var initializer = await OpenAsync();
        AddAlerts(initializer, 0, alertsBefore);
        ArchiveService.BetweenPreserveCopyAndResetForTests = () =>
        {
            using var writeLock = initializer.AcquireWriteLock(TimeSpan.FromSeconds(10));
            Exec(initializer, "UPDATE config_alert_log SET dismissed = TRUE WHERE current_value = 0");
            AddAlerts(initializer, 100, 101);
            return Task.CompletedTask;
        };

        Assert.True(await new ArchiveService(initializer, _archiveDir).ArchiveAllAndResetAsync());

        Assert.Equal(alertsBefore + 1, Scalar(initializer, "SELECT COUNT(*) FROM v_config_alert_log"));
        Assert.Equal(1, Scalar(initializer, "SELECT COUNT(*) FROM v_config_alert_log WHERE current_value = 100"));
        Assert.Equal(alertsBefore > 0 ? 1 : 0, Scalar(initializer, "SELECT COUNT(*) FROM v_config_alert_log WHERE dismissed"));
    }

    /// <summary>A timed pass deletes the live row it exported before the dismissal, so the file must not hold the older copy (#13377).</summary>
    [Fact]
    public async Task AnAlertDismissedWhileATimedPassRuns_StaysDismissed()
    {
        var initializer = await OpenAsync();
        await initializer.CreateArchiveViewsAsync();
        AddAlerts(initializer, 0, 3);
        var service = new ArchiveService(initializer, _archiveDir)
        {
            ExportReadHoldForTests = (table, _, entered) =>
            {
                if (table == "config_alert_log" && !entered)
                    Exec(initializer, "UPDATE config_alert_log SET dismissed = TRUE WHERE current_value = 0");
            }
        };

        await service.ArchiveOldDataAsync(hotDataDays: 7);
        service.TimestampForTests = "20260930_0000";
        await service.ArchiveOldDataAsync(hotDataDays: 7);

        Assert.Equal(0, Scalar(initializer, "SELECT COUNT(*) FROM config_alert_log"));
        Assert.Equal(3, Scalar(initializer, "SELECT COUNT(*) FROM v_config_alert_log"));
        Assert.Equal(1, Scalar(initializer, "SELECT COUNT(*) FROM v_config_alert_log WHERE dismissed"));
    }

    /// <summary>The table is exported a second time only when a backfill slice was written after its first export.</summary>
    [Theory]
    [InlineData(true, 3)]
    [InlineData(true, 0)]
    [InlineData(false, 3)]
    public async Task ABackfillSliceWrittenBetweenTheLocksOfAReset_IsArchivedOnce(bool writeInTheGap, int rowsBefore)
    {
        var initializer = await OpenAsync();
        AddQueryStoreRows(initializer, 0, rowsBefore);
        ArchiveService.BetweenPreserveCopyAndResetForTests = () =>
        {
            using var readLock = initializer.AcquireReadLock();
            if (writeInTheGap) AddQueryStoreRows(initializer, 100, 101);
            return Task.CompletedTask;
        };
        var exportsOfTheTable = 0;
        var history = new StoreHousekeepingHistory(Path.Combine(_tempDir, "housekeeping.json"));
        var service = new ArchiveService(initializer, _archiveDir)
        {
            History = history,
            BeforeTableExportForTests = table => exportsOfTheTable += table == "query_store_stats" ? 1 : 0
        };

        Assert.True(await service.ArchiveAllAndResetAsync());

        var expected = rowsBefore + (writeInTheGap ? 1 : 0);
        var files = Path.Combine(_archiveDir, "*_query_store_stats.parquet").Replace("\\", "/");
        Assert.Equal(expected, Scalar(initializer, $"SELECT COUNT(*) FROM read_parquet('{files}')"));
        Assert.Equal(expected, Scalar(initializer, $"SELECT COUNT(DISTINCT collection_id) FROM read_parquet('{files}')"));
        Assert.Equal(0, Scalar(initializer, "SELECT COUNT(*) FROM query_store_stats"));
        Assert.Equal(writeInTheGap ? 2 : 1, exportsOfTheTable);
        Assert.Contains(history.Read(), e => e.Kind == StoreHousekeepingHistory.KindSizeReset && e.Rows == expected);
    }

    /// <summary>The alert table is archived before the collection log, so its view is read while the pass still runs.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ATablesFirstArchiveFile_IsReadBeforeThePassEnds(bool archiveHoldsOnlyPartFiles)
    {
        var initializer = await OpenAsync();
        long expected = 5;
        if (archiveHoldsOnlyPartFiles)
        {
            AddAlerts(initializer, 50, 52);
            var part = Path.Combine(_archiveDir, "202608_config_alert_log_pt001.parquet").Replace("\\", "/");
            Exec(initializer, $"COPY config_alert_log TO '{part}' (FORMAT PARQUET)");
            Exec(initializer, "DELETE FROM config_alert_log");
            expected += 2;
        }
        await initializer.CreateArchiveViewsAsync();
        AddAlerts(initializer, 0, 5);
        AddLogRows(initializer, 0, 5);

        long duringPass = -1;
        var service = new ArchiveService(initializer, _archiveDir)
        {
            AfterPromoteForTests = table =>
            {
                if (table == "collection_log") duringPass = Scalar(initializer, "SELECT COUNT(*) FROM v_config_alert_log");
            }
        };
        await service.ArchiveOldDataAsync(hotDataDays: 7);

        Assert.Equal(expected, duringPass);
        Assert.Equal(expected, Scalar(initializer, "SELECT COUNT(*) FROM v_config_alert_log"));
    }

    [Fact]
    public async Task AKilledPass_IsRepairedAtTheStart_BeforeAnyPass()
    {
        var initializer = await OpenAsync();
        AddLogRows(initializer, 0, 5);
        var killed = new ArchiveService(initializer, _archiveDir)
        {
            AfterPromoteForTests = _ => throw new ArchiveService.SimulatedKillException()
        };
        await Assert.ThrowsAsync<ArchiveService.SimulatedKillException>(() => killed.ArchiveOldDataAsync(hotDataDays: 7));

        /* The start builds the views over the promoted file while the table still holds its rows. */
        await initializer.CreateArchiveViewsAsync();
        Assert.Equal(10, Scalar(initializer, "SELECT COUNT(*) FROM v_collection_log"));

        var started = new ArchiveService(initializer, _archiveDir);
        Assert.True(started.HasUnfinishedArchiveWork);
        await started.RepairUnfinishedWorkAtStartupAsync();

        Assert.False(started.HasUnfinishedArchiveWork);
        Assert.Equal(5, Scalar(initializer, "SELECT COUNT(*) FROM v_collection_log"));
    }

    /// <summary>One input is held open for a moment, or is read-only, which refuses the delete and allows the rename.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AMergedInputThatCannotBeDeletedAtOnce_IsNotReadTwice(bool readOnly)
    {
        var initializer = await OpenAsync();
        var inputs = new[] { "20260801_0000_collection_log.parquet", "20260801_0100_collection_log.parquet" };
        for (var i = 0; i < inputs.Length; i++)
        {
            AddLogRows(initializer, i * 10, i * 10 + 10);
            Exec(initializer, $"COPY collection_log TO '{Path.Combine(_archiveDir, inputs[i]).Replace("\\", "/")}' (FORMAT PARQUET)");
            Exec(initializer, "DELETE FROM collection_log");
        }
        await initializer.CreateArchiveViewsAsync();

        var held = Path.Combine(_archiveDir, inputs[0]);
        Task? release = null;
        var service = new ArchiveService(initializer, _archiveDir)
        {
            OnCompactionTempsReadyForTests = _ =>
            {
                if (readOnly)
                {
                    File.SetAttributes(held, FileAttributes.ReadOnly);
                    return;
                }
                var handle = new FileStream(held, FileMode.Open, FileAccess.Read, FileShare.Read);
                release = Task.Run(async () =>
                {
                    await Task.Delay(250);
                    handle.Dispose();
                });
            }
        };
        service.CompactParquetFiles();
        if (release is not null) await release;

        Assert.False(File.Exists(held));
        Assert.Equal(20, Scalar(initializer, "SELECT COUNT(*) FROM v_collection_log"));
        if (!readOnly) return;

        /* The renamed file is still on record, and the next run removes it with its journal. */
        Assert.True(service.HasUnfinishedArchiveWork);
        var aside = Assert.Single(Directory.GetFiles(_archiveDir, inputs[0] + ".*"));
        File.SetAttributes(aside, FileAttributes.Normal);
        service.OnCompactionTempsReadyForTests = null;
        service.CompactParquetFiles();
        Assert.False(File.Exists(aside));
        Assert.False(service.HasUnfinishedArchiveWork);
        Assert.Equal(20, Scalar(initializer, "SELECT COUNT(*) FROM v_collection_log"));
    }
}
