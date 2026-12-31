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
using Lite.Tests.Helpers;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// Real-DuckDB pins for #4487's job_history fixes on Lite's side: (c) the numeric watermark
/// (<c>GetLastCollectedInstanceIdAsync</c>) is scoped to the newest batch's <c>collection_time</c> rather
/// than a plain unscoped MAX, so a returning identity epoch's lower-valued rows are not shadowed forever
/// by an old epoch's higher max; and (d) <c>WriteBatch</c>'s pre-insert natural-key dedupe drops rows a
/// batch already stored (server_id + instance_id + job_id + step_id + run_datetime) before the appender
/// runs, so a re-read of an already-stored window writes only the genuinely new half.
/// </summary>
/* The store reset takes the process-wide CollectionResetGate and the archive lock. */
[Collection("CollectionResetGate")]
public sealed class JobHistoryDedupeAndWatermarkLiteTests : IClassFixture<SharedDuckDbFixture>
{
    private readonly DuckDbInitializer _duckDb;
    private readonly Watermark _watermark;

    public JobHistoryDedupeAndWatermarkLiteTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
        _watermark = new Watermark(fixture.DuckDb);
    }

    /// <summary>Exposes the runner's protected numeric-watermark read; only <c>_duckDb</c> is exercised.</summary>
    private sealed class Watermark(DuckDbInitializer duckDb)
        : RemoteCollectorService(duckDb, serverManager: null!, scheduleManager: null!)
    {
        public Task<long?> LastInstanceIdAsync(int serverId) =>
            GetLastCollectedInstanceIdAsync(serverId, "job_history", "instance_id", CancellationToken.None);
    }

    private static CollectorContext MakeContext(DateTime collectionTime, long? numericWatermark = null) => new()
    {
        NumericWatermark = numericWatermark,
        ServerId = 1,
        ServerName = "S1",
        CollectionTime = collectionTime,
        Deltas = new RecordingCollectorDeltaCalculator(),
        Target = new CollectorTargetInfo(),
    };

    private static JobHistoryCollector.Row Row(long instanceId, DateTime runDateTime, string message) => new()
    {
        InstanceId = instanceId,
        JobId = "AAAAAAAA-1111-2222-3333-444444444444",
        JobName = "Job",
        JobEnabled = true,
        StepId = 0,
        RunStatus = 1,
        RunStatusDesc = "Succeeded",
        RunDateTime = runDateTime,
        RunDurationSeconds = 1,
        RetriesAttempted = 0,
        Message = message,
    };

    /// <summary>
    /// (c) The newest-batch scope: an old-epoch batch (ids 10,200,001..040, older collection_time), then a
    /// new-epoch batch (ids 9,545,001..030, the NEWEST collection_time) — the numeric watermark reads the
    /// new epoch's own max, not the old epoch's higher-valued max. Reproduces the identity-reseed shape
    /// #4487 fixed: a plain unscoped MAX(instance_id) would keep returning 10,200,040 forever.
    /// </summary>
    [Fact]
    public async Task GetLastCollectedInstanceIdAsync_ReturnsTheNewestBatchsMax_NotTheHighestEverStored()
    {
        var oldEpochTime = new DateTime(2026, 8, 1, 0, 0, 0, DateTimeKind.Unspecified);
        var newEpochTime = new DateTime(2026, 8, 2, 0, 0, 0, DateTimeKind.Unspecified);

        using (var connection = _duckDb.CreateConnection())
        {
            await connection.OpenAsync(TestContext.Current.CancellationToken);

            var oldBatch = new List<JobHistoryCollector.Row>();
            for (var id = 10_200_001L; id <= 10_200_040L; id++)
            {
                oldBatch.Add(Row(id, oldEpochTime, "old-epoch"));
            }

            var newBatch = new List<JobHistoryCollector.Row>();
            for (var id = 9_545_001L; id <= 9_545_030L; id++)
            {
                newBatch.Add(Row(id, newEpochTime, "new-epoch"));
            }

            RemoteCollectorService.WriteBatch(connection, JobHistoryCollector.Instance, oldBatch, serverId: 1, serverName: "S1", oldEpochTime, MakeContext(oldEpochTime));
            RemoteCollectorService.WriteBatch(connection, JobHistoryCollector.Instance, newBatch, serverId: 1, serverName: "S1", newEpochTime, MakeContext(newEpochTime));
        }

        var lastInstanceId = await _watermark.LastInstanceIdAsync(serverId: 1);

        Assert.Equal(9_545_030L, lastInstanceId);
    }

    /// <summary>
    /// (d) The pre-insert dedupe: a batch half of whose rows (by natural key) this server already stored
    /// under the SAME collection_time WriteBatch's pre-insert read is scoped to (server_id only — it reads
    /// back every already-stored row for this server, not just the newest batch) is written again — only
    /// the genuinely new half is appended, and the resulting table has zero natural-key duplicates.
    /// </summary>
    [Fact]
    public async Task WriteBatch_JobHistory_DropsTheAlreadyStoredHalf_AndLeavesZeroNaturalKeyDuplicates()
    {
        var firstRunTime = new DateTime(2026, 8, 1, 0, 0, 0, DateTimeKind.Unspecified);
        var secondRunTime = new DateTime(2026, 8, 1, 0, 5, 0, DateTimeKind.Unspecified);

        var firstBatch = new List<JobHistoryCollector.Row>
        {
            Row(1, firstRunTime, "first-A"),
            Row(2, firstRunTime, "first-B"),
        };

        /* The second read re-fetches the SAME two rows (a legitimate failback re-read) plus two genuinely
           new ones. Only the two new rows must survive into the table. */
        var secondBatch = new List<JobHistoryCollector.Row>
        {
            Row(1, firstRunTime, "first-A"),
            Row(2, firstRunTime, "first-B"),
            Row(3, firstRunTime, "second-C"),
            Row(4, firstRunTime, "second-D"),
        };

        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);

        var firstWritten = RemoteCollectorService.WriteBatch(connection, JobHistoryCollector.Instance, firstBatch, serverId: 1, serverName: "S1", firstRunTime, MakeContext(firstRunTime));
        var secondWritten = RemoteCollectorService.WriteBatch(connection, JobHistoryCollector.Instance, secondBatch, serverId: 1, serverName: "S1", secondRunTime, MakeContext(secondRunTime));

        Assert.Equal(2, firstWritten);
        Assert.Equal(2, secondWritten); /* only rows 3 and 4 actually appended */

        using var countCmd = connection.CreateCommand();
        countCmd.CommandText = "SELECT COUNT(*) FROM job_history WHERE server_id = 1";
        var total = (long)(await countCmd.ExecuteScalarAsync(TestContext.Current.CancellationToken))!;
        Assert.Equal(4, total);

        using var dupCmd = connection.CreateCommand();
        dupCmd.CommandText =
            "SELECT COUNT(*) FROM (SELECT COUNT(*) AS c FROM job_history WHERE server_id = 1 " +
            "GROUP BY instance_id, job_id, step_id, run_datetime HAVING COUNT(*) > 1)";
        var duplicateKeyCount = (long)(await dupCmd.ExecuteScalarAsync(TestContext.Current.CancellationToken))!;
        Assert.Equal(0, duplicateKeyCount);
    }

    /// <summary>What the collector reads for these ids: one run of one job per id.</summary>
    private static async Task<List<JobHistoryCollector.Row>> ReadIdsAsync(CollectorContext context, DateTime runDateTime, params long[] ids)
    {
        await using var reader = ServerRows(runDateTime, ids);
        return await JobHistoryCollector.Instance.ReadAsync(reader, context, CancellationToken.None);
    }

    private static System.Data.DataTableReader ServerRows(DateTime runDateTime, params long[] ids)
    {
        using var table = new System.Data.DataTable();
        foreach (var type in new[]
        {
            typeof(long), typeof(string), typeof(string), typeof(bool), typeof(string), typeof(int), typeof(string),
            typeof(int), typeof(string), typeof(DateTime), typeof(long), typeof(int), typeof(string),
        })
        {
            table.Columns.Add(null, type);
        }

        foreach (var id in ids)
        {
            table.Rows.Add(id, "job-a", "j1", true, null, 0, null, 1, "Succeeded", runDateTime, 1L, 0, null);
        }

        return table.CreateDataReader();
    }

    private static long? Measured(CollectorContext context, string label) =>
        context.Measurements.Where(m => m.Label == label).Select(m => (long?)m.Value).SingleOrDefault();

    /// <summary>#14316: stored rows at or below the watermark are deleted newest rows at the target, not a regression. An unstored one is.</summary>
    [Fact]
    public async Task WriteBatch_DeletedNewestRows_AreNoRegression_AndALaterUnstoredLowerIdStillIs()
    {
        const int serverId = 14316;
        var now = new DateTime(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc);
        var ran = new DateTime(2026, 7, 1, 9, 0, 0);

        async Task<(int Written, CollectorContext Context)> PassAsync(DateTime at, params long[] ids)
        {
            var context = MakeContext(at, await _watermark.LastInstanceIdAsync(serverId));
            var rows = await ReadIdsAsync(context, ran, ids);
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            return (RemoteCollectorService.WriteBatch(connection, JobHistoryCollector.Instance, rows, serverId, "S1", at, context), context);
        }

        Assert.Equal(6, (await PassAsync(now, 100, 101, 102, 103, 104, 105)).Written);

        var deleted = await PassAsync(now.AddMinutes(5), 100, 101, 102, 103);
        Assert.Equal(0, deleted.Written);
        Assert.Null(Measured(deleted.Context, JobHistoryCollector.IdentityRegressionsMeasurement));

        var restarted = await PassAsync(now.AddMinutes(10), 100, 101, 102, 103, 50);
        Assert.Equal(1, restarted.Written);
        Assert.Equal(1L, Measured(restarted.Context, JobHistoryCollector.IdentityRegressionsMeasurement));
        Assert.Equal(50L, Measured(restarted.Context, JobHistoryCollector.IdentityTargetRowMeasurement));
        Assert.Equal(50L, await _watermark.LastInstanceIdAsync(serverId));
    }

    /// <summary>One collector service on a store of its own, whose server answers the job history read with the ids a pass names.</summary>
    private sealed class ArchivedStore : IDisposable
    {
        private readonly string _root = Directory.CreateTempSubdirectory("LiteTests_").FullName;
        private readonly DuckDbInitializer _db;
        private readonly RemoteCollectorService _service;
        private readonly ServerConnection _server = new() { ServerName = "job-host", DisplayName = "job-host" };
        private readonly DateTime _ran = DateTime.UtcNow.Date.AddDays(-1);
        private long[] _ids = [];

        public ArchivedStore()
        {
            CollectionResetGate.ResetForTests();
            _db = new DuckDbInitializer(Path.Combine(_root, "test.duckdb"));
            var configDir = Directory.CreateDirectory(Path.Combine(_root, "config")).FullName;
            var servers = new ServerManager(configDir);
            servers.AddServer(_server);
            _service = new RemoteCollectorService(_db, servers, new ScheduleManager(configDir))
            {
                ServerReaderOverrideForTests = _ => ServerRows(_ran, _ids),
            };
        }

        public int ArchiveReads => _service.ArchiveViewReadsForTests;

        public Task CreateAsync() => _db.InitializeFromTemplateAsync();

        public async Task<(int Written, long? Regressions)> PassAsync(params long[] ids)
        {
            _ids = ids;
            var written = await _service.RunCollectorDefinitionAsync(JobHistoryCollector.Instance, _server, TestContext.Current.CancellationToken);
            var measurements = _service.TelemetryFor(RemoteCollectorService.GetServerId(_server)).Measurements;
            return (written, measurements
                .Where(m => m.Label == JobHistoryCollector.IdentityRegressionsMeasurement).Select(m => (long?)m.Value).SingleOrDefault());
        }

        public async Task ResetAsync()
        {
            Assert.True(await new ArchiveService(_db, Path.Combine(_root, "archive")).ArchiveAllAndResetAsync(), "the reset did not run");
            Assert.Equal(0L, await CountAsync("job_history"));
        }

        public async Task<long> CountAsync(string relation)
        {
            using var connection = _db.CreateConnection();
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            using var command = connection.CreateCommand();
            command.CommandText = $"SELECT COUNT(*) FROM {relation}";
            return (long)(await command.ExecuteScalarAsync(TestContext.Current.CancellationToken))!;
        }

        public void Dispose()
        {
            _db.Dispose();
            CollectionResetGate.ResetForTests();
            try
            {
                Directory.Delete(_root, recursive: true);
            }
            catch (IOException)
            {
                /* Best-effort cleanup */
            }
        }
    }

    /// <summary>#14332: rows the size reset moved to the archive are stored rows. A lower id that is in neither place is a regression.</summary>
    [Fact]
    public async Task ARun_AfterTheStoreReset_StoresNoArchivedRowAgain_AndStillNotesAnUnstoredLowerId()
    {
        using var store = new ArchivedStore();
        await store.CreateAsync();
        Assert.Equal(6, (await store.PassAsync(100, 101, 102, 103, 104, 105)).Written);
        await store.ResetAsync();

        Assert.Equal((0, (long?)null), await store.PassAsync(100, 101, 102, 103));
        Assert.Equal(6L, await store.CountAsync("v_job_history"));

        Assert.Equal((1, (long?)1), await store.PassAsync(100, 101, 102, 103, 50));
        Assert.Equal(7L, await store.CountAsync("v_job_history"));
    }

    /// <summary>#14332: the archive is Parquet, so only a batch with a row at or below the watermark reads its keys.</summary>
    [Fact]
    public async Task ARun_WithOnlyNewerIds_ReadsNoArchivedKeys()
    {
        using var store = new ArchivedStore();
        await store.CreateAsync();
        await store.PassAsync(100, 101);
        await store.ResetAsync();
        await store.PassAsync(102); /* fills the cached archive watermarks */

        var before = store.ArchiveReads;
        Assert.Equal(1, (await store.PassAsync(103)).Written);
        Assert.Equal(before, store.ArchiveReads);

        Assert.Equal(0, (await store.PassAsync(101)).Written);
        Assert.Equal(before + 1, store.ArchiveReads);
    }
}
