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
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #12731: a data import copies its Query Store files into the archive folder, and the archive views read them at once through their globs.
/// A get_object_usage read whose executions and references reads fall on either side of a copy takes rows from before the import in one and
/// from after it in the other, so it runs again and answers as the store stands after the import.
/// </summary>
[Collection("CollectionResetGate")] /* an archive pass that finds the process-wide archive lock taken exports nothing */
public sealed class ObjectUsageImportStraddleTests : IDisposable
{
    private const int ServerId = 12731;

    private readonly string _root = Path.Combine(Path.GetTempPath(), "pm-import-straddle-" + Guid.NewGuid().ToString("N")[..8]);
    private readonly DateTime _today = DateTime.SpecifyKind(DateTime.UtcNow.Date, DateTimeKind.Unspecified);
    private DuckDbInitializer? _store;
    private long _nextId = -1;

    public void Dispose()
    {
        _store?.Dispose();
        try { Directory.Delete(_root, recursive: true); } catch (IOException) { /* temp */ }
    }

    private static void Run(DuckDBConnection connection, string sql, params object?[] values)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        foreach (var value in values)
        {
            command.Parameters.Add(new DuckDBParameter { Value = value ?? DBNull.Value });
        }

        command.ExecuteNonQuery();
    }

    private void Snapshot(DuckDBConnection connection, DateTime at, long queryId, long executions, string module, string text)
        => Run(
            connection,
            @"INSERT INTO query_store_stats
                (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, module_name,
                 execution_count, last_execution_time, runtime_stats_interval_id, interval_start_time_utc, first_execution_time, query_text)
              VALUES ($1, $2, $3, 'S', 'Sales', $4, 1, 'Regular', $5, $6, $2, $4 * 100, $2, $2, $7)",
            _nextId--, at, ServerId, queryId, module, executions, text);

    /// <summary>Four closed days of statements and modules, the older two moved into an archive file so the views read parquet.</summary>
    private async Task<LocalDataService> OpenAsync(bool withSums, DateTime rawDay)
    {
        Directory.CreateDirectory(_root);
        _store = new DuckDbInitializer(Path.Combine(_root, "monitor.duckdb"));
        await _store.InitializeFromTemplateAsync();
        using (_store.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            for (var d = 1; d <= 4; d++)
            {
                var day = _today.AddDays(-d);
                Snapshot(c, day.AddHours(3), d, 5 + d, "Adhoc", "select 1 from dbo.Orders");
                Snapshot(c, day.AddHours(9), 10 + d, d, "dbo.OrderProc", "exec dbo.OrderProc");
                Snapshot(c, day.AddHours(20), 20 + d, 4, "Adhoc", "select 1 from dbo.Tail");
            }
        }

        /* The cutoff falls within an hour after the start of the third day back: the older two days are archived and the newer two stay hot at any hour. */
        var archive = new ArchiveService(_store, _store.ArchivePath)
        {
            TimestampForTests = _today.AddDays(-4).ToString("yyyyMMdd_HHmm", CultureInfo.InvariantCulture),
        };
        await archive.ArchiveOldDataAsync(hotDataHours: (int)Math.Floor((DateTime.UtcNow - _today.AddDays(-2)).TotalHours));

        if (withSums)
        {
            await ObjectUsageDaySums.BuildAsync(_store, logger: null, maxDays: 100, nowUtc: _today.AddHours(12), cancellationToken: TestContext.Current.CancellationToken);

            /* One day without its sums is read from its rows, which is where an imported file's rows land unseen by the plan. */
            using (_store.AcquireReadLock())
            using (var c = _store.CreateConnection())
            {
                c.Open();
                foreach (var table in new[] { "object_usage_day_catalog", "object_usage_day_statements", "object_usage_day_modules", "object_usage_day_texts" })
                {
                    Run(c, $"DELETE FROM {table} WHERE server_id = $1 AND day = CAST($2 AS DATE)", ServerId, rawDay);
                }
            }
        }

        return new LocalDataService(_store);
    }

    /// <summary>Writes one module's rows, stamped <paramref name="at"/>, as a Query Store file in a source folder's archive and leaves the store without them.</summary>
    private string StageImportedFile(DateTime at)
    {
        var source = Path.Combine(_root, "old-install");
        Directory.CreateDirectory(Path.Combine(source, "archive"));
        var file = Path.Combine(source, "archive", _today.AddDays(-1).ToString("yyyyMMdd_HHmm", CultureInfo.InvariantCulture) + "_query_store_stats.parquet").Replace("\\", "/");
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            Snapshot(c, at, 62, 3, "dbo.LandedProc", "select 1 from dbo.Landed");
            Run(c, $"COPY ({DataImportService.SelectForFlush(c, "query_store_stats")} WHERE query_id = 62) TO '{DuckDbInitializer.EscapeSqlPath(file)}' ({ParquetCompaction.ArchiveCopyOptions})");
            Run(c, "DELETE FROM query_store_stats WHERE query_id = 62");
        }

        return source;
    }

    private static string CanonNode(JsonNode? node) => node switch
    {
        null => "null",
        JsonArray a => "[" + string.Join(",", a.Select(CanonNode).OrderBy(s => s, StringComparer.Ordinal)) + "]",
        JsonObject o => "{" + string.Join(",", o.OrderBy(p => p.Key, StringComparer.Ordinal).Select(p => "\"" + p.Key + "\":" + CanonNode(p.Value))) + "}",
        _ => node.ToJsonString(),
    };

    private static string Canon<T>(T reply) => CanonNode(JsonSerializer.SerializeToNode(reply, typeof(T)));

    private async Task<(string Executions, string References)> ScannedReplyAsync(LocalDataService service, DateTime start)
    {
        var executions = await service.GetObjectExecutionsAsync(ServerId, "Sales", start, null, ObjectUsageDayPlan.None);
        var references = await service.GetObjectReferencesAsync(ServerId, "Sales", start, executions, null, null, ObjectUsageDayPlan.None);
        return (Canon(executions), Canon(references));
    }

    /// <summary>
    /// An import copies its file between the read's executions and references reads, with the imported rows inside the window and below
    /// every bound the read holds. The read runs again and its reply is the store's reply after the import, on a window that takes
    /// day sums and on one that scans every row.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AnImportCopyingItsFileBetweenTheReads_RunsTheReadAgain_AndTheReplyHoldsTheImportedRows(bool withSums)
    {
        var rawDay = _today.AddDays(-2);
        var service = await OpenAsync(withSums, rawDay);
        var start = _today.AddDays(-6).AddHours(12);
        Assert.Equal(withSums, (await service.PlanObjectUsageDaysAsync(ServerId, start)).UsesSums);
        var source = StageImportedFile(rawDay.AddHours(12));
        var before = await ScannedReplyAsync(service, start);
        var import = new DataImportService(_store!, _store!.ArchivePath);
        var fired = 0;
        var copied = 0;

        var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", start, betweenReads: () =>
        {
            if (fired++ == 0)
            {
                copied = import.CopyParquetFiles(source);
            }

            return Task.CompletedTask;
        });

        Assert.Equal(1, copied);
        var after = await ScannedReplyAsync(service, start);
        Assert.NotEqual(before.Executions, after.Executions);
        Assert.NotEqual(before.References, after.References);
        Assert.Equal(2, fired);
        Assert.Equal(after.Executions, Canon(executions));
        Assert.Equal(after.References, Canon(references));
    }

    /// <summary>Holds one import's copy at its first and last steps, so a test decides what a read sees in between.</summary>
    private sealed class HeldCopy : IDisposable
    {
        private static readonly TimeSpan Limit = TimeSpan.FromMinutes(2);
        private readonly ManualResetEventSlim _begun = new(false);
        private readonly ManualResetEventSlim _goPlace = new(false);
        private readonly ManualResetEventSlim _staged = new(false);
        private readonly ManualResetEventSlim _placed = new(false);
        private readonly ManualResetEventSlim _goEnd = new(false);

        public void Step(DataImportService.ImportCopyStep step)
        {
            if (step == DataImportService.ImportCopyStep.Begun)
            {
                _begun.Set();
                _goPlace.Wait(Limit);
            }
            else if (step == DataImportService.ImportCopyStep.Staged)
            {
                _staged.Set();
            }
            else if (step == DataImportService.ImportCopyStep.Placed)
            {
                _placed.Set();
                _goEnd.Wait(Limit);
            }
        }

        public async Task WaitUntilBegunAsync() => Assert.True(await Task.Run(() => _begun.Wait(Limit), TestContext.Current.CancellationToken), "the copy never began");

        /// <summary>
        /// Lets the copy go on from its first step and returns once its file is staged and it has either placed the file or queued for the write lock.
        /// It does not await, so the thread that calls it keeps the read lock it holds. True when the file was placed.
        /// </summary>
        public bool LetItReachThePlaceStep()
        {
            _goPlace.Set();
            Assert.True(_staged.Wait(Limit), "the copy never staged its file");
            Assert.True(SpinWait.SpinUntil(() => _placed.IsSet || DuckDbInitializer.WaitingWriteCountForTests > 0, Limit), "the copy neither placed its file nor queued for the write lock");
            return _placed.IsSet;
        }

        public void Release()
        {
            _goPlace.Set();
            _goEnd.Set();
        }

        public void Dispose()
        {
            Release();
            _begun.Dispose();
            _goPlace.Dispose();
            _staged.Dispose();
            _placed.Dispose();
            _goEnd.Dispose();
        }
    }

    /// <summary>
    /// A read whose first look comes while a copy is under way, and whose two halves read either side of the file, runs again once the copy
    /// is placed and its mark has ended. The second try answers as the store stands with the file in place and the one-transaction read does
    /// not run, on a window that takes day sums and on one that scans every row (#12743).
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ACopyUnderWayAtTheFirstLookAndTheLastCheck_RunsTheReadAgain_AndTheReplyHoldsTheImportedRows(bool withSums)
    {
        var rawDay = _today.AddDays(-2);
        var service = await OpenAsync(withSums, rawDay);
        var start = _today.AddDays(-6).AddHours(12);
        Assert.Equal(withSums, (await service.PlanObjectUsageDaysAsync(ServerId, start)).UsesSums);
        var source = StageImportedFile(rawDay.AddHours(12));
        var before = await ScannedReplyAsync(service, start);
        using var held = new HeldCopy();
        var import = new DataImportService(_store!, _store!.ArchivePath) { CopyStepForTests = held.Step };
        var copying = Task.Run(() => import.CopyParquetFiles(source), TestContext.Current.CancellationToken);
        var fired = 0;
        var plans = 0;

        try
        {
            await held.WaitUntilBegunAsync();
            var (executions, references) = await service.ReadObjectUsageStatementsAsync(
                ServerId,
                "Sales",
                start,
                afterPlan: () =>
                {
                    plans++;
                    return Task.CompletedTask;
                },
                betweenReads: async () =>
                {
                    if (fired++ == 0)
                    {
                        held.Release();
                        Assert.Equal(1, await copying);
                    }
                });

            var after = await ScannedReplyAsync(service, start);
            Assert.NotEqual(before.Executions, after.Executions);
            Assert.NotEqual(before.References, after.References);
            Assert.True(fired > 1, "the read ran once and answered while the copy was under way");
            Assert.Equal(2, plans);
            Assert.Equal(after.Executions, Canon(executions));
            Assert.Equal(after.References, Canon(references));
        }
        finally
        {
            held.Release();
            await copying;
        }
    }

    private HashSet<string> ArchiveParquetNames() =>
        Directory.GetFiles(_store!.ArchivePath, "*.parquet").Select(f => Path.GetFileName(f)).ToHashSet(StringComparer.OrdinalIgnoreCase);

    private long RowsOfTheImportedModule()
    {
        using (_store!.AcquireReadLock())
        using (var connection = _store.CreateConnection())
        {
            connection.Open();
            using var command = connection.CreateCommand();
            command.CommandText = "SELECT COUNT(*) FROM v_query_store_stats WHERE query_id = 62";
            return Convert.ToInt64(command.ExecuteScalar(), CultureInfo.InvariantCulture);
        }
    }

    /// <summary>
    /// A file is copied under a name the archive views do not read and moved into place when it is whole: the folder's parquet files and the
    /// view's rows are those of the store before the copy until the move, and the copy is marked under way from before the first generation
    /// move until after the second (#12743).
    /// </summary>
    [Fact]
    public async Task AnImportedFile_IsReadByTheArchiveViewsOnlyOnceItIsInPlace_AndTheCopyIsMarkedUnderWayUntilThen()
    {
        await OpenAsync(withSums: false, _today.AddDays(-2));
        var source = StageImportedFile(_today.AddDays(-2).AddHours(12));
        var original = ArchiveParquetNames();
        var seen = new List<(DataImportService.ImportCopyStep Step, bool SameFiles, long Rows, bool Marked)>();
        string? staged = null;
        var import = new DataImportService(_store!, _store!.ArchivePath)
        {
            CopyStepForTests = step =>
            {
                seen.Add((step, ArchiveParquetNames().SetEquals(original), RowsOfTheImportedModule(), _store!.QueryStoreRuns.ImportCopying));
                if (step == DataImportService.ImportCopyStep.Staged)
                {
                    staged = Directory.GetFiles(_store!.ArchivePath, "*" + DataImportService.StagedCopySuffix).Single();
                    Assert.True(DataImportService.IsStaging(staged), "the staged file is not marked as one an import is copying");
                }
            },
        };

        Assert.Equal(1, import.CopyParquetFiles(source));
        Assert.NotNull(staged);
        Assert.False(DataImportService.IsStaging(staged), "the staged file is still marked after the copy");

        Assert.Equal(
            new[] { DataImportService.ImportCopyStep.Begun, DataImportService.ImportCopyStep.Staged, DataImportService.ImportCopyStep.Placed },
            seen.Select(s => s.Step));
        Assert.All(seen, s => Assert.True(s.Marked));
        Assert.All(seen.Where(s => s.Step != DataImportService.ImportCopyStep.Placed), s =>
        {
            Assert.True(s.SameFiles);
            Assert.Equal(0L, s.Rows);
        });
        var placed = seen.Single(s => s.Step == DataImportService.ImportCopyStep.Placed);
        Assert.False(placed.SameFiles);
        Assert.Equal(1L, placed.Rows);
        Assert.False(_store.QueryStoreRuns.ImportCopying);
    }

    /// <summary>
    /// A copy that reaches its place step while the one-transaction read holds the store waits until that read ends, so the read answers as the
    /// store stood before the copy: its executions and references never come from two states of the archive files (#12743).
    /// </summary>
    [Fact]
    public async Task ACopyReachingItsPlaceStepWhileTheOneTransactionReadHoldsTheStore_WaitsForTheRead_AndTheReadAnswersAsTheStoreWasBeforeIt()
    {
        var rawDay = _today.AddDays(-2);
        var service = await OpenAsync(withSums: false, rawDay);
        var start = _today.AddDays(-6).AddHours(12);
        var source = StageImportedFile(rawDay.AddHours(12));
        var before = await ScannedReplyAsync(service, start);
        using var held = new HeldCopy();
        var import = new DataImportService(_store!, _store!.ArchivePath) { CopyStepForTests = held.Step };
        var copying = Task.Run(() => import.CopyParquetFiles(source), TestContext.Current.CancellationToken);
        var plans = 0;
        var placedDuringTheRead = false;

        try
        {
            await held.WaitUntilBegunAsync();

            /* The copy is under way at both split tries, so the third plan is the one-transaction read's. */
            var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", start, afterPlan: () =>
            {
                if (++plans == 3)
                {
                    placedDuringTheRead = held.LetItReachThePlaceStep();
                }

                return Task.CompletedTask;
            });

            Assert.Equal(3, plans);
            Assert.False(placedDuringTheRead, "the file was placed while the one-transaction read held the store");
            Assert.Equal(before.Executions, Canon(executions));
            Assert.Equal(before.References, Canon(references));

            held.Release();
            Assert.Equal(1, await copying);
            var after = await ScannedReplyAsync(service, start);
            Assert.NotEqual(before.Executions, after.Executions);
        }
        finally
        {
            held.Release();
            await copying;
        }
    }

    /// <summary>A copy that fails before its file is in place leaves nothing in the archive folder and no copy marked under way (#12743).</summary>
    [Fact]
    public async Task ACopyThatFailsBeforeTheFileIsInPlace_LeavesTheArchiveFolderAsItWas_AndEndsTheCopyMark()
    {
        await OpenAsync(withSums: false, _today.AddDays(-2));
        var source = StageImportedFile(_today.AddDays(-2).AddHours(12));
        var original = Directory.GetFiles(_store!.ArchivePath).Select(f => Path.GetFileName(f)).ToHashSet(StringComparer.OrdinalIgnoreCase);
        var import = new DataImportService(_store, _store.ArchivePath)
        {
            CopyStepForTests = step =>
            {
                if (step == DataImportService.ImportCopyStep.Staged)
                {
                    throw new IOException("the copy failed");
                }
            },
        };

        Assert.Equal(0, import.CopyParquetFiles(source));

        var now = Directory.GetFiles(_store.ArchivePath).Select(f => Path.GetFileName(f)).ToHashSet(StringComparer.OrdinalIgnoreCase);
        Assert.True(original.SetEquals(now), "the archive folder holds a file the failed copy left");
        Assert.False(_store.QueryStoreRuns.ImportCopying);
    }
}
