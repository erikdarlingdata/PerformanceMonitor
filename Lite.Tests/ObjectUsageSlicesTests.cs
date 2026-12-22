/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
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
/// #12739: the executions and references reads of <c>get_object_usage</c> read a large window in slices of days, each slice its own
/// read-lock hold. These tests seed twelve days with statements that span every slice, hold the sliced reply to the one-statement reply, and
/// drive a polling writer and a rebuilt day through the slice seam.
/// </summary>
[Collection("CollectionResetGate")] /* #12556: an archive pass that finds the process-wide archive lock taken exports nothing */
public sealed class ObjectUsageSlicesTests : IDisposable
{
    private const int ServerId = 4260;
    private const int SeededDays = 12;

    private readonly string _root = Path.Combine(Path.GetTempPath(), "pm-slices-" + Guid.NewGuid().ToString("N")[..8]);
    private readonly DateTime _today = DateTime.SpecifyKind(DateTime.UtcNow.Date, DateTimeKind.Unspecified);
    private DuckDbInitializer? _store;
    private long _nextId = -1;

    public void Dispose()
    {
        _store?.Dispose();
        try { Directory.Delete(_root, recursive: true); } catch (IOException) { /* temp */ }
    }

    private DateTime WindowStart => _today.AddDays(-SeededDays - 1);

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

    private void Snapshot(
        DuckDBConnection connection, DateTime at, DateTime intervalStart, string database, long? queryId, long intervalId, long executions,
        string module, string? text, bool viaDimension, DateTime? firstExecution = null)
    {
        if (viaDimension && text is not null)
        {
            Run(connection, "INSERT INTO query_text_dim (digest, query_text) SELECT unhex(sha256($1)), $1 WHERE NOT EXISTS (SELECT 1 FROM query_text_dim WHERE digest = unhex(sha256($1)))", text);
        }

        Run(
            connection,
            @"INSERT INTO query_store_stats
                (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, module_name,
                 execution_count, last_execution_time, runtime_stats_interval_id, interval_start_time_utc, first_execution_time, query_text, query_text_digest)
              SELECT $1, $2, $3, 'S', CAST($4 AS VARCHAR), CAST($5 AS BIGINT), 1, 'Regular', $6, CAST($7 AS BIGINT), $2, CAST($8 AS BIGINT), $9, COALESCE(CAST($12 AS TIMESTAMP), $9),
                     CASE WHEN $11 THEN NULL ELSE CAST($10 AS VARCHAR) END,
                     CASE WHEN $11 AND $10 IS NOT NULL THEN unhex(sha256($10)) END",
            _nextId--, at, ServerId, database, queryId, module, executions, intervalId, intervalStart, text, viaDimension, firstExecution);
    }

    /// <summary>
    /// Twelve closed days. The database's own statements repeat on every day, one of them with no text. Another database's statements
    /// mention it on every day (10), on one day only with a text that does not mention it on another day and no text on the rest (12), or
    /// never and with no text (13). One interval of the other database has a snapshot on day 7 and one on day 6.
    /// </summary>
    private void SeedDays(DuckDBConnection c)
    {
        for (var d = 1; d <= SeededDays; d++)
        {
            var day = _today.AddDays(-d);
            var id = d * 100L;
            Snapshot(c, day.AddHours(3).AddMinutes(10), day.AddHours(3), "Sales", 1, id + 3, 5 + d, "Adhoc", "select 1 from dbo.Orders", viaDimension: d % 2 == 0);
            Snapshot(c, day.AddHours(3).AddMinutes(40), day.AddHours(3), "Sales", 1, id + 3, 9 + d, "Adhoc", "select 1 from dbo.Orders", viaDimension: d % 2 == 0);
            Snapshot(c, day.AddHours(9).AddMinutes(2), day.AddHours(9), "Sales", 2, id + 9, d, "dbo.OrderProc", "exec dbo.OrderProc", viaDimension: false);
            Snapshot(c, day.AddHours(21).AddMinutes(2), day.AddHours(21), "Sales", 3, id + 21, 6, "Adhoc", null, viaDimension: false);
            Snapshot(c, day.AddHours(21).AddMinutes(3), day.AddHours(21), "Sales", null, id + 21, 2, "Adhoc", null, viaDimension: false);
            Snapshot(c, day.AddHours(5).AddMinutes(5), day.AddHours(5), "Other", 10, id + 5, 11 + d, "Adhoc", "select 1 from Sales.dbo.OrdersView", viaDimension: d % 2 == 1);
            Snapshot(c, day.AddHours(6).AddMinutes(5), day.AddHours(6), "Other", 12, id + 6, 3, "Adhoc", d == 2 ? "select 1 from Sales.dbo.Calendar" : d == 7 ? "select 2" : null, viaDimension: false);
            Snapshot(c, day.AddHours(7).AddMinutes(5), day.AddHours(7), "Other", 13, id + 7, 4, "Adhoc", null, viaDimension: false);
            Snapshot(c, day.AddHours(8).AddMinutes(5), day.AddHours(8), "Other", 11, id + 8, 2, "Adhoc", "select 1 from dbo.Nothing", viaDimension: true);
            if (d == 7)
            {
                var first = day.AddHours(23);
                Snapshot(c, day.AddHours(23).AddMinutes(50), first, "Other", 4, 777, 20, "dbo.StraddleProc", "exec dbo.StraddleProc", viaDimension: false, firstExecution: first);
                Snapshot(c, _today.AddDays(-6).AddMinutes(20), _today.AddDays(-6), "Other", 4, 777, 31, "dbo.StraddleProc", "exec dbo.StraddleProc", viaDimension: false, firstExecution: first);
            }
        }
    }

    /// <summary>Seeds, archives the older days into a parquet file, builds the sums, and opens the read service with one-day slices.</summary>
    private async Task<LocalDataService> OpenAsync()
    {
        Directory.CreateDirectory(_root);
        _store = new DuckDbInitializer(Path.Combine(_root, "monitor.duckdb"));
        await _store.InitializeFromTemplateAsync();
        using (_store.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            SeedDays(c);
        }

        var archive = new ArchiveService(_store, _store.ArchivePath)
        {
            TimestampForTests = DateTime.UtcNow.AddDays(-4).ToString("yyyyMMdd_HHmm", CultureInfo.InvariantCulture),
        };
        await archive.ArchiveOldDataAsync(hotDataHours: 4 * 24);
        await ObjectUsageDaySums.BuildAsync(_store, logger: null, maxDays: 100, nowUtc: _today.AddHours(12), cancellationToken: TestContext.Current.CancellationToken);
        return new LocalDataService(_store) { ObjectUsageSliceRows = 1 };
    }

    private static string CanonNode(JsonNode? node) => node switch
    {
        null => "null",
        JsonArray a => "[" + string.Join(",", a.Select(CanonNode).OrderBy(s => s, StringComparer.Ordinal)) + "]",
        JsonObject o => "{" + string.Join(",", o.OrderBy(p => p.Key, StringComparer.Ordinal).Select(p => "\"" + p.Key + "\":" + CanonNode(p.Value))) + "}",
        _ => node.ToJsonString(),
    };

    private static string Canon<T>(T reply) => CanonNode(JsonSerializer.SerializeToNode(reply, typeof(T)));

    /// <summary>The reply of the one-statement reads over every row of the window: the answer a sliced read has to give.</summary>
    private async Task<(string Executions, string References)> ScannedReplyAsync(LocalDataService service, string database)
    {
        var executions = await service.GetObjectExecutionsAsync(ServerId, database, WindowStart, null, ObjectUsageDayPlan.None);
        var references = await service.GetObjectReferencesAsync(ServerId, database, WindowStart, executions, null, null, ObjectUsageDayPlan.None);
        return (Canon(executions), Canon(references));
    }

    /// <summary>What a build that catalogs a day unusable does: the day's sums go, and the day is read from its rows.</summary>
    private void MakeDayUnusable(DateTime day)
    {
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            foreach (var table in new[] { "object_usage_day_statements", "object_usage_day_modules", "object_usage_day_texts" })
            {
                Run(c, $"DELETE FROM {table} WHERE server_id = $1 AND day = CAST($2 AS DATE)", ServerId, day);
            }

            Run(c, "UPDATE object_usage_day_catalog SET usable = false WHERE server_id = $1 AND day = CAST($2 AS DATE)", ServerId, day);
        }
    }

    private void ClearDay(DateTime day)
    {
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            foreach (var table in new[] { "object_usage_day_catalog", "object_usage_day_statements", "object_usage_day_modules", "object_usage_day_texts" })
            {
                Run(c, $"DELETE FROM {table} WHERE server_id = $1 AND day = CAST($2 AS DATE)", ServerId, day);
            }
        }
    }

    /// <summary>
    /// A poll clock that never times out: a writer asks again when a yield raises its wake, or at once when the yield is already counted.
    /// <paramref name="asked"/> shows the writer queued after a failed ask, and <paramref name="onYield"/> runs once, before the writer's
    /// next ask, so that ask finds the lock free.
    /// </summary>
    private sealed class WakeOnlyPollClock(Func<bool> yielded, Action onYield, Task stop, Action asked) : IWritePollClock
    {
        private bool _released;

        public long NowTicks() => 0;

        public void WaitForWakeOrTime(Task wake, TimeSpan duration)
        {
            asked();
            if (_released || !yielded())
            {
                Task.WaitAny(new[] { wake, stop }, TimeSpan.FromSeconds(30));
            }

            if (!_released && yielded())
            {
                _released = true;
                onYield();
            }
        }
    }

    /// <summary>Another reader's hold and a writer on a thread of its own: the hold fails the writer's first ask, so the writer is polling.</summary>
    private sealed class PollingWriterRig(DuckDbInitializer store)
    {
        private static readonly TimeSpan Hang = TimeSpan.FromSeconds(30);
        private readonly ManualResetEventSlim _writerAsked = new(false);
        private readonly ManualResetEventSlim _otherHeld = new(false);
        private readonly ManualResetEventSlim _otherRelease = new(false);
        private readonly ManualResetEventSlim _writerHeld = new(false);
        private readonly TaskCompletionSource _stop = new();
        private Thread? _otherReader;
        private Thread? _writer;

        internal Exception? WriterFailure { get; private set; }

        internal Task Stop => _stop.Task;

        internal void StartWriterBehindAnotherReader()
        {
            _otherReader = new Thread(() =>
            {
                using (store.AcquireReadLock())
                {
                    _otherHeld.Set();
                    _otherRelease.Wait(Hang);
                }
            }) { IsBackground = true };
            _otherReader.Start();
            if (!_otherHeld.Wait(Hang))
            {
                throw new TimeoutException("the other reader never took the read lock");
            }

            _writer = new Thread(() =>
            {
                try
                {
                    using (store.AcquireWriteLock(Hang))
                    {
                        _writerHeld.Set();
                    }
                }
                catch (Exception ex)
                {
                    WriterFailure = ex;
                }
            }) { IsBackground = true };
            _writer.Start();
            if (!_writerAsked.Wait(Hang))
            {
                throw new TimeoutException("the writer never asked for the lock");
            }
        }

        internal void WriterAsked() => _writerAsked.Set();

        /// <summary>True when the writer has the lock now: it does not wait for the writer.</summary>
        internal bool WriterHoldsTheLock() => _writerHeld.IsSet;

        internal void ReleaseOtherReader()
        {
            _otherRelease.Set();
            _otherReader?.Join(Hang);
        }

        internal void Finish()
        {
            _stop.TrySetResult();
            ReleaseOtherReader();
            _writer?.Join(Hang);
        }
    }

    /// <summary>
    /// A writer that starts polling at the first slice of a read is behind another reader. It takes the lock at the yield after that slice,
    /// so it holds the lock before the second slice opens, where one hold over the whole read keeps it waiting until the read ends.
    /// </summary>
    [Theory]
    [InlineData("executions")]
    [InlineData("references")]
    public async Task AWriterPollingAtTheFirstSlice_HoldsTheLockBeforeTheSecondSliceOpens(string read)
    {
        var service = await OpenAsync();
        var store = _store!;
        store.WriteLockParkTail = DuckDbInitializer.DefaultWriteLockParkTail;
        store.NotesNoMeasuredReadHoldForTests = true;
        var rig = new PollingWriterRig(store);
        /* No yield counts until the writer polls: a parallel class's polling writer is not this read's. */
        var baseline = int.MaxValue;
        store.WritePollClockForTests = new WakeOnlyPollClock(() => store.PollingWriterYieldCountForTests > baseline, rig.ReleaseOtherReader, rig.Stop, rig.WriterAsked);
        var heldBeforeTheSecondSlice = false;
        /* The yield waits until the writer leaves its poll. Its real-time bound is seconds, so a stalled thread cannot end the wait before the writer holds the lock. */
        var shippedYieldBound = DuckDbInitializer.PollingWriterYieldBoundForTests;
        DuckDbInitializer.PollingWriterYieldBoundForTests = TimeSpan.FromSeconds(5);
        try
        {
            await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", WindowStart, beforeSlice: (name, slice) =>
            {
                if (name == read && slice == 0)
                {
                    baseline = store.PollingWriterYieldCountForTests;
                    rig.StartWriterBehindAnotherReader();
                }
                else if (name == read && slice == 1)
                {
                    heldBeforeTheSecondSlice = rig.WriterHoldsTheLock();
                }

                return Task.CompletedTask;
            });
        }
        finally
        {
            DuckDbInitializer.PollingWriterYieldBoundForTests = shippedYieldBound;
            rig.Finish();
        }

        Assert.Null(rig.WriterFailure);
        Assert.True(heldBeforeTheSecondSlice, "the writer did not hold the lock before the second slice of the " + read + " read opened");
    }

    /// <summary>
    /// Every statement spans every slice. A statement of another database matches in one slice, has no text in some and a text without the
    /// mention in another. One interval has snapshots on two raw days. Two more days are read from their rows and the rest from their sums.
    /// The reply is the one-statement reply, for the database and for another.
    /// </summary>
    [Fact]
    public async Task ASlicedRead_ReturnsTheOneStatementReply_OverStatementsThatSpanSlices()
    {
        var service = await OpenAsync();
        MakeDayUnusable(_today.AddDays(-5));
        MakeDayUnusable(_today.AddDays(-9));
        foreach (var database in new[] { "Sales", "Other" })
        {
            var scanned = await ScannedReplyAsync(service, database);
            var slices = 0;

            var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, database, WindowStart, beforeSlice: (name, slice) =>
            {
                if (name == "references")
                {
                    slices = Math.Max(slices, slice + 1);
                }

                return Task.CompletedTask;
            });

            Assert.True(slices > 1, "the references read was not sliced for " + database);
            Assert.Equal(scanned.Executions, Canon(executions));
            Assert.Equal(scanned.References, Canon(references));
        }
    }

    /// <summary>
    /// A summed day is cleared after the plan, so the executions slices miss it, and rebuilt, with a late snapshot, before the references
    /// read. The re-plan sees the day summed again with a new fingerprint, so the read runs again and the reply is the one-statement reply.
    /// </summary>
    [Fact]
    public async Task ASummedDayRebuiltBetweenTwoSlices_RunsTheReadAgain_AndTheReplyIsTheOneStatementReply()
    {
        var service = await OpenAsync();
        var day = _today.AddDays(-3);
        var fired = 0;
        var rebuilt = false;

        var (executions, references) = await service.ReadObjectUsageStatementsAsync(
            ServerId, "Sales", WindowStart,
            afterPlan: () =>
            {
                if (fired++ == 0)
                {
                    using (_store!.AcquireReadLock())
                    using (var c = _store.CreateConnection())
                    {
                        c.Open();
                        Snapshot(c, _today.AddHours(1), day.AddHours(3), "Sales", 1, 303, 40, "Adhoc", "select 1 from dbo.Orders", viaDimension: false);
                    }

                    ClearDay(day);
                }

                return Task.CompletedTask;
            },
            beforeSlice: async (name, slice) =>
            {
                if (name == "references" && slice == 0 && !rebuilt)
                {
                    rebuilt = true;
                    await ObjectUsageDaySums.BuildAsync(_store!, logger: null, maxDays: 100, nowUtc: _today.AddHours(12), cancellationToken: TestContext.Current.CancellationToken);
                }
            });

        Assert.True(rebuilt, "the day was not rebuilt between the two reads");
        var scanned = await ScannedReplyAsync(service, "Sales");
        Assert.Equal(scanned.Executions, Canon(executions));
        Assert.Equal(scanned.References, Canon(references));
        Assert.Equal(2, fired);
    }
}
