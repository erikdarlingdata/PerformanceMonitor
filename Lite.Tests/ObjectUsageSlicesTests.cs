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
/// read-lock hold. These tests seed days with statements that span every slice, hold the sliced reply to the one-statement reply, and
/// drive a polling writer and a rebuilt day through the slice seam.
/// </summary>
[Collection("CollectionResetGate")] /* #12556: an archive pass that finds the process-wide archive lock taken exports nothing */
public sealed class ObjectUsageSlicesTests : IDisposable
{
    private const int ServerId = 4260;
    private const int SeededDays = 12;

    /* One statement's three texts: the engine keeps the largest by bytes. The older day has the middle one, a later day the largest, the latest the smallest. */
    private const string MidText = "select 1 from Sales.dbo.MidView";
    private const string LargestText = "select 1 from Sales.dbo.ZetaView";
    private const string SmallestText = "select 1 from Sales.dbo.AlphaView";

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
        DuckDBConnection connection, DateTime at, DateTime? intervalStart, string database, long? queryId, long? intervalId, long executions,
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
              SELECT $1, $2, $3, 'S', CAST($4 AS VARCHAR), CAST($5 AS BIGINT), 1, 'Regular', $6, CAST($7 AS BIGINT), $2, CAST($8 AS BIGINT), $9, COALESCE(CAST($12 AS TIMESTAMP), CAST($9 AS TIMESTAMP)),
                     CASE WHEN $11 THEN NULL ELSE CAST($10 AS VARCHAR) END,
                     CASE WHEN $11 AND $10 IS NOT NULL THEN unhex(sha256($10)) END",
            _nextId--, at, ServerId, database, queryId, module, executions, intervalId, intervalStart, text, viaDimension, firstExecution);
    }

    /// <summary>
    /// Closed days. The database's own statements repeat on every day, one of them with no text. Another database's statements mention it
    /// on every day, on one day only with a text that does not mention it on another day and no text on the rest, never and with no text,
    /// or on three days in different slices with three texts that name different views and no text on the rest. One interval of the
    /// other database has snapshots on two raw days.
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
            Snapshot(c, day.AddHours(10).AddMinutes(5), day.AddHours(10), "Other", 14, id + 10, 2, "Adhoc", d == 10 ? MidText : d == 8 ? LargestText : d == 4 ? SmallestText : null, viaDimension: false);
            if (d == 7)
            {
                var first = day.AddHours(23);
                Snapshot(c, day.AddHours(23).AddMinutes(50), first, "Other", 4, 777, 20, "dbo.StraddleProc", "exec dbo.StraddleProc", viaDimension: false, firstExecution: first);
                Snapshot(c, _today.AddDays(-6).AddMinutes(20), _today.AddDays(-6), "Other", 4, 777, 31, "dbo.StraddleProc", "exec dbo.StraddleProc", viaDimension: false, firstExecution: first);
            }
        }
    }

    /// <summary>Seeds, archives the older days into a parquet file, builds the sums when asked, and opens the read service with one-day slices.</summary>
    private async Task<LocalDataService> OpenAsync(bool buildSums = true)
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
        if (buildSums)
        {
            await ObjectUsageDaySums.BuildAsync(_store, logger: null, maxDays: 100, nowUtc: _today.AddHours(12), cancellationToken: TestContext.Current.CancellationToken);
        }

        return new LocalDataService(_store) { ObjectUsageSliceRows = 1, ObjectUsageMaxSlices = int.MaxValue };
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
                    /* The hold outlasts the writer wait, so a read that never yields cannot see the writer take the lock. */
                    _otherRelease.Wait(2 * Hang);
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

        /// <summary>Waits for the writer to take the lock, up to the hang bound, and says whether it did.</summary>
        internal bool WriterTookTheLock() => _writerHeld.Wait(Hang);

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
    [InlineData("executions", true)]
    [InlineData("references", true)]
    [InlineData("executions", false)]
    [InlineData("references", false)]
    public async Task AWriterPollingAtTheFirstSlice_HoldsTheLockBeforeTheSecondSliceOpens(string read, bool sums)
    {
        var service = await OpenAsync(sums);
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
                    heldBeforeTheSecondSlice = rig.WriterTookTheLock();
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
    /// mention in another. One interval has snapshots on two raw days. Some days are read from their rows and the rest from their sums. One
    /// statement has three different texts that mention the database, in different slices, and keeps the largest by bytes. The reply is the
    /// one-statement reply, for the database and for another, with the same day sums count and days looked at (#12565).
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
            var whole = (await new LocalDataService(_store!).ReadObjectUsageStatementsAsync(ServerId, database, WindowStart)).Executions;
            Assert.NotNull(whole.DaySumsOf);
            Assert.Equal(whole.DaySums, executions.DaySums);
            Assert.Equal(whole.DaySumsOf, executions.DaySumsOf);
            Assert.Equal(scanned.Executions, Canon(executions));
            Assert.Equal(scanned.References, Canon(references));
            if (database == "Sales")
            {
                var kept = Canon(references);
                Assert.Contains("ZetaView", kept, StringComparison.OrdinalIgnoreCase);
                Assert.DoesNotContain("AlphaView", kept, StringComparison.OrdinalIgnoreCase);
                Assert.DoesNotContain("MidView", kept, StringComparison.OrdinalIgnoreCase);
            }
        }
    }

    private async Task<System.Collections.Generic.IReadOnlyList<ObjectUsageSlice>> SlicesAsync(LocalDataService service)
    {
        var planned = await service.PlanObjectUsageDaysWithFingerprintsAsync(ServerId, WindowStart);
        var slices = await service.PlanObjectUsageSlicesTiedAsync(ServerId, WindowStart, planned, null, TestContext.Current.CancellationToken);
        Assert.NotNull(slices);
        return slices;
    }

    private int SliceOf(System.Collections.Generic.IReadOnlyList<ObjectUsageSlice> slices, int daysAgo)
        => slices.Select((slice, i) => (slice, i)).Single(s => s.slice.Contains(DateOnly.FromDateTime(_today.AddDays(-daysAgo)))).i;

    private async Task AssertSlicedReplyIsTheOneStatementReplyAsync(LocalDataService service)
    {
        foreach (var database in new[] { "Sales", "Other" })
        {
            var scanned = await ScannedReplyAsync(service, database);
            var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, database, WindowStart);
            Assert.Equal(scanned.Executions, Canon(executions));
            Assert.Equal(scanned.References, Canon(references));
        }
    }

    /// <summary>#12759: a store with no day sums slices by the days of its rows.</summary>
    [Fact]
    public async Task AReadWithNoSums_IsSliced_AndReturnsTheOneStatementReply()
    {
        var service = await OpenAsync(buildSums: false);

        var slices = await SlicesAsync(service);

        Assert.NotEqual(SliceOf(slices, 4), SliceOf(slices, 3));
        await AssertSlicedReplyIsTheOneStatementReplyAsync(service);
    }

    /// <summary>#12759: a row with no interval start and no interval id ties its interval's days, and no others, into one slice.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ARowWithNoStart_TiesOnlyItsIntervalsDaysIntoOneSlice(bool sums)
    {
        var service = await OpenAsync(sums);
        var first = _today.AddDays(-11).AddHours(12);
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            Snapshot(c, first.AddMinutes(5), first, "Other", 5, null, 20, "dbo.NoStartProc", "exec dbo.NoStartProc", viaDimension: false, firstExecution: first);
            Snapshot(c, _today.AddDays(-9).AddHours(1), null, "Other", 5, null, 31, "dbo.NoStartProc", "exec dbo.NoStartProc", viaDimension: false, firstExecution: first);
        }

        var slices = await SlicesAsync(service);

        Assert.Equal(SliceOf(slices, 11), SliceOf(slices, 9));
        Assert.NotEqual(SliceOf(slices, 4), SliceOf(slices, 3));
        await AssertSlicedReplyIsTheOneStatementReplyAsync(service);
    }

    /// <summary>One interval with started rows on two raw days stays in one slice.</summary>
    [Fact]
    public async Task AnIntervalOnTwoRawDays_StaysInOneSlice()
    {
        var service = await OpenAsync(buildSums: false);

        var slices = await SlicesAsync(service);

        Assert.Equal(SliceOf(slices, 7), SliceOf(slices, 6));
        Assert.NotEqual(SliceOf(slices, 4), SliceOf(slices, 3));
        await AssertSlicedReplyIsTheOneStatementReplyAsync(service);
    }

    /// <summary>
    /// A summed day is cleared after the plan, so the slices read it without its sums, and rebuilt, with a late snapshot, between the slice of
    /// that day and the next slice of the same read. The re-plan sees the day summed again with a new fingerprint, so the read runs again
    /// and the reply is the one-statement reply.
    /// </summary>
    [Theory]
    [InlineData("executions")]
    [InlineData("references")]
    public async Task ASummedDayRebuiltBetweenTwoSlices_RunsTheReadAgain_AndTheReplyIsTheOneStatementReply(string read)
    {
        var service = await OpenAsync();
        var day = _today.AddDays(-3);
        var planned = await service.PlanObjectUsageDaysWithFingerprintsAsync(ServerId, WindowStart);
        var slices = await service.PlanObjectUsageSlicesTiedAsync(ServerId, WindowStart, planned, null, TestContext.Current.CancellationToken);
        Assert.NotNull(slices);
        var dayOf = slices.Select((slice, i) => (slice, i)).First(s => s.slice.Contains(DateOnly.FromDateTime(day))).i;
        Assert.True(dayOf + 1 < slices.Count, "the day's slice is the last one");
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
                if (name == read && slice == dayOf + 1 && !rebuilt)
                {
                    rebuilt = true;
                    await ObjectUsageDaySums.BuildAsync(_store!, logger: null, maxDays: 100, nowUtc: _today.AddHours(12), cancellationToken: TestContext.Current.CancellationToken);
                }
            });

        Assert.True(rebuilt, "the day was not rebuilt between two slices of the " + read + " read");
        var scanned = await ScannedReplyAsync(service, "Sales");
        Assert.Equal(scanned.Executions, Canon(executions));
        Assert.Equal(scanned.References, Canon(references));
        Assert.Equal(2, fired);
    }

    /// <summary>One row of the read database collected at <paramref name="at"/>, for a statement and its module.</summary>
    private void LandRow(DateTime at, DateTime intervalStart, long queryId, string module, string text)
    {
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            Snapshot(c, at, intervalStart, "Sales", queryId, queryId * 100, 3, module, text, viaDimension: false);
        }
    }

    /// <summary>A backfill slice: a write marked as one, stamped inside a day the plan reads from its rows.</summary>
    private void LandBackfillSlice(DateTime day)
    {
        using (_store!.QueryStoreRuns.BeginWrite(ServerId))
        {
            LandRow(day.AddHours(12), day.AddHours(12), 62, "dbo.LandedProc", "select 1 from dbo.Landed");
        }
    }

    /// <summary>
    /// A plan that takes sums for some days reads the others from their rows. A backfill slice that lands in such a day between the two
    /// reads is in one read only unless the read runs again, and the reply is the one-statement reply (#12758).
    /// </summary>
    [Fact]
    public async Task ABackfillSliceInARawDayBetweenTheReads_OfAReadWithSums_GivesTheOneStatementReply()
    {
        await OpenAsync();
        var service = new LocalDataService(_store!);
        var day = _today.AddDays(-5);
        MakeDayUnusable(day);
        var fired = 0;

        var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", WindowStart, betweenReads: () =>
        {
            if (fired++ == 0)
            {
                LandBackfillSlice(day);
            }

            return Task.CompletedTask;
        });

        Assert.NotNull(executions.DaySumsOf);
        Assert.True(fired > 0);
        var after = await ScannedReplyAsync(service, "Sales");
        Assert.Equal(after.Executions, Canon(executions));
        Assert.Equal(after.References, Canon(references));
    }

    /// <summary>The same between two slices of a sliced read: after the executions read took the day, and before the references read begins (#12758).</summary>
    [Theory]
    [InlineData("executions")]
    [InlineData("references")]
    public async Task ABackfillSliceInARawDayBetweenTwoSlices_OfAReadWithSums_GivesTheOneStatementReply(string read)
    {
        var service = await OpenAsync();
        var day = _today.AddDays(-5);
        MakeDayUnusable(day);
        var planned = await service.PlanObjectUsageDaysWithFingerprintsAsync(ServerId, WindowStart);
        var slices = await service.PlanObjectUsageSlicesTiedAsync(ServerId, WindowStart, planned, null, TestContext.Current.CancellationToken);
        Assert.NotNull(slices);
        var dayOf = slices.Select((slice, i) => (slice, i)).First(s => s.slice.Contains(DateOnly.FromDateTime(day))).i;
        Assert.True(dayOf + 1 < slices.Count, "the day's slice is the last one");
        var at = read == "executions" ? dayOf + 1 : 0;
        var landed = false;

        var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", WindowStart, beforeSlice: (name, slice) =>
        {
            if (name == read && slice == at && !landed)
            {
                landed = true;
                LandBackfillSlice(day);
            }

            return Task.CompletedTask;
        });

        Assert.True(landed, "no row landed between two slices");
        Assert.NotNull(executions.DaySumsOf);
        var after = await ScannedReplyAsync(service, "Sales");
        Assert.Equal(after.Executions, Canon(executions));
        Assert.Equal(after.References, Canon(references));
    }

    /// <summary>
    /// A run that is writing when the plan is read commits its next batch under the same stamp, between the two reads. The run is counted only
    /// when it starts, so the bound leaves its stamp out of both reads, and the reply is the one of the rows below it (#12648, #12758).
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARunStillWriting_IsInNeitherRead_OfAReadWithSums(bool sliced)
    {
        var service = await OpenAsync();
        if (!sliced)
        {
            service = new LocalDataService(_store!);
        }

        var stamp = _today.AddHours(1);
        var before = await ScannedReplyAsync(service, "Sales");
        using var run = _store!.QueryStoreRuns.Enter(ServerId, stamp);
        LandRow(stamp, stamp, 61, "dbo.EarlyProc", "select 1 from dbo.EarlyBatch");
        var fired = 0;

        var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", WindowStart, betweenReads: () =>
        {
            fired++;
            LandRow(stamp, stamp, 62, "dbo.LandedProc", "select 1 from dbo.Landed");
            return Task.CompletedTask;
        });

        Assert.Equal(1, fired);
        Assert.NotNull(executions.DaySumsOf);
        Assert.Equal(before.Executions, Canon(executions));
        Assert.Equal(before.References, Canon(references));
    }

    /// <summary>#12779: a row of an early day collected days later is in its own slice's collection_time range.</summary>
    [Fact]
    public async Task ARowCollectedDaysAfterItsInterval_IsCountedInItsSlice_WithNoSums()
    {
        var service = await OpenAsync(buildSums: false);
        LandRow(_today.AddDays(-3).AddHours(1), _today.AddDays(-10).AddHours(3), 63, "dbo.LateProc", "select 1 from dbo.Late");

        var slices = await SlicesAsync(service);

        Assert.NotEqual(SliceOf(slices, 10), SliceOf(slices, 9));
        await AssertSlicedReplyIsTheOneStatementReplyAsync(service);
    }

    /// <summary>
    /// #12779: a plan without sums that carries its days read them before the write mark, so a row that lands after the plan is not in
    /// their collection_time ranges. The slices take their ranges from days read again.
    /// </summary>
    [Fact]
    public async Task ARowLandingAfterAPlanThatCarriesItsDays_IsCounted()
    {
        var service = await OpenAsync(buildSums: false);
        var old = _today.AddDays(-20).AddHours(3);
        LandRow(old, old, 64, "dbo.OldProc", "select 1 from dbo.Old");
        await ObjectUsageDaySums.BuildAsync(_store!, logger: null, maxDays: 100, nowUtc: _today.AddHours(12), cancellationToken: TestContext.Current.CancellationToken);
        for (var d = 1; d <= SeededDays; d++)
        {
            MakeDayUnusable(_today.AddDays(-d));
        }

        var planned = await service.PlanObjectUsageDaysWithFingerprintsAsync(ServerId, WindowStart);
        Assert.False(planned.Plan.UsesSums);
        Assert.NotEmpty(planned.Days);
        var fired = 0;

        var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", WindowStart, afterPlan: () =>
        {
            if (fired++ == 0)
            {
                LandRow(_today.AddMinutes(30), _today.AddDays(-10).AddHours(3), 65, "dbo.LandedProc", "select 1 from dbo.Landed");
            }

            return Task.CompletedTask;
        });

        var scanned = await ScannedReplyAsync(service, "Sales");
        Assert.Equal(scanned.Executions, Canon(executions));
        Assert.Equal(scanned.References, Canon(references));
    }

    /// <summary>#12779: a plan without sums is cut into no more slices than the limit.</summary>
    [Fact]
    public async Task AReadWithNoSumsAndManyDays_HasNoMoreSlicesThanTheLimit()
    {
        var service = await OpenAsync(buildSums: false);
        service.ObjectUsageMaxSlices = LocalDataService.DefaultObjectUsageMaxSlices;

        var slices = await SlicesAsync(service);

        Assert.InRange(slices.Count, 2, LocalDataService.DefaultObjectUsageMaxSlices);
        await AssertSlicedReplyIsTheOneStatementReplyAsync(service);
    }

    /// <summary>
    /// #12779: the newest stamp that bounds the reads is the one a read of the whole window gives: with rows only older than 2 days,
    /// with a run in flight, and in a window that starts after every row.
    /// </summary>
    [Theory]
    [InlineData("old rows only")]
    [InlineData("run in flight")]
    [InlineData("window after every row")]
    public async Task TheNewestStamp_IsTheOneTheWholeWindowGives(string shape)
    {
        var service = await OpenAsync(buildSums: false);
        var start = WindowStart;
        DateTime? below = null;
        IDisposable? run = null;
        if (shape == "old rows only")
        {
            using (_store!.AcquireReadLock())
            using (var c = _store.CreateConnection())
            {
                c.Open();
                Run(c, "DELETE FROM query_store_stats WHERE server_id = $1 AND collection_time >= $2", ServerId, _today.AddDays(-2));
            }
        }
        else if (shape == "run in flight")
        {
            below = _today.AddDays(-5);
            run = _store!.QueryStoreRuns.Enter(ServerId, below.Value);
        }
        else
        {
            start = _today.AddDays(1);
        }

        DateTime expected;
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            using var command = c.CreateCommand();
            command.CommandText = "SELECT MAX(collection_time) FROM v_query_store_stats WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3";
            command.Parameters.Add(new DuckDBParameter { Value = ServerId });
            command.Parameters.Add(new DuckDBParameter { Value = start.AddDays(-1) });
            command.Parameters.Add(new DuckDBParameter { Value = below ?? _today.AddDays(30) });
            expected = command.ExecuteScalar() is DateTime newest ? newest : DateTime.MinValue;
        }

        using (run)
        {
            Assert.Equal(expected, await service.ReadObjectUsageCollectedThroughAsync(ServerId, start, null));
        }
    }
}
