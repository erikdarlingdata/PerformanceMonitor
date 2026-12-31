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
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Darling.Tests;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #12402: the statement and executions reads under <c>get_object_usage</c> take a closed day's sums from its file in place of its snapshots. These
/// tests seed a store whose days sit in the hot table and in a parquet archive file, build the sums, and hold the reply of the read that takes
/// them to the reply of the read that scans every snapshot, for each window and database, as a whole (every list and field, in a canonical order).
/// </summary>
[Collection("CollectionResetGate")] /* #12556: an archive pass that finds the process-wide archive lock taken exports nothing */
public sealed class ObjectUsageDaySumsTests : IDisposable
{
    internal const int ServerId = 4250;

    private readonly string _root = Path.Combine(Path.GetTempPath(), "pm-daysums-" + Guid.NewGuid().ToString("N")[..8]);
    private readonly DateTime _today = DateTime.SpecifyKind(DateTime.UtcNow.Date, DateTimeKind.Unspecified);
    private DuckDbInitializer? _store;
    private ObjectUsageDayBuilder? _builder;
    private long _nextId = -1;

    /// <summary>The store and the day that <see cref="ObjectUsageDayBuilderTests"/> seeds with this class's helpers.</summary>
    internal DuckDbInitializer Store => _store!;

    internal DateTime Today => _today;

    public void Dispose()
    {
        _store?.Dispose();
        try { Directory.Delete(_root, recursive: true); } catch (IOException) { /* temp */ }
    }

    private string StorePath => Path.Combine(_root, "monitor.duckdb");

    internal static void Run(DuckDBConnection connection, string sql, params object?[] values)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        foreach (var value in values)
        {
            command.Parameters.Add(new DuckDBParameter { Value = value ?? DBNull.Value });
        }

        command.ExecuteNonQuery();
    }

    /// <summary>One snapshot: the text inline, or (with <paramref name="viaDimension"/>) held once in the dimension and referenced by its digest.</summary>
    internal void Snapshot(
        DuckDBConnection connection, DateTime at, DateTime? intervalStart, string? database, long? queryId, long? intervalId, long? executions,
        string? module, string? text, bool viaDimension, DateTime? firstExecution = null, DateTime? sharedFirstExecution = null, int serverId = ServerId)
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
              SELECT $1, $2, $3, 'S', CAST($4 AS VARCHAR), CAST($5 AS BIGINT), 1, 'Regular', $6, CAST($7 AS BIGINT), $2, CAST($8 AS BIGINT), $9, COALESCE(CAST($13 AS TIMESTAMP), $9, $12),
                     CASE WHEN $11 THEN NULL ELSE CAST($10 AS VARCHAR) END,
                     CASE WHEN $11 AND $10 IS NOT NULL THEN unhex(sha256($10)) END",
            _nextId--, at, serverId, database, queryId, module, executions, intervalId, intervalStart, text, viaDimension, firstExecution ?? at, sharedFirstExecution);
    }

    /// <summary>The seed of every test: nine closed days, each with the shapes the reads dedup and filter on.</summary>
    internal void SeedDays(DuckDBConnection c)
    {
        for (var d = 1; d <= 9; d++)
        {
            var day = _today.AddDays(-d);
            var id = d * 100L;

            /* The database's own statements: two intervals, each collected twice (the newer count wins), and a tie on collection_time. */
            Snapshot(c, day.AddHours(3).AddMinutes(10), day.AddHours(3), "Sales", 1, id + 3, 5 + d, "Adhoc", "select 1 from dbo.Orders", viaDimension: true);
            Snapshot(c, day.AddHours(3).AddMinutes(40), day.AddHours(3), "Sales", 1, id + 3, 9 + d, "Adhoc", "select 1 from dbo.Orders", viaDimension: true);
            Snapshot(c, day.AddHours(15).AddMinutes(5), day.AddHours(15), "Sales", 1, id + 15, 3, "Adhoc", "select 1 from dbo.Orders", viaDimension: false);
            Snapshot(c, day.AddHours(16).AddMinutes(5), day.AddHours(16), "Sales", 5, id + 16, 4, "Adhoc", "select 1 from dbo.Tie", viaDimension: true);
            Snapshot(c, day.AddHours(16).AddMinutes(5), day.AddHours(16), "Sales", 5, id + 16, 8, "Adhoc", "select 1 from dbo.Tie", viaDimension: true);

            /* A module, a statement without a text, a NULL query id and a NULL count as the newest snapshot. */
            Snapshot(c, day.AddHours(9).AddMinutes(2), day.AddHours(9), "Sales", 2, id + 9, d, "dbo.OrderProc", "exec dbo.OrderProc", viaDimension: false);
            Snapshot(c, day.AddHours(21).AddMinutes(2), day.AddHours(21), "Sales", 3, id + 21, 6, "Adhoc", null, viaDimension: false);
            Snapshot(c, day.AddHours(21).AddMinutes(3), day.AddHours(21), "Sales", null, id + 21, 2, "Adhoc", null, viaDimension: false);
            Snapshot(c, day.AddHours(11).AddMinutes(2), day.AddHours(11), "Sales", 4, id + 11, 7, "Adhoc", "select 1 from dbo.Old", viaDimension: false);
            Snapshot(c, day.AddHours(11).AddMinutes(32), day.AddHours(11), "Sales", 4, id + 11, null, "Adhoc", "select 1 from dbo.Old", viaDimension: false);

            /* Another database's statements: one names Sales in a three-part name and its text changes from day to day, one does not. */
            var mention = d % 3 == 0 ? "select 1 from Sales.dbo.OrdersView as v2" : "select 1 from Sales.dbo.OrdersView";
            Snapshot(c, day.AddHours(5).AddMinutes(5), day.AddHours(5), "Other", 10, id + 5, 11 + d, "Adhoc", mention, viaDimension: d % 2 == 0);
            Snapshot(c, day.AddHours(5).AddMinutes(35), day.AddHours(5), "Other", 10, id + 5, 12 + d, "Adhoc", mention, viaDimension: d % 2 == 0);
            Snapshot(c, day.AddHours(6).AddMinutes(5), day.AddHours(6), "Other", 11, id + 6, 2, "Adhoc", "select 1 from dbo.Nothing", viaDimension: true);
            Snapshot(c, day.AddHours(7).AddMinutes(5), day.AddHours(7), "Reports", 20, id + 7, 4, "dbo.ReportProc", "select 1 from [Sales].dbo.Calendar", viaDimension: false);
        }
    }

    /// <summary>Seeds, archives the older days into a parquet file, builds the sums unless <paramref name="build"/> is false, and opens the read service.</summary>
    private async Task<LocalDataService> OpenAsync(Action<DuckDBConnection>? extra = null, bool build = true)
    {
        await InitStoreAsync();
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            /* One commit for the seed's rows, not one a row. */
            Run(c, "BEGIN TRANSACTION");
            SeedDays(c);
            extra?.Invoke(c);
            Run(c, "COMMIT");
        }

        await ArchiveAsync(DateTime.UtcNow.AddDays(-4), hotDataHours: 4 * 24);
        var service = new LocalDataService(_store);
        if (build)
        {
            var pass = await PassAsync();
            Assert.False(pass.Failed || pass.MoreDue, pass.ToString());
        }

        Assert.Equal(build, (await service.PlanObjectUsageDaysAsync(ServerId, _today.AddDays(-9))).UsesSums);
        return service;
    }

    /// <summary>One pass over every closed day.</summary>
    private Task<ObjectUsageDayPass> PassAsync(Action<string>? afterStep = null)
    {
        _builder ??= new ObjectUsageDayBuilder(_store!, _store!.ArchivePath, logger: null);
        return _builder.RunAsync(_today.AddHours(12), TimeSpan.FromMinutes(5), TestContext.Current.CancellationToken, afterStep: afterStep);
    }

    internal async Task InitStoreAsync()
    {
        Directory.CreateDirectory(_root);
        _store = new DuckDbInitializer(StorePath);
        await _store.InitializeFromTemplateAsync();
    }

    /// <summary>Moves the hot rows older than <paramref name="hotDataHours"/> into a parquet file named for <paramref name="fileDate"/>.</summary>
    internal async Task ArchiveAsync(DateTime fileDate, int hotDataHours)
    {
        var archive = new ArchiveService(_store!, _store!.ArchivePath)
        {
            TimestampForTests = fileDate.ToString("yyyyMMdd_HHmm", CultureInfo.InvariantCulture),
        };
        await archive.ArchiveOldDataAsync(hotDataHours: hotDataHours);
    }

    private static string CanonNode(JsonNode? node) => node switch
    {
        null => "null",
        JsonArray a => "[" + string.Join(",", a.Select(CanonNode).OrderBy(s => s, StringComparer.Ordinal)) + "]",
        JsonObject o => "{" + string.Join(",", o.OrderBy(p => p.Key, StringComparer.Ordinal).Select(p => "\"" + p.Key + "\":" + CanonNode(p.Value))) + "}",
        _ => node.ToJsonString(),
    };

    /// <summary>A whole reply as text, every list in a canonical order: the reads' row order is the engine's, the rows are the answer.</summary>
    internal static string Canon<T>(T reply) => CanonNode(JsonSerializer.SerializeToNode(reply, typeof(T)));

    /// <summary>Reads one window both ways, asserts the two replies are equal, and returns the plan the sums read took.</summary>
    private async Task<ObjectUsageDayPlan> AssertSameReplyAsync(LocalDataService service, string database, DateTime windowStart)
    {
        var plan = await service.PlanObjectUsageDaysAsync(ServerId, windowStart);
        var scannedExecutions = await service.GetObjectExecutionsAsync(ServerId, database, windowStart, null, ObjectUsageDayPlan.None);
        var summedExecutions = await service.GetObjectExecutionsAsync(ServerId, database, windowStart, null, plan);
        Assert.Equal(Canon(scannedExecutions), Canon(summedExecutions));

        var scannedReferences = await service.GetObjectReferencesAsync(ServerId, database, windowStart, scannedExecutions, null, null, ObjectUsageDayPlan.None);
        var summedReferences = await service.GetObjectReferencesAsync(ServerId, database, windowStart, scannedExecutions, null, null, plan);
        Assert.Equal(Canon(scannedReferences), Canon(summedReferences));
        return plan;
    }

    [Fact]
    public async Task TheSumsRead_ReturnsTheScanReply_ForEveryWindowAndDatabase()
    {
        var service = await OpenAsync();

        var windowsUsingSums = 0;
        foreach (var database in new[] { "Sales", "Other", "Reports", "Nomatch" })
        {
            for (var k = 1; k <= 10; k++)
            {
                /* A window that starts at noon cuts its first day, and one that starts at midnight keeps it whole. */
                foreach (var start in new[] { _today.AddDays(-k).AddHours(12), _today.AddDays(-k) })
                {
                    var plan = await AssertSameReplyAsync(service, database, start);
                    if (plan.UsesSums)
                    {
                        windowsUsingSums++;
                    }
                }
            }
        }

        Assert.True(windowsUsingSums > 20, "the sums must answer most windows, or the comparison is vacuous");

        /* A window of five days and a half takes the four whole days after its first, the rest from the rows. */
        var noon = await service.PlanObjectUsageDaysAsync(ServerId, _today.AddDays(-5).AddHours(12));
        Assert.Equal(4, noon.SummedDays.Count);
        Assert.DoesNotContain(DateOnly.FromDateTime(_today.AddDays(-5)), noon.SummedDays);
    }

    private static (string Name, long Executions, DateTime? Last)[] NamesOf(ObjectReferenceWindow read, params string[] names) =>
        read.References.Where(r => names.Contains(r.ObjectName)).OrderBy(r => r.ObjectName, StringComparer.Ordinal)
            .Select(r => (r.ObjectName, r.Executions, r.LastExecutionUtc)).ToArray();

    /// <summary>#14155: Query Store gave ids 60 (Sales) and 61 (Other) to another statement between two days. A snapshot of a day without
    /// any text, and an id with one text beside a NULL one, are there too.</summary>
    [Fact]
    public async Task AQueryIdUsedForTwoStatements_CountsEachStatementsObjectsWithItsOwnExecutions_FromTheRowsAndFromTheSums()
    {
        var before = _today.AddDays(-7).AddHours(8);
        var after = _today.AddDays(-2).AddHours(8);
        var service = await OpenAsync(c =>
        {
            Snapshot(c, before.AddMinutes(5), before, "Sales", 60, 7001, 4, "Adhoc", "select 1 from dbo.vBefore", viaDimension: true);
            Snapshot(c, before.AddMinutes(35), before, "Sales", 60, 7001, 30, "Adhoc", "select 1 from dbo.vBefore", viaDimension: true);
            Snapshot(c, after.AddMinutes(5), after, "Sales", 60, 1, 5, "Adhoc", "select 1 from dbo.vAfter", viaDimension: false);
            Snapshot(c, before.AddDays(1).AddMinutes(5), before.AddDays(1), "Sales", 60, 7002, 100, "Adhoc", null, viaDimension: false);

            Snapshot(c, before.AddMinutes(5), before, "Other", 61, 7003, 11, "Adhoc", "select 1 from Sales.dbo.vCross", viaDimension: false);
            Snapshot(c, after.AddMinutes(5), after, "Other", 61, 2, 1000, "Adhoc", "select 1 from dbo.Elsewhere", viaDimension: true);

            Snapshot(c, before.AddMinutes(5), before, "Sales", 62, 7004, 3, "Adhoc", "select 1 from dbo.vOneText", viaDimension: true);
            Snapshot(c, after.AddMinutes(5), after, "Sales", 62, 3, 6, "Adhoc", null, viaDimension: false);
        });

        var start = _today.AddDays(-9);
        var plan = await AssertSameReplyAsync(service, "Sales", start);
        Assert.Contains(DateOnly.FromDateTime(before), plan.SummedDays);
        Assert.Contains(DateOnly.FromDateTime(after), plan.SummedDays);

        var executions = await service.GetObjectExecutionsAsync(ServerId, "Sales", start, null, plan);
        var read = await service.GetObjectReferencesAsync(ServerId, "Sales", start, executions, null, null, plan);
        Assert.Equal(
            new (string, long, DateTime?)[]
            {
                ("vAfter", 5, after.AddMinutes(5)),
                ("vBefore", 30, before.AddMinutes(35)),
                ("vCross", 11, before.AddMinutes(5)),
                ("vOneText", 9, after.AddMinutes(5)),
            },
            NamesOf(read, "vAfter", "vBefore", "vCross", "vOneText"));
    }

    /// <summary>#14155: on the day of the change the rows and the sums give each statement its own executions, and an object both statements
    /// name counts once per execution. An interval both statements share counts for the newer one, and the older keeps its names.</summary>
    [Fact]
    public async Task TheDayAQueryIdChangesItsStatement_NamesBothStatementsObjects_FromTheRowsAndFromTheSums()
    {
        var hour = _today.AddDays(-2).AddHours(8);
        var service = await OpenAsync(c =>
        {
            Snapshot(c, hour.AddMinutes(5), hour, "Sales", 60, 7001, 30, "Adhoc", "select 1 from dbo.vBefore", viaDimension: true);
            Snapshot(c, hour.AddHours(2).AddMinutes(5), hour.AddHours(2), "Sales", 60, 1, 5, "Adhoc", "select 1 from dbo.vAfter", viaDimension: false);

            Snapshot(c, hour.AddMinutes(5), hour, "Sales", 63, 1, 8, "Adhoc", "select 1 from dbo.vHidden", viaDimension: false);
            Snapshot(c, hour.AddMinutes(35), hour, "Sales", 63, 1, 2, "Adhoc", "select 1 from dbo.vShown", viaDimension: false);

            Snapshot(c, hour.AddMinutes(5), hour, "Sales", 64, 1, 30, "Adhoc", "select 1 from dbo.vShared", viaDimension: true);
            Snapshot(c, hour.AddHours(2).AddMinutes(5), hour.AddHours(2), "Sales", 64, 2, 5, "Adhoc", "select 2 from dbo.vShared", viaDimension: false);
        });

        var start = _today.AddDays(-5);
        var plan = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Contains(DateOnly.FromDateTime(hour), plan.SummedDays);
        var executions = await service.GetObjectExecutionsAsync(ServerId, "Sales", start, null, plan);
        string[] names = ["vAfter", "vBefore", "vHidden", "vShared", "vShown"];

        var rows = NamesOf(await service.GetObjectReferencesAsync(ServerId, "Sales", start, executions, null, null, ObjectUsageDayPlan.None), names);
        Assert.Equal([("vAfter", 5L), ("vBefore", 30L), ("vHidden", 0L), ("vShared", 35L), ("vShown", 2L)], rows.Select(r => (r.Name, r.Executions)));

        var sums = NamesOf(await service.GetObjectReferencesAsync(ServerId, "Sales", start, executions, null, null, plan), names);
        Assert.Equal(rows, sums);
    }

    [Fact]
    public async Task AnIntervalWithSnapshotsOnTwoDays_KeepsBothDaysOutOfTheSums_AndTheReplyStaysTheScans()
    {
        /* No interval start: the snapshots' own times place them, and one key's snapshots sit on two days. */
        var service = await OpenAsync(c =>
        {
            var late = _today.AddDays(-6).AddHours(23).AddMinutes(50);
            Snapshot(c, late, null, "Sales", 77, null, 5, "Adhoc", "select 1 from dbo.Legacy", viaDimension: false, firstExecution: late);
            Snapshot(c, late.AddMinutes(20), null, "Sales", 77, null, 9, "Adhoc", "select 1 from dbo.Legacy", viaDimension: false, firstExecution: late);
        });

        var start = _today.AddDays(-8).AddHours(12);
        foreach (var database in new[] { "Sales", "Other" })
        {
            var plan = await AssertSameReplyAsync(service, database, start);
            Assert.DoesNotContain(DateOnly.FromDateTime(_today.AddDays(-6)), plan.SummedDays);
            Assert.DoesNotContain(DateOnly.FromDateTime(_today.AddDays(-5)), plan.SummedDays);
            Assert.Contains(DateOnly.FromDateTime(_today.AddDays(-4)), plan.SummedDays);
        }
    }

    [Fact]
    public async Task AnIntervalWithAStartAndNoIntervalId_OnTwoDays_KeepsBothDaysOutOfTheSums_AndTheReplyStaysTheScans() =>
        await AssertAStraddlingIntervalStaysOutOfTheSums(nullQueryId: false);

    [Fact]
    public async Task AnIntervalWithAStartAndNoQueryId_OnTwoDays_KeepsBothDaysOutOfTheSums_AndTheReplyStaysTheScans() =>
        await AssertAStraddlingIntervalStaysOutOfTheSums(nullQueryId: true);

    /* Every snapshot has an interval start, so the null-start check passes and only the straddle check sees that the interval has a snapshot on each day.
       The key's NULL column must match NULL for the straddle check to find the other snapshot. */
    private async Task AssertAStraddlingIntervalStaysOutOfTheSums(bool nullQueryId)
    {
        var shared = _today.AddDays(-6).AddHours(22);
        var service = await OpenAsync(c =>
        {
            var onDayMinus6 = _today.AddDays(-6).AddHours(23);
            var onDayMinus5 = _today.AddDays(-5).AddHours(1);
            Snapshot(c, onDayMinus6.AddMinutes(10), onDayMinus6, "Sales", nullQueryId ? null : 78, nullQueryId ? 780 : null, 5, "Adhoc", "select 1 from dbo.Legacy", viaDimension: false, sharedFirstExecution: shared);
            Snapshot(c, onDayMinus5.AddMinutes(10), onDayMinus5, "Sales", nullQueryId ? null : 78, nullQueryId ? 780 : null, 9, "Adhoc", "select 1 from dbo.Legacy", viaDimension: false, sharedFirstExecution: shared);
        });

        var start = _today.AddDays(-8).AddHours(12);
        foreach (var database in new[] { "Sales", "Other" })
        {
            var plan = await AssertSameReplyAsync(service, database, start);
            Assert.DoesNotContain(DateOnly.FromDateTime(_today.AddDays(-6)), plan.SummedDays);
            Assert.DoesNotContain(DateOnly.FromDateTime(_today.AddDays(-5)), plan.SummedDays);
            Assert.Contains(DateOnly.FromDateTime(_today.AddDays(-4)), plan.SummedDays);
        }
    }

    [Fact]
    public async Task ASnapshotThatLandsOnTheNextDay_AfterTheDayWasBuilt_KeepsTheReplyTheScans()
    {
        /* No interval start: the first snapshot sits on day -6 when the sums are built, and the second lands on day -5 afterwards. */
        var first = _today.AddDays(-6).AddHours(23).AddMinutes(50);
        var service = await OpenAsync(c =>
            Snapshot(c, first, null, "Sales", 77, null, 5, "Adhoc", "select 1 from dbo.Legacy", viaDimension: false, firstExecution: first));
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            Snapshot(c, first.AddMinutes(20), null, "Sales", 77, null, 9, "Adhoc", "select 1 from dbo.Legacy", viaDimension: false, firstExecution: first);
        }

        var start = _today.AddDays(-8).AddHours(12);
        foreach (var database in new[] { "Sales", "Other" })
        {
            var plan = await AssertSameReplyAsync(service, database, start);
            Assert.DoesNotContain(DateOnly.FromDateTime(_today.AddDays(-6)), plan.SummedDays);
            Assert.DoesNotContain(DateOnly.FromDateTime(_today.AddDays(-5)), plan.SummedDays);
            Assert.Contains(DateOnly.FromDateTime(_today.AddDays(-4)), plan.SummedDays);
        }
    }

    /// <summary>
    /// A poll clock that never times out: a writer asks again when the builder's yield raises its wake, or at once when the yield is already
    /// counted (a raise before the writer took its wake is not seen by the wait). <paramref name="asked"/> shows the writer queued after a
    /// failed ask, and <paramref name="onYield"/> runs once, before the writer's next ask, so that ask finds the lock free.
    /// </summary>
    internal sealed class WakeOnlyPollClock(Func<bool> yielded, Action onYield, Task stop, Action asked) : IWritePollClock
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
    internal sealed class PollingWriterRig(DuckDbInitializer store)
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

        /// <summary>Raised by the poll clock when the writer's ask has failed and it is about to wait.</summary>
        internal void WriterAsked() => _writerAsked.Set();

        internal bool WriterHoldsTheLock() => _writerHeld.Wait(Hang);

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

    private void ArchiveNow(DateTime fileDate, int hotDataHours) => ArchiveAsync(fileDate, hotDataHours).GetAwaiter().GetResult();

    /// <summary>
    /// #14023: while a pass builds the newest day, a late snapshot of that day lands and the older days move to the archive. The reads equal
    /// the rows after that pass and after the next, which leaves no day unbuilt.
    /// </summary>
    [Fact]
    public async Task AWriteAndAnArchiveMoveDuringAPass_LeaveTheSumsRight()
    {
        await InitStoreAsync();
        var store = _store!;
        using (store.AcquireReadLock())
        using (var c = store.CreateConnection())
        {
            c.Open();
            SeedDays(c);
        }

        var moved = false;
        await PassAsync(step =>
        {
            if (step == "day texts" && !moved)
            {
                moved = true;
                LandLateRow(1);
                ArchiveNow(DateTime.UtcNow.AddDays(-4), hotDataHours: 4 * 24);
            }
        });

        Assert.True(moved);
        var service = new LocalDataService(store);
        var start = _today.AddDays(-6).AddHours(12);
        foreach (var database in new[] { "Sales", "Other", "Reports" })
        {
            var plan = await AssertSameReplyAsync(service, database, start);
            Assert.DoesNotContain(DateOnly.FromDateTime(_today.AddDays(-1)), plan.SummedDays);
        }

        await PassAsync();

        foreach (var database in new[] { "Sales", "Other", "Reports" })
        {
            var plan = await AssertSameReplyAsync(service, database, start);
            Assert.Equal(5, plan.SummedDays.Count);
        }
    }

    /// <summary>A late snapshot of an interval of a closed day, so the day's file no longer fits its rows.</summary>
    private void LandLateRow(int daysAgo)
    {
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            var hour = _today.AddDays(-daysAgo).AddHours(3);
            Snapshot(c, hour.AddMinutes(55), hour, "Sales", 1, daysAgo * 100L + 3, 40, "Adhoc", "select 1 from dbo.Orders", viaDimension: false);
        }
    }

    /// <summary>A late row of a day and the pass that replaces the day's file, on the caller's thread: a read lock held there is released on it.</summary>
    private void ReplaceDayFile(int daysAgo)
    {
        var old = DayFilePath(daysAgo);
        LandLateRow(daysAgo);
        Assert.Equal(1, PassAsync().GetAwaiter().GetResult().Built);
        Assert.False(File.Exists(old));
    }

    private string DayFilePath(int daysAgo) =>
        ObjectUsageDayFiles.ListServer(_store!.ArchivePath, ServerId).Days.Values
            .Single(f => !f.IsMarker && f.Day == DateOnly.FromDateTime(_today.AddDays(-daysAgo))).Path;

    /// <summary>
    /// True when another thread takes the store's write lock. A read lock held across the caller refuses it until the wait ends, so the
    /// caller's thread stays blocked here and a read held by the caller is released on the thread that took it.
    /// </summary>
    private bool WriteLockIsFree()
        => Task.Run(() =>
        {
            try
            {
                using (_store!.AcquireWriteLock(TimeSpan.FromSeconds(2)))
                {
                    return true;
                }
            }
            catch (StoreLockTimeoutException)
            {
                return false;
            }
        }).GetAwaiter().GetResult();

    private async Task<(string Executions, string References)> ScannedReplyAsync(LocalDataService service, string database, DateTime start)
    {
        var executions = await service.GetObjectExecutionsAsync(ServerId, database, start, null, ObjectUsageDayPlan.None);
        var references = await service.GetObjectReferencesAsync(ServerId, database, start, executions, null, null, ObjectUsageDayPlan.None);
        return (Canon(executions), Canon(references));
    }

    [Fact]
    public async Task BetweenThePlanAndTheReads_NoReadLockIsHeld_SoAWriterGetsIn()
    {
        var service = await OpenAsync();
        var taken = false;

        await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", _today.AddDays(-6).AddHours(12), afterPlan: () =>
        {
            taken = WriteLockIsFree();
            return Task.CompletedTask;
        });

        Assert.True(taken);
    }

    [Fact]
    public async Task BetweenTheExecutionsAndReferencesReads_NoReadLockIsHeld_SoAWriterGetsIn()
    {
        var service = await OpenAsync();
        var taken = false;

        await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", _today.AddDays(-6).AddHours(12), betweenReads: () =>
        {
            taken = WriteLockIsFree();
            return Task.CompletedTask;
        });

        Assert.True(taken);
    }

    [Fact]
    public async Task ADayFileReplacedBetweenThePlanAndTheReads_RunsTheSplitReadAgain_AndTheReplyIsTheScans()
    {
        var service = await OpenAsync();
        var start = _today.AddDays(-6).AddHours(12);
        var fired = 0;

        var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", start, afterPlan: () =>
        {
            if (fired++ == 0)
            {
                ReplaceDayFile(3);
            }

            return Task.CompletedTask;
        });

        Assert.Equal(2, fired);
        Assert.Equal(5, executions.DaySums);
        var scanned = await ScannedReplyAsync(service, "Sales", start);
        Assert.Equal(scanned.Executions, Canon(executions));
        Assert.Equal(scanned.References, Canon(references));
    }

    [Fact]
    public async Task AnArchiveViewChangeBetweenThePlanAndTheReads_RunsTheSplitReadAgain_AndTheReplyIsTheScans()
    {
        var service = await OpenAsync();
        var start = _today.AddDays(-6).AddHours(12);
        var scanned = await ScannedReplyAsync(service, "Sales", start);
        var fired = 0;

        var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", start, afterPlan: () =>
        {
            if (fired++ == 0)
            {
                _store!.BumpArchiveViewGeneration();
            }

            return Task.CompletedTask;
        });

        Assert.Equal(2, fired);
        Assert.Equal(scanned.Executions, Canon(executions));
        Assert.Equal(scanned.References, Canon(references));
    }

    [Fact]
    public async Task APlanThatKeepsChanging_EndsOnTheOneTransactionRead_AndTheReplyIsTheScans()
    {
        var service = await OpenAsync();
        var start = _today.AddDays(-6).AddHours(12);
        var fired = 0;
        var phases = new ReadPhaseSplit();
        var inTheTransaction = TimeSpan.FromMilliseconds(1500);
        var statementReads = 0;
        service.InObjectUsageHoldForTests = (read, _) => statementReads += fired == 3 && read == LocalDataService.ObjectUsageStatementsReadName ? 1 : 0;

        var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", start, phases, afterPlan: () =>
        {
            /* Every try's plan names a file that is gone by the time its reads start: two split tries, then the one-transaction read. */
            ReplaceDayFile(++fired);
            if (fired == 3)
            {
                TestWait.Elapse(inTheTransaction);
            }

            return Task.CompletedTask;
        });

        Assert.Equal(3, fired);
        /* Every day is read from its rows by then, and one statement over several days with their texts can need more memory than DuckDB may take. */
        Assert.True(statementReads >= 3, $"{statementReads} statements read the raw days");
        /* The transaction is one hold, and the slow-read line names it when it is the longest (#14220). */
        var longest = Regex.Match(phases.Describe(phases.Total), @"longest hold (\d+) ms");
        Assert.True(longest.Success && long.Parse(longest.Groups[1].Value, CultureInfo.InvariantCulture) >= inTheTransaction.TotalMilliseconds - 50, longest.Value);
        var scanned = await ScannedReplyAsync(service, "Sales", start);
        Assert.Equal(scanned.Executions, Canon(executions));
        Assert.Equal(scanned.References, Canon(references));
    }

    /// <summary>A collection newer than every stored row of the server: a module run, and a statement that names a table no other row names.</summary>
    private void LandCollection(int serverId)
    {
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            Snapshot(c, _today.AddTicks(10), _today.AddTicks(10), "Sales", 62, 6200, 3, "dbo.LandedProc", "select 1 from dbo.Landed", viaDimension: false, serverId: serverId);
        }
    }

    /// <summary>
    /// A read that takes no sums bounds both reads by the newest collection_time, so a collection that lands between them is in neither and
    /// the reply is the one before it landed (#12648).
    /// </summary>
    [Fact]
    public async Task ACollectionLandingBetweenTheReads_OfAReadWithNoSums_IsInNeitherRead()
    {
        var service = await OpenAsync(build: false);
        var start = _today.AddDays(-6).AddHours(12);
        Assert.False((await service.PlanObjectUsageDaysAsync(ServerId, start)).UsesSums);
        var before = await ScannedReplyAsync(service, "Sales", start);
        var fired = 0;

        var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", start, betweenReads: () =>
        {
            fired++;
            LandCollection(ServerId);
            return Task.CompletedTask;
        });

        Assert.Equal(1, fired);
        Assert.Equal(before.Executions, Canon(executions));
        Assert.Equal(before.References, Canon(references));
        var after = await ScannedReplyAsync(service, "Sales", start);
        Assert.NotEqual(before.Executions, after.Executions);
        Assert.NotEqual(before.References, after.References);
    }

    /// <summary>A server with no row in the window has no newest collection_time, and a collection landing between its reads is still in neither (#12648).</summary>
    [Fact]
    public async Task ACollectionLandingBetweenTheReads_OfAServerWithNoRows_IsInNeitherRead()
    {
        var service = await OpenAsync();
        const int emptyServer = ServerId + 1;
        var start = _today.AddDays(-6).AddHours(12);

        var (executions, references) = await service.ReadObjectUsageStatementsAsync(emptyServer, "Sales", start, betweenReads: () =>
        {
            LandCollection(emptyServer);
            return Task.CompletedTask;
        });

        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            Assert.Equal(1L, CountOf(c, "SELECT COUNT(*) FROM query_store_stats WHERE server_id = $1", emptyServer));
        }

        Assert.Empty(executions.Modules);
        Assert.Null(executions.CoveredToUtc);
        Assert.Empty(references.References);
        Assert.Equal(0L, references.Statements);
    }

    /// <summary>A collection that lands after the plan and before the executions read is in both reads of a read with no sums, so the bound is read after the plan (#12648).</summary>
    [Fact]
    public async Task ACollectionLandingAfterThePlan_OfAReadWithNoSums_IsInBothReads()
    {
        var service = await OpenAsync(build: false);
        var start = _today.AddDays(-6).AddHours(12);
        var before = await ScannedReplyAsync(service, "Sales", start);

        var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", start, afterPlan: () =>
        {
            LandCollection(ServerId);
            return Task.CompletedTask;
        });

        var after = await ScannedReplyAsync(service, "Sales", start);
        Assert.NotEqual(before.References, after.References);
        Assert.Equal(after.Executions, Canon(executions));
        Assert.Equal(after.References, Canon(references));
    }

    /// <summary>One database's batch of a Query Store run stamped <paramref name="at"/>, for a statement and, when it is one, its module.</summary>
    private void LandBatch(DateTime at, string database, long queryId, string module, string text, int serverId = ServerId)
    {
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            Snapshot(c, at, at, database, queryId, queryId * 100, 3, module, text, viaDimension: false, serverId: serverId);
        }
    }

    /// <summary>
    /// A Query Store run commits one batch per database under one stamp, so a batch of a run still writing can land between the two reads
    /// whatever the newest stamp is. The reads leave the run out whole: a late batch of the read database, or of another database whose text
    /// names it, is in neither, and the reply is the one of the rows below the run's stamp (#12648).
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARunStillWriting_HasItsLateBatchInNeitherRead_OfAReadWithNoSums(bool lateBatchIsAnotherDatabase)
    {
        var service = await OpenAsync(build: false);
        var start = _today.AddDays(-6).AddHours(12);
        var stamp = _today.AddTicks(10);
        var before = await ScannedReplyAsync(service, "Sales", start);

        using var run = _store!.QueryStoreRuns.Enter(ServerId, stamp);
        LandBatch(stamp, "Archive", 70, "Adhoc", "select 1 from dbo.EarlyBatch");
        var fired = 0;
        var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", start, betweenReads: () =>
        {
            fired++;
            if (lateBatchIsAnotherDatabase)
            {
                LandBatch(stamp, "Other", 71, "Adhoc", "select 1 from Sales.dbo.LateView");
            }
            else
            {
                LandBatch(stamp, "Sales", 62, "dbo.LandedProc", "select 1 from dbo.Landed");
            }

            return Task.CompletedTask;
        });

        Assert.Equal(1, fired);
        Assert.Equal(before.Executions, Canon(executions));
        Assert.Equal(before.References, Canon(references));
        var after = await ScannedReplyAsync(service, "Sales", start);
        Assert.NotEqual(before.References, after.References);
    }

    /// <summary>
    /// A run that has ended is final: the newest one is in both reads, so the reply does not lag a collection behind when nothing is landing.
    /// Another server's run, older than the stamp, holds nothing back (#12648).
    /// </summary>
    [Fact]
    public async Task TheNewestEndedRun_IsInBothReads_OfAReadWithNoSums_WhateverAnotherServerIsRunning()
    {
        var service = await OpenAsync(build: false);
        var start = _today.AddDays(-6).AddHours(12);
        var stamp = _today.AddTicks(10);
        var before = await ScannedReplyAsync(service, "Sales", start);

        using (_store!.QueryStoreRuns.Enter(ServerId, stamp))
        {
            LandBatch(stamp, "Archive", 70, "Adhoc", "select 1 from dbo.EarlyBatch");
            LandBatch(stamp, "Sales", 62, "dbo.LandedProc", "select 1 from dbo.Landed");
        }

        using var anotherServersRun = _store.QueryStoreRuns.Enter(ServerId + 1, _today);
        var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", start);

        var after = await ScannedReplyAsync(service, "Sales", start);
        Assert.NotEqual(before.Executions, after.Executions);
        Assert.NotEqual(before.References, after.References);
        Assert.Equal(after.Executions, Canon(executions));
        Assert.Equal(after.References, Canon(references));
    }

    /// <summary>A server whose only rows are of a run still writing has nothing final to read: both reads are empty, and neither fails (#12648).</summary>
    [Fact]
    public async Task AServerWhoseOnlyRowsAreOfARunStillWriting_ReadsNothing()
    {
        var service = await OpenAsync();
        const int firstRunServer = ServerId + 2;
        var stamp = _today.AddTicks(10);
        var start = _today.AddDays(-6).AddHours(12);

        using var run = _store!.QueryStoreRuns.Enter(firstRunServer, stamp);
        LandBatch(stamp, "Sales", 62, "dbo.LandedProc", "select 1 from dbo.Landed", firstRunServer);
        var (executions, references) = await service.ReadObjectUsageStatementsAsync(firstRunServer, "Sales", start);

        Assert.Empty(executions.Modules);
        Assert.Null(executions.CoveredToUtc);
        Assert.Empty(references.References);
        Assert.Equal(0L, references.Statements);
    }

    /// <summary>
    /// A Query Store backfill slice is stamped at its slice ceiling, below the newest stamp, so the bound does not leave it out. The slice's
    /// write is marked, and a read it straddles reads again: the reply is the one before the slice or the one after it, never a read of each (#12715).
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ABackfillSliceLandingBetweenTheReads_OfAReadWithNoSums_GivesTheReplyBeforeOrAfter(bool writeUnderWayAtTheStart)
    {
        var service = await OpenAsync(build: false);
        var start = _today.AddDays(-6).AddHours(12);
        var sliceCeiling = _today.AddDays(-2).AddHours(1);
        var before = await ScannedReplyAsync(service, "Sales", start);
        var fired = 0;

        using var underWay = writeUnderWayAtTheStart ? _store!.QueryStoreRuns.BeginWrite(ServerId) : null;
        var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", start, betweenReads: () =>
        {
            if (fired++ == 0)
            {
                using (writeUnderWayAtTheStart ? null : _store!.QueryStoreRuns.BeginWrite(ServerId))
                {
                    LandBatch(sliceCeiling, "Sales", 62, "dbo.LandedProc", "select 1 from dbo.Landed");
                }
            }

            return Task.CompletedTask;
        });

        var after = await ScannedReplyAsync(service, "Sales", start);
        Assert.NotEqual(before.Executions, after.Executions);
        Assert.NotEqual(before.References, after.References);
        var asBefore = Canon(executions) == before.Executions && Canon(references) == before.References;
        var asAfter = Canon(executions) == after.Executions && Canon(references) == after.References;
        Assert.True(asBefore || asAfter);
    }

    /// <summary>A delete of the server's Query Store rows under the write lock, between the reads, leaves the reply as it was before the delete or as it is after it (#12715).</summary>
    [Fact]
    public async Task ADeleteOfQueryStoreRowsBetweenTheReads_OfAReadWithNoSums_GivesTheReplyBeforeOrAfter()
    {
        var service = await OpenAsync(build: false);
        var start = _today.AddDays(-6).AddHours(12);
        LandBatch(_today.AddDays(-2).AddHours(1), "Sales", 62, "dbo.LandedProc", "select 1 from dbo.Landed");
        var before = await ScannedReplyAsync(service, "Sales", start);
        var fired = 0;

        var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", start, betweenReads: () =>
        {
            if (fired++ == 0)
            {
                using (_store!.AcquireWriteLock(TimeSpan.FromSeconds(2)))
                using (var c = _store.CreateConnection())
                {
                    c.Open();
                    Run(c, "DELETE FROM query_store_stats WHERE server_id = $1 AND query_id = 62", ServerId);
                    _store.QueryStoreRuns.NoteWriteToAllServers();
                }
            }

            return Task.CompletedTask;
        });

        var after = await ScannedReplyAsync(service, "Sales", start);
        Assert.NotEqual(before.Executions, after.Executions);
        Assert.NotEqual(before.References, after.References);
        var asBefore = Canon(executions) == before.Executions && Canon(references) == before.References;
        var asAfter = Canon(executions) == after.Executions && Canon(references) == after.References;
        Assert.True(asBefore || asAfter);
    }

    /// <summary>
    /// A run stamped below the newest stamp (a clock set back) that enters after the bound is read, lands a batch between the two reads and ends
    /// is in the second read only unless the read runs again. The reply is the one before the run or the one after it, never a read of each (#12715).
    /// </summary>
    [Fact]
    public async Task ARunBelowTheNewestStampEnteringBetweenTheReads_OfAReadWithNoSums_GivesTheReplyBeforeOrAfter()
    {
        var service = await OpenAsync(build: false);
        var start = _today.AddDays(-6).AddHours(12);
        var stamp = _today.AddDays(-2).AddHours(1);
        var before = await ScannedReplyAsync(service, "Sales", start);
        var fired = 0;

        var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", start, betweenReads: () =>
        {
            if (fired++ == 0)
            {
                using (_store!.QueryStoreRuns.Enter(ServerId, stamp))
                {
                    LandBatch(stamp, "Sales", 62, "dbo.LandedProc", "select 1 from dbo.Landed");
                }
            }

            return Task.CompletedTask;
        });

        var after = await ScannedReplyAsync(service, "Sales", start);
        Assert.NotEqual(before.Executions, after.Executions);
        Assert.NotEqual(before.References, after.References);
        var asBefore = Canon(executions) == before.Executions && Canon(references) == before.References;
        var asAfter = Canon(executions) == after.Executions && Canon(references) == after.References;
        Assert.True(asBefore || asAfter);
    }

    /// <summary>
    /// A run stamped above the newest stamp that enters and lands its first batch between the bound's two reads is not in the reply: the
    /// entering run moves the write count, the read runs again, and the second bound sits below the run's stamp (#12715).
    /// </summary>
    [Fact]
    public async Task ARunEnteringAndLandingABatchBetweenTheBoundReads_OfAReadWithNoSums_LeavesTheBatchOutOfTheReply()
    {
        var service = await OpenAsync(build: false);
        var start = _today.AddDays(-6).AddHours(12);
        var stamp = _today.AddTicks(10);
        var before = await ScannedReplyAsync(service, "Sales", start);
        var fired = 0;
        IDisposable? run = null;

        try
        {
            var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", start, betweenBoundReads: () =>
            {
                if (fired++ == 0)
                {
                    run = _store!.QueryStoreRuns.Enter(ServerId, stamp);
                    LandBatch(stamp, "Sales", 62, "dbo.LandedProc", "select 1 from dbo.Landed");
                }

                return Task.CompletedTask;
            });

            Assert.Equal(2, fired);
            Assert.Equal(before.Executions, Canon(executions));
            Assert.Equal(before.References, Canon(references));
            var after = await ScannedReplyAsync(service, "Sales", start);
            Assert.NotEqual(before.Executions, after.Executions);
            Assert.NotEqual(before.References, after.References);
        }
        finally
        {
            run?.Dispose();
        }
    }

    /// <summary>
    /// A writer that lands a row of a summed day after the plan leaves the plan as it was, so the write count is what runs
    /// the read again (#12496): a run that was writing before the read and ends, a backfill slice, and a rewrite of the rows.
    /// </summary>
    [Theory]
    [InlineData("run already writing")]
    [InlineData("backfill slice")]
    [InlineData("write to every server")]
    public async Task AWriterThatChangesASummedDaysRowsAfterThePlan_RunsTheReadAgain(string writer)
    {
        var service = await OpenAsync();
        var start = _today.AddDays(-6).AddHours(12);
        var day = _today.AddDays(-3);
        var stamp = _today.AddHours(1);
        var before = await ScannedReplyAsync(service, "Sales", start);
        using var run = writer == "run already writing" ? _store!.QueryStoreRuns.Enter(ServerId, stamp) : null;
        var fired = 0;

        var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", start, afterPlan: () =>
        {
            if (fired++ == 0)
            {
                using (writer == "backfill slice" ? _store!.QueryStoreRuns.BeginWrite(ServerId) : null)
                {
                    LandBatch(stamp, day.AddHours(3));
                }

                if (writer == "write to every server")
                {
                    _store!.QueryStoreRuns.NoteWriteToAllServers();
                }

                run?.Dispose();
            }

            return Task.CompletedTask;
        });

        Assert.Equal(2, fired);
        var after = await ScannedReplyAsync(service, "Sales", start);
        Assert.NotEqual(before.References, after.References);
        Assert.Equal(after.Executions, Canon(executions));
        Assert.Equal(after.References, Canon(references));

        void LandBatch(DateTime at, DateTime intervalStart)
        {
            using (_store!.AcquireReadLock())
            using (var c = _store.CreateConnection())
            {
                c.Open();
                Snapshot(c, at, intervalStart, "Sales", 1, 303, 400, "Adhoc", "select 1 from dbo.Orders", viaDimension: false);
            }
        }
    }

    /// <summary>A run that was writing before the read and ends once the bound is read changes nothing the read took, so the read runs once (#12496).</summary>
    [Fact]
    public async Task ARunThatEndsAfterTheBound_DoesNotRunTheReadAgain()
    {
        var service = await OpenAsync();
        var start = _today.AddDays(-6).AddHours(12);
        var expected = await ScannedReplyAsync(service, "Sales", start);
        var run = _store!.QueryStoreRuns.Enter(ServerId, _today.AddHours(1));
        var plans = 0;

        var (executions, references) = await service.ReadObjectUsageStatementsAsync(
            ServerId, "Sales", start,
            afterPlan: () =>
            {
                plans++;
                return Task.CompletedTask;
            },
            betweenReads: () =>
            {
                run.Dispose();
                return Task.CompletedTask;
            });

        Assert.Equal(1, plans);
        Assert.Equal(expected.Executions, Canon(executions));
        Assert.Equal(expected.References, Canon(references));
    }

    /// <summary>
    /// A late snapshot of a summed day, collected after midnight, lands after the plan, and a pass replaces the day's file between the two
    /// reads. The executions read took the old sums, so the reply must not join them to the references of the new ones.
    /// </summary>
    [Fact]
    public async Task ASummedDayRebuiltBetweenTheReads_RunsTheSplitReadAgain_AndTheReplyKeepsItsExecutions()
    {
        var service = await OpenAsync();
        var start = _today.AddDays(-6).AddHours(12);
        var day = _today.AddDays(-3);
        var fired = 0;
        var rebuilt = false;

        var (executions, references) = await service.ReadObjectUsageStatementsAsync(
            ServerId, "Sales", start,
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
                }

                return Task.CompletedTask;
            },
            betweenReads: async () =>
            {
                if (!rebuilt)
                {
                    rebuilt = true;
                    Assert.Equal(1, (await PassAsync()).Built);
                }
            });

        Assert.Equal(2, fired);
        var scanned = await ScannedReplyAsync(service, "Sales", start);
        Assert.Equal(scanned.Executions, Canon(executions));
        Assert.Equal(scanned.References, Canon(references));
    }

    /// <summary>
    /// A collection that lands during the read, with rows past every raw range (a day with no rows before, or a day whose newest row is the
    /// range's upper bound), is outside both reads' raw predicate, so the read does not run again and the reply is the one before it landed.
    /// Only the covered-to end and the count of days with data move, since both read every stored row from the window start. The rows sit
    /// ticks after the day's midnight, so they are never ahead of the clock at any hour.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ACollectionLandingPastTheRawRangesDuringTheRead_DoesNotRunTheReadAgain(bool todayHasRows)
    {
        var service = await OpenAsync(c =>
        {
            if (todayHasRows)
            {
                Snapshot(c, _today.AddTicks(10), _today.AddTicks(10), "Sales", 61, 6100, 3, "Adhoc", "select 1 from dbo.Today", viaDimension: false);
            }
        });
        var start = _today.AddDays(-6).AddHours(12);
        var beforeExecutions = await service.GetObjectExecutionsAsync(ServerId, "Sales", start, null, ObjectUsageDayPlan.None);
        var beforeReferences = await service.GetObjectReferencesAsync(ServerId, "Sales", start, beforeExecutions, null, null, ObjectUsageDayPlan.None);
        var fired = 0;

        var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", start, afterPlan: () =>
        {
            fired++;
            using (_store!.AcquireReadLock())
            using (var c = _store.CreateConnection())
            {
                c.Open();
                Snapshot(c, _today.AddTicks(20), _today.AddTicks(20), "Sales", 61, 6100 + fired, 4, "Adhoc", "select 1 from dbo.Today", viaDimension: false);
            }

            return Task.CompletedTask;
        });

        Assert.Equal(1, fired);
        Assert.True(executions.CoveredToUtc > beforeExecutions.CoveredToUtc, "the landed collection was not in the read's window");
        var daysWithData = beforeExecutions.DaysWithData + (todayHasRows ? 0 : 1);
        Assert.Equal(Canon(beforeExecutions with { CoveredToUtc = executions.CoveredToUtc, DaysWithData = daysWithData }), Canon(executions));
        Assert.Equal(Canon(beforeReferences with { CoveredToUtc = references.CoveredToUtc, DaysWithData = daysWithData }), Canon(references));
    }

    /// <summary>
    /// A budgeted writer queued behind another reader when the executions read starts stays queued through the first yield and takes the
    /// lock at the yield after that read, so it holds the lock before the references read opens. The writer's wake frees it only then.
    /// </summary>
    [Fact]
    public async Task AWriterQueuedDuringTheExecutionsRead_HoldsTheLockBeforeTheReferencesReadOpens()
    {
        var service = await OpenAsync();
        var store = _store!;
        store.WriteLockParkTail = DuckDbInitializer.DefaultWriteLockParkTail;
        store.NotesNoMeasuredReadHoldForTests = true;
        var rig = new PollingWriterRig(store);
        /* Yields counted before the read (a parallel class's polling writer during the open's build) are not this read's. */
        var baseline = store.PollingWriterYieldCountForTests;
        store.WritePollClockForTests = new WakeOnlyPollClock(() => store.PollingWriterYieldCountForTests > baseline + 1, rig.ReleaseOtherReader, rig.Stop, rig.WriterAsked);
        var queued = false;
        var heldBeforeReferences = false;
        try
        {
            await service.ReadObjectUsageStatementsAsync(
                ServerId, "Sales", _today.AddDays(-6).AddHours(12),
                afterPlan: () =>
                {
                    if (!queued)
                    {
                        rig.StartWriterBehindAnotherReader();
                        queued = true;
                    }

                    return Task.CompletedTask;
                },
                betweenReads: () =>
                {
                    heldBeforeReferences = rig.WriterHoldsTheLock();
                    return Task.CompletedTask;
                });
        }
        finally
        {
            rig.Finish();
        }

        Assert.Null(rig.WriterFailure);
        Assert.True(heldBeforeReferences, "the writer did not hold the lock before the references read opened");
    }

    [Fact]
    public async Task ADayThatLosesRowsToTheRetentionPurge_IsReadFromItsRows_AndTheReplyStaysTheScans()
    {
        await InitStoreAsync();

        /* One snapshot of day -6 goes into an archive file old enough for the retention purge. */
        var gone = _today.AddDays(-6).AddHours(10);
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            Snapshot(c, gone, gone, "Sales", 31, 631, 40, "Adhoc", "select 1 from dbo.Gone", viaDimension: false);
        }

        await ArchiveAsync(DateTime.UtcNow.AddMonths(-4), hotDataHours: 5 * 24);
        using (_store.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            SeedDays(c);
        }

        await ArchiveAsync(DateTime.UtcNow.AddDays(-4), hotDataHours: 4 * 24);
        await PassAsync();
        var service = new LocalDataService(_store);

        var start = _today.AddDays(-8);
        var before = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Contains(DateOnly.FromDateTime(_today.AddDays(-6)), before.SummedDays);

        var deleted = await new RetentionService(_store.ArchivePath).CleanupOldArchivesAndRefreshViewsAsync(_store);
        Assert.True(deleted > 0, "the purge must remove the old archive file");

        foreach (var database in new[] { "Sales", "Other" })
        {
            var plan = await AssertSameReplyAsync(service, database, start);
            Assert.DoesNotContain(DateOnly.FromDateTime(_today.AddDays(-6)), plan.SummedDays);
            Assert.Contains(DateOnly.FromDateTime(_today.AddDays(-5)), plan.SummedDays);
        }
    }

    [Theory]
    [InlineData(-1)]
    [InlineData(1)]
    [InlineData(3)]
    [InlineData(5)]
    public async Task ASnapshotWithNoStartOfASummedInterval_OnAnotherDay_KeepsThatDayOutOfTheSums_AndTheReplyStaysTheScans(int daysAfter)
    {
        /* The interval starts on day -5, which is built. Its later snapshot has no interval start and is placed by its collection time, however far from day -5. */
        var started = _today.AddDays(-5).AddHours(3);
        var service = await OpenAsync(c =>
            Snapshot(c, started.AddMinutes(10), started, "Sales", 77, 555, 5, "Adhoc", "select 1 from dbo.Legacy", viaDimension: false));
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            var late = _today.AddDays(-5 + daysAfter).AddHours(3).AddMinutes(50);
            Snapshot(c, late, null, "Sales", 77, 555, 9, "Adhoc", "select 1 from dbo.Legacy", viaDimension: false, firstExecution: started);
        }

        var start = _today.AddDays(-8).AddHours(12);
        foreach (var database in new[] { "Sales", "Other" })
        {
            var plan = await AssertSameReplyAsync(service, database, start);
            Assert.DoesNotContain(DateOnly.FromDateTime(_today.AddDays(-5)), plan.SummedDays);
            Assert.Contains(DateOnly.FromDateTime(_today.AddDays(-7)), plan.SummedDays);
        }
    }

    [Fact]
    public async Task ASnapshotWithNoStartOfAnotherInterval_DoesNotKeepACleanDayOutOfTheSums()
    {
        /* Day -5 is whole and built. The same statement has other intervals whose snapshots have no start, on each of the five days after it. */
        var started = _today.AddDays(-5).AddHours(3);
        var service = await OpenAsync(c =>
        {
            Snapshot(c, started.AddMinutes(10), started, "Sales", 77, 555, 5, "Adhoc", "select 1 from dbo.Legacy", viaDimension: false);
            for (var after = 1; after <= 5; after++)
            {
                var at = _today.AddDays(-5 + after).AddHours(4);
                Snapshot(c, at, null, "Sales", 77, 555 + after, 3, "Adhoc", "select 1 from dbo.Legacy", viaDimension: false, firstExecution: at);
            }
        });

        var start = _today.AddDays(-8).AddHours(12);
        foreach (var database in new[] { "Sales", "Other" })
        {
            var plan = await AssertSameReplyAsync(service, database, start);
            Assert.Contains(DateOnly.FromDateTime(_today.AddDays(-5)), plan.SummedDays);
            Assert.DoesNotContain(DateOnly.FromDateTime(_today.AddDays(-4)), plan.SummedDays);
        }
    }

    private static long CountOf(DuckDBConnection connection, string sql, params object[] values)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        foreach (var value in values)
        {
            command.Parameters.Add(new DuckDBParameter { Value = value });
        }

        return Convert.ToInt64(command.ExecuteScalar(), CultureInfo.InvariantCulture);
    }

    private static (DateTime Day, DateTime MinCt, DateTime MaxCt, bool Summed) PlanDay(DateTime day, bool summed) =>
        (day, day.AddHours(1), day.AddHours(2), summed);

    [Fact]
    public void AWindowWithMoreRawRangesThanTheLimit_ReadsEveryRow_AndOneAtTheLimitStillUsesSums()
    {
        var start = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Unspecified);
        List<(DateTime Day, DateTime MinCt, DateTime MaxCt, bool Summed)> Days(int ranges)
        {
            var days = new List<(DateTime Day, DateTime MinCt, DateTime MaxCt, bool Summed)>();
            for (var i = 0; i < ranges; i++)
            {
                days.Add(PlanDay(start.AddDays(i * 2), summed: true));
                days.Add(PlanDay(start.AddDays(i * 2 + 1), summed: false));
            }

            return days;
        }

        Assert.True(ObjectUsageDayPlan.BuildPlan(Days(ObjectUsageDayPlan.MaxRawRanges)).UsesSums);
        Assert.Same(ObjectUsageDayPlan.None, ObjectUsageDayPlan.BuildPlan(Days(ObjectUsageDayPlan.MaxRawRanges + 1)));
    }

    [Fact]
    public void ManyRawDaysBesideEachOther_AreOneRange_AndTheWindowUsesSums()
    {
        var start = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Unspecified);
        var days = Enumerable.Range(0, 61).Select(i => PlanDay(start.AddDays(i), summed: i >= 44)).ToList();

        var plan = ObjectUsageDayPlan.BuildPlan(days);

        Assert.Equal(17, plan.SummedDays.Count);
        var range = Assert.Single(plan.RawRanges);
        Assert.Equal((days[0].MinCt, days[43].MaxCt), range);
    }

    [Fact]
    public async Task MoreOldRawDaysThanTheRangeLimit_BesideEachOther_LeaveTheNewerDaysOnTheSums()
    {
        var service = await OpenAsync();

        /* Twenty older days written after the build, so they have rows and no sums. */
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            for (var d = 10; d <= 29; d++)
            {
                var at = _today.AddDays(-d).AddHours(4);
                Snapshot(c, at, at, "Sales", 1, d * 100L + 4, 5, "Adhoc", "select 1 from dbo.Orders", viaDimension: false);
            }
        }

        var plan = await AssertSameReplyAsync(service, "Sales", _today.AddDays(-31).AddHours(12));

        Assert.All(Enumerable.Range(1, 9), d => Assert.Contains(DateOnly.FromDateTime(_today.AddDays(-d)), plan.SummedDays));
    }

    [Fact]
    public async Task ALateRowOfAnOldDay_CollectedInTheRecentDays_GetsThatDayRebuiltByTheNextPass()
    {
        var service = await OpenAsync();
        var oldDay = _today.AddDays(-6);
        var start = _today.AddDays(-8).AddHours(12);
        Assert.Contains(DateOnly.FromDateTime(oldDay), (await service.PlanObjectUsageDaysAsync(ServerId, start)).SummedDays);

        /* The interval starts on day -6 and the snapshot is collected on day -1. */
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            Snapshot(c, _today.AddDays(-1).AddHours(4), oldDay.AddHours(20), "Sales", 62, 662, 12, "Adhoc", "select 1 from dbo.Late", viaDimension: false);
        }

        Assert.DoesNotContain(DateOnly.FromDateTime(oldDay), (await service.PlanObjectUsageDaysAsync(ServerId, start)).SummedDays);

        Assert.Equal(1, (await PassAsync()).Built);
        foreach (var database in new[] { "Sales", "Other" })
        {
            var plan = await AssertSameReplyAsync(service, database, start);
            Assert.Contains(DateOnly.FromDateTime(oldDay), plan.SummedDays);
        }
    }

    [Fact]
    public async Task AStandaloneReadWithNoPlan_ReadsTheRows_EvenWhenADayFileHoldsDifferentSums()
    {
        var service = await OpenAsync();
        var start = _today.AddDays(-6).AddHours(12);
        var scanned = await service.GetObjectExecutionsAsync(ServerId, "Sales", start, null, ObjectUsageDayPlan.None);

        /* The sums of day -2 under the name of day -3: the read that takes the files shows it. */
        File.Copy(DayFilePath(2), DayFilePath(3), overwrite: true);

        var plan = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Contains(DateOnly.FromDateTime(_today.AddDays(-3)), plan.SummedDays);
        Assert.NotEqual(Canon(scanned), Canon(await service.GetObjectExecutionsAsync(ServerId, "Sales", start, null, plan)));

        var standaloneExecutions = await service.GetObjectExecutionsAsync(ServerId, "Sales", start);
        Assert.Equal(Canon(scanned), Canon(standaloneExecutions));

        var scannedReferences = await service.GetObjectReferencesAsync(ServerId, "Sales", start, scanned, null, null, ObjectUsageDayPlan.None);
        var standaloneReferences = await service.GetObjectReferencesAsync(ServerId, "Sales", start, scanned);
        Assert.Equal(Canon(scannedReferences), Canon(standaloneReferences));
    }

    /// <summary>A clock that moves a fixed step at every reading, so a pass spends its budget by the days it starts and never by wall time.</summary>
    internal sealed class SteppedTime(TimeSpan step) : TimeProvider
    {
        private long _ticks;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp() => _ticks += step.Ticks;
    }
}
