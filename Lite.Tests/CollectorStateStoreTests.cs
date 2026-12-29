/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data;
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
/// Real-DuckDB pins for the per-server collector state store (#1962) — the seam between the runner and
/// Lite's store, which neither the collector-definition tests (they stop at the generated SQL and the
/// context) nor the schema tests (they stop at the DDL) reach.
///
/// <para>What makes this worth a real database: the store is what turns default_trace_events' rollover
/// comparison from a guess into a fact ACROSS RESTARTS, and the failure modes all live in SQL, not in
/// C# — an upsert that throws on the second cycle instead of replacing (the path changes on every
/// rollover, so the very first rollover would start failing), state that leaks between servers (one
/// server's rollover would silence another's), and a read that cannot see what the write stored. Every
/// one of those is invisible to a mocked store, and each would degrade silently: the collector keeps
/// working, it just quietly re-reads the whole rollover set forever, or quietly skips a file's events.</para>
/// </summary>
public sealed class CollectorStateStoreTests : IClassFixture<SharedDuckDbFixture>
{
    private const string Collector = "default_trace_events";
    private const string Key = DefaultTraceEventsCollector.LastTraceFilePathStateKey;

    private readonly DuckDbInitializer _duckDb;
    private readonly StateStore _store;

    public CollectorStateStoreTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
        _store = new StateStore(fixture.DuckDb);
    }

    /// <summary>Exposes the runner's protected state accessors; only <c>_duckDb</c> is exercised.</summary>
    internal sealed class StateStore(DuckDbInitializer duckDb)
        : RemoteCollectorService(duckDb, serverManager: null!, scheduleManager: null!)
    {
        public Task<Dictionary<string, string>> LoadAsync(int serverId, string collector) =>
            GetCollectorStateAsync(serverId, collector, CancellationToken.None);

        public Task SaveAsync(int serverId, string collector, IReadOnlyDictionary<string, string> state) =>
            SaveCollectorStateAsync(serverId, collector, state, CancellationToken.None);

        public Task RetireAsync(int serverId, string database, DateTime from, DateTime to) =>
            RetireDugHoleRangeAsync(serverId, database, from, to, floorUtc: from, CancellationToken.None);
    }

    private static Dictionary<string, string> Path(string value) =>
        new() { [Key] = value };

    [Fact]
    public async Task TheRunner_SavesWhatACollectorSets_AndHandsItToTheNextRun()
    {
        const string trace = @"S:\Log\log_766.trc";
        var ct = TestContext.Current.CancellationToken;
        var configDir = Directory.CreateTempSubdirectory("LiteTests_").FullName;
        try
        {
            var servers = new ServerManager(configDir);
            var server = new ServerConnection { ServerName = "state-host", DisplayName = "state-host" };
            servers.AddServer(server);
            var service = new RemoteCollectorService(_duckDb, servers, new ScheduleManager(configDir));

            var boundPaths = new List<object?>();
            service.ServerReaderOverrideForTests = query =>
            {
                boundPaths.Add(query.Parameters.Single(p => p.Name == "@last_trace_path").Value);

                /* No events, then the trailing row that names the running trace file. */
                var results = new DataSet();
                results.Tables.Add().Columns.Add("event_time", typeof(DateTime));
                var tail = results.Tables.Add();
                tail.Columns.Add("path", typeof(string));
                tail.Rows.Add(trace);
                return results.CreateDataReader();
            };

            await service.RunCollectorDefinitionAsync(DefaultTraceEventsCollector.Instance, server, ct);
            await service.RunCollectorDefinitionAsync(DefaultTraceEventsCollector.Instance, server, ct);

            Assert.Equal(new object?[] { null, trace }, boundPaths);
        }
        finally
        {
            Directory.Delete(configDir, recursive: true);
        }
    }

    /// <summary>
    /// Makes every budgeted wait for the write lock run out at once: another thread takes a read as the writer starts its wait and ends it when the
    /// writer has given up. The read is open for that moment only, so a writer another test class has parked on the process-wide lock
    /// cannot get between it and a read of this test. Each look at the clock is an hour later.
    /// </summary>
    internal sealed class BusyAtTheAsk : IWritePollClock, IDisposable
    {
        private readonly DuckDbInitializer _duckDb;
        private readonly IWritePollClock _shipped;
        private readonly object _gate = new();
        private long _now;
        private ManualResetEventSlim? _release;
        private Thread? _reader;
        private bool _parked;

        internal BusyAtTheAsk(DuckDbInitializer duckDb)
        {
            _duckDb = duckDb;
            _shipped = duckDb.WritePollClockForTests;
            duckDb.WritePollClockForTests = this;
            duckDb.WriterParkedForTests = () =>
            {
                lock (_gate)
                {
                    WaitsThatRanOut++;
                    _parked = true;
                }
            };
        }

        internal int WaitsThatRanOut { get; private set; }

        public long NowTicks()
        {
            lock (_gate)
            {
                if (_parked)
                {
                    _parked = false;
                    EndRead();
                }
                else if (_reader is null)
                {
                    StartRead();
                }

                return _now += 3600 * System.Diagnostics.Stopwatch.Frequency;
            }
        }

        public void WaitForWakeOrTime(Task wake, TimeSpan duration)
        {
        }

        private void StartRead()
        {
            var release = _release = new ManualResetEventSlim(false);
            var held = new ManualResetEventSlim(false);
            _reader = new Thread(() =>
            {
                using (_duckDb.AcquireReadLock())
                {
                    held.Set();
                    release.Wait(TimeSpan.FromSeconds(60));
                }
            })
            { IsBackground = true };
            _reader.Start();
            held.Wait(TimeSpan.FromSeconds(60));
        }

        private void EndRead()
        {
            _release?.Set();
            _reader?.Join(TimeSpan.FromSeconds(60));
            _reader = null;
        }

        public void Dispose()
        {
            _duckDb.WriterParkedForTests = null;
            _duckDb.WritePollClockForTests = _shipped;
            lock (_gate)
            {
                EndRead();
            }
        }
    }

    /// <summary>
    /// #14023: two state writes run out of time. The next pass stores the first one's state, the close of the app the second one's, and the trace
    /// hands every event of the one tick again on each read, so state that was lost would show as an event stored twice.
    /// </summary>
    [Fact]
    public async Task AStateWriteThatRanOutOfTime_IsStoredLater_AndNoEventIsStoredTwiceOrMissed()
    {
        var ct = TestContext.Current.CancellationToken;
        var tick = DateTime.SpecifyKind(DateTime.UtcNow.Date.AddHours(-1), DateTimeKind.Unspecified);
        var configDir = Directory.CreateTempSubdirectory("LiteTests_").FullName;
        try
        {
            var servers = new ServerManager(configDir);
            var server = new ServerConnection { ServerName = "state-host", DisplayName = "state-host" };
            servers.AddServer(server);
            var serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
            var events = 0;
            RemoteCollectorService Start() => new(_duckDb, servers, new ScheduleManager(configDir))
            {
                ServerReaderOverrideForTests = _ => TraceOf(++events, tick),
            };

            async Task PassWithABusyLockAsync(RemoteCollectorService service)
            {
                using var busy = new BusyAtTheAsk(_duckDb);
                await service.RunCollectorDefinitionAsync(DefaultTraceEventsCollector.Instance, server, ct);
                Assert.Equal(1, busy.WaitsThatRanOut);
            }

            var first = Start();
            await PassWithABusyLockAsync(first);
            Assert.Empty(await _store.LoadAsync(serverId, Collector));

            await first.RunCollectorDefinitionAsync(DefaultTraceEventsCollector.Instance, server, ct);
            Assert.EndsWith(":1,2", (await _store.LoadAsync(serverId, Collector))[DefaultTraceEventsCollector.WatermarkTickSequencesStateKey], StringComparison.Ordinal);

            await PassWithABusyLockAsync(first);
            Assert.True(await first.SaveUnsavedCollectorStateAsync(TimeSpan.FromMinutes(2), ct));

            await Start().RunCollectorDefinitionAsync(DefaultTraceEventsCollector.Instance, server, ct);

            Assert.Equal(new long[] { 1, 2, 3, 4 }, await StoredSequencesAsync(serverId));
        }
        finally
        {
            Directory.Delete(configDir, recursive: true);
        }
    }

    /// <summary>#14023: a hole whose write ran out of time is dug and retired before the retry. The retry must not bring it back.</summary>
    [Fact]
    public async Task AHoleStillInMemory_StaysGone_WhenItWasRetiredBeforeItsWrite()
    {
        const string holeKey = QueryStoreBackfillState.HoleKeyPrefix + "Sales";
        var to = DateTime.UtcNow.Date;
        var from = to.AddHours(-3);
        using (var busy = new BusyAtTheAsk(_duckDb))
        {
            await _store.SaveAsync(1, QueryStoreBackfillState.StateCollectorName, new Dictionary<string, string> { [holeKey] = QueryStoreBackfillState.EncodeHole(from, to) });
            Assert.Equal(1, busy.WaitsThatRanOut);
        }

        Assert.True((await _store.LoadAsync(1, QueryStoreBackfillState.StateCollectorName)).ContainsKey(holeKey));

        await _store.RetireAsync(1, "Sales", from, to);
        Assert.True(await _store.SaveUnsavedCollectorStateAsync(TimeSpan.FromMinutes(2), TestContext.Current.CancellationToken));

        Assert.False((await _store.LoadAsync(1, QueryStoreBackfillState.StateCollectorName)).ContainsKey(holeKey));
    }

    /// <summary>The trace as the server hands it: events 1 to <paramref name="count"/>, all of one tick, then the running trace's file.</summary>
    private static DataTableReader TraceOf(int count, DateTime tick)
    {
        var results = new DataSet();
        var events = results.Tables.Add();
        foreach (var column in DefaultTraceEventsCollector.Instance.PayloadColumns)
        {
            events.Columns.Add(column.Name, column.Name switch
            {
                "event_time" or "end_time" => typeof(DateTime),
                "event_sequence" => typeof(long),
                _ => typeof(object),
            });
        }

        for (var sequence = 1; sequence <= count; sequence++)
        {
            var row = events.NewRow();
            row["event_time"] = tick;
            row["event_name"] = "Object:Created";
            row["event_sequence"] = (long)sequence;
            events.Rows.Add(row);
        }

        var tail = results.Tables.Add();
        tail.Columns.Add("path", typeof(string));
        tail.Rows.Add(@"S:\Log\log_766.trc");
        return results.CreateDataReader();
    }

    private async Task<long[]> StoredSequencesAsync(int serverId)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var command = connection.CreateCommand();
        command.CommandText = $"SELECT event_sequence FROM default_trace_events WHERE server_id = {serverId} ORDER BY event_sequence";
        var sequences = new List<long>();
        using var reader = await command.ExecuteReaderAsync(TestContext.Current.CancellationToken);
        while (await reader.ReadAsync(TestContext.Current.CancellationToken))
        {
            sequences.Add(reader.GetInt64(0));
        }

        return sequences.ToArray();
    }

    [Fact]
    public async Task NoStoredState_ReadsEmpty_WhichIsTheFallbackTrigger()
    {
        /* A first run, a host restarted before it could store a path, a store upgraded onto this build.
           The definition binds NULL for @last_trace_path from this, and the query reads the whole
           rollover set — a collector that cannot know what it missed must not assume it missed nothing. */
        Assert.Empty(await _store.LoadAsync(serverId: 1, Collector));
    }

    [Fact]
    public async Task SavedPath_ReadsBackVerbatim()
    {
        await _store.SaveAsync(1, Collector, Path(@"C:\Program Files\Microsoft SQL Server\MSSQL16.MSSQLSERVER\MSSQL\Log\log_766.trc"));

        var state = await _store.LoadAsync(1, Collector);

        Assert.Equal(
            @"C:\Program Files\Microsoft SQL Server\MSSQL16.MSSQLSERVER\MSSQL\Log\log_766.trc",
            state[Key]);
    }

    [Fact]
    public async Task SavingAgain_ReplacesTheValue_BecauseEveryRolloverRewritesIt()
    {
        /* The path changes on EVERY rollover, so an insert that collided instead of replacing would start
           failing at the first rollover — the exact moment the state has to be right. */
        await _store.SaveAsync(1, Collector, Path(@"S:\Log\log_766.trc"));
        await _store.SaveAsync(1, Collector, Path(@"S:\Log\log_767.trc"));

        var state = await _store.LoadAsync(1, Collector);

        Assert.Equal(@"S:\Log\log_767.trc", Assert.Single(state).Value);
    }

    [Fact]
    public async Task StateIsScopedPerServerAndPerCollector()
    {
        /* Servers roll their traces independently; a shared row would let one server's rollover put
           another server onto the wrong arm. */
        await _store.SaveAsync(1, Collector, Path(@"S:\Log\log_766.trc"));
        await _store.SaveAsync(2, Collector, Path(@"T:\Log\log_12.trc"));
        await _store.SaveAsync(1, "some_other_collector", Path(@"S:\Log\other.trc"));

        Assert.Equal(@"S:\Log\log_766.trc", (await _store.LoadAsync(1, Collector))[Key]);
        Assert.Equal(@"T:\Log\log_12.trc", (await _store.LoadAsync(2, Collector))[Key]);
        Assert.Equal(@"S:\Log\other.trc", (await _store.LoadAsync(1, "some_other_collector"))[Key]);
        Assert.Empty(await _store.LoadAsync(3, Collector));
    }

    [Fact]
    public async Task EmptyPendingState_WritesNothing()
    {
        /* Every collector but default_trace_events reaches the save with nothing pending. */
        await _store.SaveAsync(1, "wait_stats", new Dictionary<string, string>());

        Assert.Empty(await _store.LoadAsync(1, "wait_stats"));
    }

    [Fact]
    public async Task RoundTripsTheFullCycleContract_ObservedPathBecomesNextCyclesComparison()
    {
        /* The whole loop, end to end: what ReadAsync records into PendingState is what BuildQuery binds
           as @last_trace_path on the next cycle. */
        var readContext = new CollectorContext
        {
            ServerId = 1,
            ServerName = "test-server",
            CollectionTime = new System.DateTime(2026, 7, 31, 12, 0, 0, System.DateTimeKind.Utc),
            Deltas = new RecordingCollectorDeltaCalculator(),
        };
        readContext.PendingState[Key] = @"S:\Log\log_766.trc";

        await _store.SaveAsync(1, Collector, readContext.PendingState);

        var nextCycle = new CollectorContext
        {
            ServerId = 1,
            ServerName = "test-server",
            CollectionTime = new System.DateTime(2026, 7, 31, 12, 6, 0, System.DateTimeKind.Utc),
            Deltas = new RecordingCollectorDeltaCalculator(),
            State = await _store.LoadAsync(1, Collector),
        };

        var bound = DefaultTraceEventsCollector.Instance.BuildQuery(nextCycle)
            .Parameters
            .Single(p => p.Name == "@last_trace_path");

        Assert.Equal(@"S:\Log\log_766.trc", bound.Value);
    }
}
