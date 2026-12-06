/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common.QueryTags;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.QueryStoreIntervalRetentionTestKit;

namespace Darling.Tests;

/// <summary>
/// #10224: a flush asks the store only about the identities its seen cache does not cover. A second identical flush inside the
/// refresh width writes nothing and reads neither table, a stamp that comes due is written by the flush that finds it due, a
/// flush row that carries what the row lacks takes the full path, a purged identity is inserted again by its next sighting, and the
/// tables after the same flushes equal the ones the uncached statements leave. Driven through the real writer
/// (<see cref="QueryTagSightingWriter.WriteAsync"/>) and the real purge, with the cache's clock a hand-set one so no assertion depends on
/// time passing, and read back from the tables and from <c>pg_stat_user_tables</c>.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. It reaches DARLING_TEST_PG only to create and drop its own databases. */
public sealed class QueryTagSightingsSeenCacheLiveTests
{
    private const int Server = 7;

    private static readonly TimeSpan PastBackdateAndWidth = QueryTagSightingWriter.ReSightingBackdate + QueryTagSightingWriter.ReSightingRefreshWidth;

    private static string KeyOf(int i) => "0x" + i.ToString("X8", CultureInfo.InvariantCulture);

    /// <summary>A clock the test advances by hand: the cache never reads the machine's.</summary>
    private sealed class HandClock : TimeProvider
    {
        private long _ticks;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp() => Interlocked.Read(ref _ticks);

        public void Advance(TimeSpan by) => Interlocked.Add(ref _ticks, by.Ticks);
    }

    private static List<QueryTagSightingWriter.CollapsedSighting> Rows(int from, int to, bool withText, bool withObject)
    {
        var sightings = Enumerable.Range(from, to - from + 1)
            .Select(i => new QueryTagSighting(
                QueryTagKeyKind.Hash,
                KeyOf(i),
                "Sales",
                withObject && i % 2 == 0 ? new QueryTagObject("Sales", "dbo", "Proc" + i) : null,
                "App",
                "svc",
                "H1",
                withText ? "select " + i : null))
            .ToList();
        var rows = QueryTagSightingWriter.Collapse(Server, sightings);
        QueryTagSightingWriter.SortByIdentity(rows);
        return rows;
    }

    private static Task<int> FlushAsync(string connectionString, List<QueryTagSightingWriter.CollapsedSighting> rows, QueryTagSightingSeenCache? seen, CancellationToken ct) =>
        FlushAsyncCore(connectionString, rows, seen, ct);

    /* Each flush uses a data source of its own and disposes it, so its backend has exited and reported its counters before they are read.
       #10321: the data source names its sessions like the service's, because the writer's rename to its own session name only applies to a
       source that already carries the service prefix. The test's connection string names none, so without this the backend wait below
       matched no session, ended at once, and counted the first flush's scans after the second flush's "before" reading. */
    private static async Task<int> FlushAsyncCore(string connectionString, List<QueryTagSightingWriter.CollapsedSighting> rows, QueryTagSightingSeenCache? seen, CancellationToken ct)
    {
        var builder = new NpgsqlConnectionStringBuilder(connectionString) { ApplicationName = StoreSessionNames.ServicePrefix };
        await using var postgres = NpgsqlDataSource.Create(builder.ConnectionString);
        return await QueryTagSightingWriter.WriteAsync(postgres, rows, null, ct, seen: seen);
    }

    /// <summary>
    /// Every read the two tables have served: sequential and index scans, together. A flush that sends the store nothing adds none.
    /// A backend reports its counters as it exits, and each flush has disposed its data source, so this waits until the writer's backends
    /// are gone, publishes this connection's own scans (the test's reads) and reads the sum until two reads 200 ms apart agree (#10321),
    /// so a counter still on its way to the shared statistics is not returned half counted. It fails naming the wait that ran out.
    /// </summary>
    private static async Task<long> ScansAsync(NpgsqlConnection store, CancellationToken ct)
    {
        await TestWait.UntilAsync(
            async () => await CountAsync(store, WriterBackendsSql, ct) == 0,
            "the flush's writer sessions to exit (#10321)",
            TimeSpan.FromSeconds(10),
            ct);

        long last = await ReadScansAsync(store, ct);
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
        while (DateTime.UtcNow < deadline)
        {
            await Task.Delay(200, ct);
            long next = await ReadScansAsync(store, ct);
            if (next == last)
            {
                return next;
            }

            last = next;
        }

        Assert.Fail($"the two tables' scan counts did not settle within 5 s (#10321), last read {last}");
        return last;
    }

    private static async Task<long> ReadScansAsync(NpgsqlConnection store, CancellationToken ct)
    {
        await ExecAsync(store, "SELECT pg_stat_force_next_flush()", ct);
        return await CountAsync(
            store,
            "SELECT COALESCE(sum(COALESCE(seq_scan, 0) + COALESCE(idx_scan, 0)), 0) FROM pg_stat_user_tables "
            + "WHERE relid IN ('collect.query_tag_sightings'::regclass, 'collect.query_tag_sighting_stamps'::regclass)",
            ct);
    }

    /* This connection is left out: a base string that already carries the service prefix would name the test's own session too. */
    private static readonly string WriterBackendsSql =
        "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND application_name LIKE '" + StoreSessionNames.ServicePrefix + "%'";

    /// <summary>One line per row with its version (<c>xmin</c>), so an unchanged table reads equal and a rewritten row does not.</summary>
    private static async Task<List<string>> VersionsAsync(NpgsqlConnection store, CancellationToken ct)
    {
        var lines = new List<string>();
        foreach (var sql in new[]
        {
            "SELECT 's|' || key || '|' || xmin::text || '|' || last_seen::text || '|' || seen_count FROM collect.query_tag_sightings ORDER BY key",
            "SELECT 'p|' || key || '|' || xmin::text || '|' || last_seen::text FROM collect.query_tag_sighting_stamps ORDER BY key",
        })
        {
            await using var command = new NpgsqlCommand(sql, store);
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                lines.Add(reader.GetString(0));
            }
        }

        return lines;
    }

    /// <summary>The tables with their times in whole hours behind the clock and no versions, so two stores that took the same flushes compare equal.</summary>
    private static async Task<List<string>> ContentAsync(NpgsqlConnection store, CancellationToken ct)
    {
        var lines = new List<string>();
        foreach (var sql in new[]
        {
            "SELECT 's|' || server_id || '|' || key_kind || '|' || key || '|' || COALESCE(database_name, '~') || '|' || COALESCE(object_name, '~') || '|' || COALESCE(application_name, '~')"
            + " || '|' || COALESCE(login_name, '~') || '|' || COALESCE(host_name, '~') || '|' || COALESCE(text_sample, '~') || '|' || seen_count"
            + " || '|' || round(extract(epoch FROM now() - last_seen) / 3600)::int || '|' || round(extract(epoch FROM now() - first_seen) / 3600)::int"
            + " FROM collect.query_tag_sightings ORDER BY server_id, key_kind, key",
            "SELECT 'p|' || server_id || '|' || key_kind || '|' || key || '|' || round(extract(epoch FROM now() - last_seen) / 3600)::int"
            + " FROM collect.query_tag_sighting_stamps ORDER BY server_id, key_kind, key",
        })
        {
            await using var command = new NpgsqlCommand(sql, store);
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                lines.Add(reader.GetString(0));
            }
        }

        return lines;
    }

    private static string BackdateSql { get; } = string.Create(
        CultureInfo.InvariantCulture, $"interval '{(long)QueryTagSightingWriter.ReSightingBackdate.TotalSeconds} seconds'");

    [Fact]
    public async Task ASecondIdenticalFlush_InsideTheRefreshWidth_WritesNothing_AndReadsNeitherTable_WhereTheUncachedStatementsProbeEveryRow()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        var cache = new QueryTagSightingSeenCache(new HandClock(), 100_000);
        var rows = Rows(1, 3000, withText: true, withObject: true);

        Assert.Equal(3000, await FlushAsync(scratch.ConnectionString, rows, cache, ct));
        Assert.Equal(3000, cache.Count);
        var versions = await VersionsAsync(store, ct);
        long scansBefore = await ScansAsync(store, ct);

        Assert.Equal(3000, await FlushAsync(scratch.ConnectionString, rows, cache, ct));

        long scansAfter = await ScansAsync(store, ct);
        Assert.True(scansAfter == scansBefore, $"the second flush read the two tables {scansAfter - scansBefore} time(s)");
        Assert.Equal(versions, await VersionsAsync(store, ct));
        Assert.Equal(3000, await CountAsync(store, "SELECT count(*) FROM collect.query_tag_sightings WHERE seen_count = 1 AND last_seen = first_seen", ct));
        Assert.Equal(0, await CountAsync(store, "SELECT count(*) FROM collect.query_tag_sighting_stamps", ct));

        /* The same flush through the uncached statements writes nothing either and probes: this is the waste the cache removes. */
        Assert.Equal(3000, await FlushAsync(scratch.ConnectionString, rows, null, ct));
        long scansUncached = await ScansAsync(store, ct);
        Assert.True(scansUncached > scansAfter, "the uncached flush read neither table");
        Assert.Equal(versions, await VersionsAsync(store, ct));
    }

    [Fact]
    public async Task AStampThatComesDue_IsWrittenByTheFlushThatFindsItDue_ThenTheCacheCoversTheKeyAgain()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        var clock = new HandClock();
        var cache = new QueryTagSightingSeenCache(clock, 100_000);
        var rows = Rows(1, 500, withText: true, withObject: true);
        await FlushAsync(scratch.ConnectionString, rows, cache, ct);

        /* Just inside the entries' end: still covered, so nothing is read and nothing is written. */
        clock.Advance(PastBackdateAndWidth - QueryTagSightingSeenCache.EarlyBy - TimeSpan.FromMinutes(1));
        var versions = await VersionsAsync(store, ct);
        long scans = await ScansAsync(store, ct);
        await FlushAsync(scratch.ConnectionString, rows, cache, ct);
        Assert.Equal(scans, await ScansAsync(store, ct));
        Assert.Equal(versions, await VersionsAsync(store, ct));

        /* Past it, with the store's rows as old as the clock says: the flush finds the stamps due and writes them, and the sighting rows keep their versions. */
        clock.Advance(TimeSpan.FromMinutes(2));
        await ExecAsync(store, $"UPDATE collect.query_tag_sightings SET last_seen = now() - {BackdateSql} - interval '6 hours 1 minute'", ct);
        var sightingVersions = (await VersionsAsync(store, ct)).Where(line => line.StartsWith("s|", StringComparison.Ordinal)).ToList();
        await FlushAsync(scratch.ConnectionString, rows, cache, ct);
        Assert.Equal(500, await CountAsync(store, $"SELECT count(*) FROM collect.query_tag_sighting_stamps WHERE last_seen <= now() - {BackdateSql} AND last_seen > now() - {BackdateSql} - interval '1 minute'", ct));
        Assert.Equal(sightingVersions, (await VersionsAsync(store, ct)).Where(line => line.StartsWith("s|", StringComparison.Ordinal)).ToList());

        /* Moved once: the cache covers the keys again until that stamp is due. */
        var after = await VersionsAsync(store, ct);
        long scansAfterStamp = await ScansAsync(store, ct);
        await FlushAsync(scratch.ConnectionString, rows, cache, ct);
        Assert.Equal(scansAfterStamp, await ScansAsync(store, ct));
        Assert.Equal(after, await VersionsAsync(store, ct));
    }

    [Fact]
    public async Task AFlushRow_ThatCarriesAnObjectNameOrTextSampleTheRowLacks_TakesTheFullPath_AndFillsIt()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        var cache = new QueryTagSightingSeenCache(new HandClock(), 100_000);

        /* The first flush sights keys that have neither: the cache covers them against another flush that has neither. */
        var bare = Rows(1, 100, withText: false, withObject: false);
        await FlushAsync(scratch.ConnectionString, bare, cache, ct);
        Assert.Equal(100, cache.Count);
        long scans = await ScansAsync(store, ct);
        await FlushAsync(scratch.ConnectionString, bare, cache, ct);
        Assert.Equal(scans, await ScansAsync(store, ct));

        /* A flush that carries a text sample and an object name for them does not match the entries: the store fills the rows, as it does uncached. */
        var full = Rows(1, 100, withText: true, withObject: true);
        await FlushAsync(scratch.ConnectionString, full, cache, ct);
        Assert.True(await ScansAsync(store, ct) > scans, "the flush that carried what the rows lacked read neither table");
        Assert.Equal(100, await CountAsync(store, "SELECT count(*) FROM collect.query_tag_sightings WHERE text_sample IS NOT NULL", ct));
        Assert.Equal(50, await CountAsync(store, "SELECT count(*) FROM collect.query_tag_sightings WHERE object_name IS NOT NULL", ct));
        Assert.Equal(100, await CountAsync(store, "SELECT count(*) FROM collect.query_tag_sightings WHERE seen_count = 2", ct));

        /* Filled, the rows are covered again for the same flush. */
        var versions = await VersionsAsync(store, ct);
        long scansFilled = await ScansAsync(store, ct);
        await FlushAsync(scratch.ConnectionString, full, cache, ct);
        Assert.Equal(scansFilled, await ScansAsync(store, ct));
        Assert.Equal(versions, await VersionsAsync(store, ct));
    }

    [Fact]
    public async Task APurgedIdentity_IsInsertedAgain_ByItsNextSighting_BecauseThePurgeClearsTheCache()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var buffer = new QueryTagSightingBuffer(postgres);
        var sightings = Enumerable.Range(1, 200)
            .Select(i => new QueryTagSighting(QueryTagKeyKind.Hash, KeyOf(i), "Sales", null, "App", "svc", "H1", "select " + i))
            .ToList();
        await buffer.AppendAsync(Server, sightings, ct);
        Assert.Equal(200, await buffer.FlushAsync(ct));
        Assert.Equal(200, buffer.Seen.Count);

        /* The rows are far past the horizon, so the pass moves them out of the table. */
        await ExecAsync(store, "UPDATE collect.query_tag_sightings SET last_seen = now() - interval '400 days', first_seen = now() - interval '401 days'", ct);
        await DarlingRetention.PurgeWithPacerAsync(postgres, timescaleAvailable: false, NullLogger.Instance, ct, sightings: buffer);
        Assert.Equal(0, await CountAsync(store, "SELECT count(*) FROM collect.query_tag_sightings", ct));
        Assert.Equal(0, buffer.Seen.Count);

        /* The next sighting finds no entry, probes, and inserts the identities again. */
        await buffer.AppendAsync(Server, sightings, ct);
        Assert.Equal(200, await buffer.FlushAsync(ct));
        Assert.Equal(200, await CountAsync(store, "SELECT count(*) FROM collect.query_tag_sightings WHERE last_seen > now() - interval '5 minutes'", ct));
    }

    [Fact]
    public async Task APurgePass_ThatDoesNotClearTheCache_LeavesTheIdentitiesOut_SoTheClearIsWhatInsertsThemAgain()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var buffer = new QueryTagSightingBuffer(postgres);
        var sightings = Enumerable.Range(1, 50)
            .Select(i => new QueryTagSighting(QueryTagKeyKind.Hash, KeyOf(i), "Sales", null, "App", "svc", "H1", "select " + i))
            .ToList();
        await buffer.AppendAsync(Server, sightings, ct);
        await buffer.FlushAsync(ct);
        await ExecAsync(store, "UPDATE collect.query_tag_sightings SET last_seen = now() - interval '400 days', first_seen = now() - interval '401 days'", ct);

        /* A pass handed no buffer cannot clear it: the held entries still vouch for rows that are gone. */
        await DarlingRetention.PurgeWithPacerAsync(postgres, timescaleAvailable: false, NullLogger.Instance, ct);
        Assert.Equal(0, await CountAsync(store, "SELECT count(*) FROM collect.query_tag_sightings", ct));
        await buffer.AppendAsync(Server, sightings, ct);
        await buffer.FlushAsync(ct);
        Assert.Equal(0, await CountAsync(store, "SELECT count(*) FROM collect.query_tag_sightings", ct));

        buffer.InvalidateSeen();
        await buffer.AppendAsync(Server, sightings, ct);
        await buffer.FlushAsync(ct);
        Assert.Equal(50, await CountAsync(store, "SELECT count(*) FROM collect.query_tag_sightings", ct));
    }

    /// <summary>
    /// A point between a purge pass's two clears of the seen cache. The pass asks the delegate for each collector's retention, and the first
    /// ask after the cache's generation moves is the sightings step's, made after the pass's first clear: it signals <see cref="Reached"/>
    /// and waits for <see cref="Release"/>, so the test sights identities while the pass sits between the clears, and then runs
    /// <c>atRelease</c> inside the pass (it cancels the pass's token or throws). Every other ask answers what the pass uses without a delegate.
    /// </summary>
    private sealed class HeldBetweenTheClears(QueryTagSightingSeenCache seen, Action atRelease, CancellationToken testToken)
    {
        private readonly long _generation = seen.Generation;
        private readonly TaskCompletionSource _reached = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _released = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _held;

        public Task Reached => _reached.Task;

        public void Release() => _released.TrySetResult();

        public int RetentionDaysFor(string collector)
        {
            if (seen.Generation != _generation && Interlocked.Exchange(ref _held, 1) == 0)
            {
                _reached.SetResult();
                _released.Task.Wait(testToken);
                atRelease();
            }

            return CollectorScheduleDefaults.All.TryGetValue(collector, out var schedule) ? schedule.RetentionDays : DarlingRetention.DataRetentionBaseDays;
        }
    }

    private const int LearnedWhileHeld = 40;

    /// <summary>
    /// Runs one purge pass on its own thread, held between its two clears. While it is held the buffer flushes <see cref="LearnedWhileHeld"/>
    /// identities, so the cache learns them after the pass's first clear (the generation it reads has already moved), and then the pass is
    /// released: it runs <paramref name="atRelease"/> and goes on to move the sightings.
    /// </summary>
    private static async Task<Task<PurgeSummary>> RunPassHeldBetweenTheClearsAsync(
        NpgsqlDataSource postgres, NpgsqlConnection store, QueryTagSightingBuffer buffer, ILogger logger, CancellationToken passToken, Action atRelease, CancellationToken testToken)
    {
        var hold = new HeldBetweenTheClears(buffer.Seen, atRelease, testToken);
        var pass = Task.Run(
            () => DarlingRetention.PurgeWithPacerAsync(postgres, timescaleAvailable: false, logger, passToken, hold.RetentionDaysFor, sightings: buffer),
            CancellationToken.None);
        try
        {
            await Task.WhenAny(hold.Reached, pass).WaitAsync(testToken);
            if (!hold.Reached.IsCompleted)
            {
                await pass;
                Assert.Fail("the pass ended without asking for a sightings retention horizon after its first clear");
            }

            var sightings = Enumerable.Range(1, LearnedWhileHeld)
                .Select(i => new QueryTagSighting(QueryTagKeyKind.Hash, KeyOf(i), "Sales", null, "App", "svc", "H1", "select " + i))
                .ToList();
            await buffer.AppendAsync(Server, sightings, testToken);
            Assert.Equal(LearnedWhileHeld, await buffer.FlushAsync(testToken));
            Assert.Equal(LearnedWhileHeld, await CountAsync(store, "SELECT count(*) FROM collect.query_tag_sightings", testToken));
            Assert.Equal(LearnedWhileHeld, buffer.Seen.Count);
        }
        finally
        {
            hold.Release();
        }

        return pass;
    }

    [Fact]
    public async Task APurgePass_ThatCompletes_ClearsTheCacheOfWhatAFlushLearnedWhileTheMoveRan()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var buffer = new QueryTagSightingBuffer(postgres);

        var pass = await RunPassHeldBetweenTheClearsAsync(postgres, store, buffer, NullLogger.Instance, ct, () => { }, ct);

        await pass;
        Assert.Equal(0, buffer.Seen.Count);
    }

    [Fact]
    public async Task APurgePass_CancelledAfterItsFirstClear_StillClearsTheCache_AndTheCancellationReachesTheCaller()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var buffer = new QueryTagSightingBuffer(postgres);
        using var cancelPass = new CancellationTokenSource();

        var pass = await RunPassHeldBetweenTheClearsAsync(postgres, store, buffer, NullLogger.Instance, cancelPass.Token, cancelPass.Cancel, ct);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => pass);
        Assert.Equal(0, buffer.Seen.Count);
    }

    [Fact]
    public async Task APurgePass_ThatFaultsAfterItsFirstClear_StillClearsTheCache_AndKeepsReturningItsSummary()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var buffer = new QueryTagSightingBuffer(postgres);
        var logger = new ListLogger();

        var pass = await RunPassHeldBetweenTheClearsAsync(postgres, store, buffer, logger, ct, () => throw new InvalidOperationException("injected fault between the clears"), ct);

        /* The pass isolates a fault it did not expect: it logs it, records an ERROR run and returns what it purged, so the caller still gets a summary. */
        await pass;
        Assert.Contains("Retention purge failed: injected fault between the clears", logger.Dump(), StringComparison.Ordinal);
        Assert.Equal(0, buffer.Seen.Count);
    }

    [Fact]
    public async Task AFlushThatBeganBeforeAClear_LearnsNothing()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var cache = new QueryTagSightingSeenCache(new HandClock(), 100_000);
        var rows = Rows(1, 20, withText: true, withObject: false);
        await QueryTagSightingWriter.WriteAsync(postgres, rows, null, ct, seen: null);

        await using var connection = await postgres.OpenConnectionAsync(ct);
        long before = cache.Generation;
        cache.Clear();
        await cache.LearnAsync(connection, rows, 0, rows.Count, before, null, ct);
        Assert.Equal(0, cache.Count);

        await cache.LearnAsync(connection, rows, 0, rows.Count, cache.Generation, null, ct);
        Assert.Equal(20, cache.Count);
        Assert.Equal(20, await CountAsync(store, "SELECT count(*) FROM collect.query_tag_sightings", ct));
    }

    [Fact]
    public async Task AfterTheSameFlushes_BothTablesEqualTheOnesTheUncachedStatementsLeave()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var cachedScratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var cachedStore = await OpenStoreAsync(cachedScratch, ct);
        await using var plainScratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var plainStore = await OpenStoreAsync(plainScratch, ct);
        var clock = new HandClock();
        var cache = new QueryTagSightingSeenCache(clock, 100_000);

        async Task BothAsync(List<QueryTagSightingWriter.CollapsedSighting> rows)
        {
            await FlushAsync(cachedScratch.ConnectionString, rows, cache, ct);
            await FlushAsync(plainScratch.ConnectionString, rows, null, ct);
        }

        async Task BothAgeAsync(string interval)
        {
            foreach (var store in new[] { cachedStore, plainStore })
            {
                await ExecAsync(store, $"UPDATE collect.query_tag_sightings SET last_seen = last_seen - interval '{interval}', first_seen = first_seen - interval '{interval}'", ct);
                await ExecAsync(store, $"UPDATE collect.query_tag_sighting_stamps SET last_seen = last_seen - interval '{interval}'", ct);
            }

            clock.Advance(TimeSpan.FromHours(7));
        }

        var bare = Rows(1, 300, withText: false, withObject: false);
        var full = Rows(1, 300, withText: true, withObject: true);
        var more = Rows(1, 400, withText: true, withObject: true);

        await BothAsync(bare);
        await BothAsync(bare);
        await BothAsync(full);
        await BothAsync(more);
        await BothAgeAsync("7 hours");
        await BothAsync(more);
        await BothAsync(more);
        await BothAgeAsync("7 hours");
        await BothAsync(Rows(200, 500, withText: false, withObject: true));
        await BothAsync(more);

        Assert.Equal(await ContentAsync(plainStore, ct), await ContentAsync(cachedStore, ct));
        Assert.True(await CountAsync(cachedStore, "SELECT count(*) FROM collect.query_tag_sighting_stamps", ct) > 0, "no stamp was ever written, so the comparison proves nothing about them");
    }

    [Fact]
    public async Task ACacheAtItsCap_HoldsNoMore_AndEveryRowStillReachesTheStore()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        var cache = new QueryTagSightingSeenCache(new HandClock(), 10);
        var rows = Rows(1, 50, withText: true, withObject: false);

        Assert.Equal(50, await FlushAsync(scratch.ConnectionString, rows, cache, ct));
        Assert.Equal(10, cache.Count);
        Assert.Equal(50, await CountAsync(store, "SELECT count(*) FROM collect.query_tag_sightings", ct));

        /* The 40 identities the cache could not hold are probed again, and the 10 it holds are not. */
        long scans = await ScansAsync(store, ct);
        Assert.Equal(50, await FlushAsync(scratch.ConnectionString, rows, cache, ct));
        Assert.True(await ScansAsync(store, ct) > scans, "the identities past the cap were not probed");
        Assert.Equal(10, cache.Count);
        Assert.Equal(50, await CountAsync(store, "SELECT count(*) FROM collect.query_tag_sightings WHERE seen_count = 1", ct));
    }

    [Fact]
    public void TheIdentityHash_ReadsAMissingFieldAsAnEmptyOne_AndSeparatesEveryPart()
    {
        QueryTagSightingWriter.CollapsedSighting Row(int server, string kind, string key, string? app, string? login, string? host, string? database) =>
            new() { ServerId = server, Kind = kind, Key = key, Application = app, Login = login, Host = host, Database = database, Count = 1 };

        var baseRow = Row(1, "hash", "0xAB", "a", "l", "h", "d");
        Assert.Equal(QueryTagSightingSeenCache.Identify(baseRow), QueryTagSightingSeenCache.Identify(Row(1, "hash", "0xAB", "a", "l", "h", "d")));
        Assert.Equal(
            QueryTagSightingSeenCache.Identify(Row(1, "hash", "0xAB", null, null, null, null)),
            QueryTagSightingSeenCache.Identify(Row(1, "hash", "0xAB", string.Empty, string.Empty, string.Empty, string.Empty)));

        var others = new[]
        {
            Row(2, "hash", "0xAB", "a", "l", "h", "d"),
            Row(1, "object", "0xAB", "a", "l", "h", "d"),
            Row(1, "hash", "0xAC", "a", "l", "h", "d"),
            Row(1, "hash", "0xAB", "b", "l", "h", "d"),
            Row(1, "hash", "0xAB", "a", "m", "h", "d"),
            Row(1, "hash", "0xAB", "a", "l", "i", "d"),
            Row(1, "hash", "0xAB", "a", "l", "h", "e"),
            /* The same characters split differently between neighbours are different identities. */
            Row(1, "hash", "0xAB", "al", string.Empty, "h", "d"),
            Row(1, "hash", "0xAB", "a", "lh", string.Empty, "d"),
        };
        var ids = others.Select(QueryTagSightingSeenCache.Identify).Append(QueryTagSightingSeenCache.Identify(baseRow)).ToList();
        Assert.Equal(ids.Count, ids.Distinct().Count());
    }
}
