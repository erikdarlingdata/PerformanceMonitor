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
using Darling.Tests;
using DuckDB.NET.Data;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #12496: the per-day sums of <c>get_object_usage</c> survive the 512 MB archive-and-reset. The reset moves every hot row into an archive file,
/// which the read views still hold, so a day built before it still equals its rows and is read from its sums again at once.
/// #12536: a pass builds no new day once the sums are past the share of the reset point that the reset keeps them under.
/// </summary>
/* ArchiveAllAndResetAsync touches CollectionResetGate and ArchiveService's static archive lock, both process-wide. */
[Collection("CollectionResetGate")]
public sealed class ObjectUsageDaySumsResetTests : IDisposable
{
    private const int ServerId = 4260;

    private readonly string _root = Path.Combine(Path.GetTempPath(), "pm-daysums-reset-" + Guid.NewGuid().ToString("N")[..8]);
    private readonly DateTime _today = DateTime.SpecifyKind(DateTime.UtcNow.Date, DateTimeKind.Unspecified);
    private DuckDbInitializer? _store;
    private long _nextId = -1;

    public ObjectUsageDaySumsResetTests()
    {
        CollectionResetGate.ResetForTests();
    }

    public void Dispose()
    {
        _store?.Dispose();
        CollectionResetGate.ResetForTests();
        try { Directory.Delete(_root, recursive: true); } catch (IOException) { /* temp */ }
    }

    private void Snapshot(DuckDBConnection connection, DateTime at, long queryId, long executions, string module, int serverId = ServerId)
    {
        using var command = connection.CreateCommand();
        command.CommandText = @"INSERT INTO query_store_stats
            (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, module_name,
             execution_count, last_execution_time, runtime_stats_interval_id, interval_start_time_utc, first_execution_time, query_text)
            VALUES ($1, $2, $3, 'S', 'Sales', $4, 1, 'Regular', $5, $6, $2, $4, $2, $2, 'select 1 from dbo.Orders')";
        foreach (var value in new object[] { _nextId--, at, serverId, queryId, module, executions })
        {
            command.Parameters.Add(new DuckDBParameter { Value = value });
        }

        command.ExecuteNonQuery();
    }

    /// <summary>Adds <paramref name="rows"/> snapshots of another database at <paramref name="at"/>, each its own interval, their collection ids and query ids
    /// starting past <paramref name="idBase"/>. They are of <paramref name="statements"/> statements with distinct texts, by default one each.</summary>
    private void AddFiller(int serverId, DateTime at, int rows, long idBase, int? statements = null)
    {
        using (_store!.AcquireReadLock())
        using (var connection = _store.CreateConnection())
        {
            connection.Open();
            using var filler = connection.CreateCommand();
            filler.CommandText = $@"INSERT INTO query_store_stats
                (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, module_name,
                 execution_count, last_execution_time, runtime_stats_interval_id, interval_start_time_utc, first_execution_time, query_text)
                SELECT -({idBase} + i), $1, $2, 'S', 'Filler', {idBase} + s, 1, 'Regular', 'Adhoc', 1, $1, {idBase} + i, $1, $1,
                       md5('{idBase}-' || s::VARCHAR) || md5('{idBase}+' || s::VARCHAR)
                FROM (SELECT i, i % {statements ?? rows} AS s FROM range({rows}) AS r(i))";
            filler.Parameters.Add(new DuckDBParameter { Value = at });
            filler.Parameters.Add(new DuckDBParameter { Value = serverId });
            filler.ExecuteNonQuery();
        }
    }

    private long CountOf(string sql)
    {
        using (_store!.AcquireReadLock())
        using (var connection = _store.CreateConnection())
        {
            connection.Open();
            using var command = connection.CreateCommand();
            command.CommandText = sql;
            return Convert.ToInt64(command.ExecuteScalar(), System.Globalization.CultureInfo.InvariantCulture);
        }
    }

    /// <summary>Opens a full-store test's store with 16 KB blocks (#12815). The sums are measured in whole blocks. At 256 KB a day of these tests is about one block and
    /// the room SpareShare leaves about five, so the partly filled blocks, laid out differently from run to run, decide which pass removes days.</summary>
    private async Task CreateSmallBlockStoreAsync()
    {
        _store = new DuckDbInitializer(Path.Combine(_root, "monitor.duckdb"));
        await _store.InitializeFromSmallBlockTemplateAsync();
        UseOneTextCompression();
    }

    /// <summary>DuckDB picks FSST or no compression for a text column from a random sample at each CHECKPOINT that writes it, so the same rows can take
    /// many more blocks from one rewrite to the next (#12999). Without FSST that choice is gone. The setting lasts until the store closes.</summary>
    private void UseOneTextCompression() => Run("SET disabled_compression_methods = 'fsst'");

    /// <summary>Six closed days of two statements each, not built into the sums, and <paramref name="fillerRows"/> more statements of another database
    /// on each day (distinct texts, which the reads of these tests leave out and each day's sums take). Returns the window start every read of these tests uses.</summary>
    private async Task<DateTime> SeedSixDaysAsync(int fillerRows = 0)
    {
        Directory.CreateDirectory(_root);
        _store = new DuckDbInitializer(Path.Combine(_root, "monitor.duckdb"));
        await _store.InitializeFromTemplateAsync();
        using (_store.AcquireReadLock())
        using (var connection = _store.CreateConnection())
        {
            connection.Open();
            for (var d = 2; d <= 7; d++)
            {
                var at = _today.AddDays(-d).AddHours(3);
                Snapshot(connection, at, 1, 5 + d, "Adhoc");
                Snapshot(connection, at.AddHours(1), 2, 3 + d, "dbo.OrderProc");
                if (fillerRows > 0)
                {
                    using var filler = connection.CreateCommand();
                    filler.CommandText = $@"INSERT INTO query_store_stats
                        (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, module_name,
                         execution_count, last_execution_time, runtime_stats_interval_id, interval_start_time_utc, first_execution_time, query_text)
                        SELECT -({d} * 10000000 + i), $1, $2, 'S', 'Filler', 1000 + i, 1, 'Regular', 'Adhoc', 1, $1, 1000 + i, $1, $1,
                               md5('{d}-' || i::VARCHAR) || md5('{d}+' || i::VARCHAR)
                        FROM range({fillerRows}) AS r(i)";
                    filler.Parameters.Add(new DuckDBParameter { Value = at.AddHours(2) });
                    filler.Parameters.Add(new DuckDBParameter { Value = ServerId });
                    filler.ExecuteNonQuery();
                }
            }
        }

        return _today.AddDays(-9);
    }

    /// <summary>The six seeded days, built into the sums.</summary>
    private async Task<DateTime> BuildSixDaysAsync()
    {
        var start = await SeedSixDaysAsync();
        var built = await ObjectUsageDaySums.BuildAsync(_store!, logger: null, maxDays: 100, nowUtc: _today.AddHours(12), cancellationToken: TestContext.Current.CancellationToken);
        Assert.Equal(6, built);
        Assert.Equal(6, (await new LocalDataService(_store!).PlanObjectUsageDaysAsync(ServerId, start)).SummedDays.Count);
        return start;
    }

    private async Task ResetFailingToRestoreAsync(string table, ArchiveService? archive = null)
    {
        archive ??= new ArchiveService(_store!, _store!.ArchivePath!, NullLogger<ArchiveService>.Instance);
        ArchiveService.BeforePreservedTableRestoreForTests = t =>
        {
            if (t == table)
            {
                throw new InvalidOperationException("restore failed");
            }
        };
        try
        {
            await archive.ArchiveAllAndResetAsync();
        }
        finally
        {
            ArchiveService.BeforePreservedTableRestoreForTests = null;
        }
    }

    private ArchiveService ArchiveWithResetPoint(double resetMb) =>
        new(_store!, _store!.ArchivePath!, NullLogger<ArchiveService>.Instance) { HotStoreReset = new HotStoreResetLimit(resetMb, "test") };

    /// <summary>The sums tables that have a copy anywhere under the archive folder, the preserve folder of a reset among it.</summary>
    private string[] SumsWithACopyOnDisk() =>
        ObjectUsageDaySums.AllTables.Where(t => Directory.GetFiles(_store!.ArchivePath!, t + ".parquet", SearchOption.AllDirectories).Length > 0).ToArray();

    /// <summary>Runs the reset and returns the sums tables that had a copy when the store was reset and nothing was restored yet.</summary>
    private async Task<string[]> SumsWithACopyAtTheResetAsync(ArchiveService archive)
    {
        string[]? copies = null;
        archive.AfterDatabaseResetForTests = () => copies = SumsWithACopyOnDisk();
        await archive.ArchiveAllAndResetAsync();
        return Assert.IsType<string[]>(copies);
    }

    /// <summary>Adds rows of a server the reads of these tests do not touch, enough to put the store's used blocks well past the sums' blocks, and checkpoints so every segment has its block.</summary>
    private void GrowTheStoreBeyondTheSums()
    {
        using (_store!.AcquireReadLock())
        using (var connection = _store.CreateConnection())
        {
            connection.Open();
            using (var insert = connection.CreateCommand())
            {
                insert.CommandText = @"INSERT INTO query_store_stats
                    (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, module_name,
                     execution_count, last_execution_time, runtime_stats_interval_id, interval_start_time_utc, first_execution_time, query_text)
                    SELECT -(1000000 + i), $1, $2, 'Other', 'Other', i, 1, 'Regular', md5(i::VARCHAR), 1, $1, i, $1, $1, md5((i * 7)::VARCHAR) || md5((i * 13)::VARCHAR)
                    FROM range(60000) AS r(i)";
                insert.Parameters.Add(new DuckDBParameter { Value = _today.AddHours(1) });
                insert.Parameters.Add(new DuckDBParameter { Value = ServerId + 1 });
                insert.ExecuteNonQuery();
            }

            using var checkpoint = connection.CreateCommand();
            checkpoint.CommandText = "CHECKPOINT";
            checkpoint.ExecuteNonQuery();
        }
    }

    /// <summary>The bytes the store's used blocks take, the unit the reset point counts.</summary>
    private long StoreUsedBytes() =>
        CountOf("SELECT (used_blocks * block_size)::BIGINT FROM pragma_database_size() WHERE database_name = current_database()");

    /// <summary>The bytes of the distinct blocks the sums tables' segments and string overflow sit in.</summary>
    private long SumsBlockBytes()
    {
        var blocks = string.Join(" UNION ALL ", ObjectUsageDaySums.AllTables.Select(t =>
            $"SELECT block_id AS b FROM pragma_storage_info('{t}') UNION ALL SELECT unnest(additional_block_ids) FROM pragma_storage_info('{t}')"));
        return CountOf($"SELECT (count(DISTINCT b) * (SELECT block_size FROM pragma_database_size() WHERE database_name = current_database()))::BIGINT FROM ({blocks}) WHERE b >= 0");
    }

    /// <summary>Checkpoints so every segment has its block, then returns the bytes the sums take as the builder counts them.</summary>
    private long CheckpointedSumsBytes()
    {
        using (_store!.AcquireReadLock())
        using (var connection = _store.CreateConnection())
        {
            connection.Open();
            using (var checkpoint = connection.CreateCommand())
            {
                checkpoint.CommandText = "CHECKPOINT";
                checkpoint.ExecuteNonQuery();
            }

            return ObjectUsageDaySums.UsedBytes(connection);
        }
    }

    /// <summary>The removed rows the sums tables still hold in their row groups, whose blocks no CHECKPOINT has freed.</summary>
    private long RemovedRowsStillInTheSums() =>
        CountOf("SELECT (" + string.Join(" + ", ObjectUsageDaySums.AllTables.Select(t =>
            $"(SELECT coalesce(sum(count), 0) FROM pragma_storage_info('{t}') WHERE column_id = 0 AND segment_type <> 'VALIDITY') - (SELECT count(*) FROM {t})")) + ")::BIGINT");

    /// <summary>A reset point whose build target is <paramref name="targetBytes"/>.</summary>
    private static HotStoreResetLimit LimitWithTarget(double targetBytes) =>
        new(targetBytes / ObjectUsageDaySums.BuildTargetBytes(1.0), "test");

    private static HotStoreResetLimit Roomy() => new(HotStoreResetSetting.DefaultMb, "test");

    /// <summary>A reset point so small that any sums are past its target.</summary>
    private static HotStoreResetLimit Tiny() => new(0.0001, "test");

    /// <summary>One pass for a server that was asked about, which may fill the whole target. No CHECKPOINT runs inside it, as the app's
    /// post-collection CHECKPOINT runs between passes.</summary>
    private Task<int> PassAsync(HotStoreResetLimit limit, ILogger? log = null, Action<string>? afterStep = null)
    {
        ObjectUsageDaySums.NoteAsked(_store!, ServerId, _today.AddHours(12));
        return UnaskedPassAsync(limit, log, afterStep);
    }

    private Task<int> UnaskedPassAsync(HotStoreResetLimit limit, ILogger? log = null, Action<string>? afterStep = null, TimeSpan after = default) =>
        ObjectUsageDaySums.BuildAsync(_store!, log, maxDays: 100, nowUtc: _today.AddHours(12) + after, cancellationToken: TestContext.Current.CancellationToken, afterStep: afterStep, resetPoint: limit);

    /// <summary>Passes with ample room and a CHECKPOINT after each, until one builds nothing. Returns the days built.</summary>
    private async Task<int> BuildTheRestWithRoomAsync()
    {
        var built = 0;
        for (var pass = 0; pass < 10; pass++)
        {
            var days = await PassAsync(Roomy());
            _ = CheckpointedSumsBytes();
            if (days == 0)
            {
                break;
            }

            built += days;
        }

        return built;
    }

    /// <summary>The bytes the sums take as the builder counts them, with no CHECKPOINT first.</summary>
    private long SumsBytesAsTheyStand()
    {
        using (_store!.AcquireReadLock())
        using (var connection = _store.CreateConnection())
        {
            connection.Open();
            return ObjectUsageDaySums.UsedBytes(connection);
        }
    }

    private void AddSnapshot(DateTime at, long queryId, long executions, string module)
    {
        using (_store!.AcquireReadLock())
        using (var connection = _store.CreateConnection())
        {
            connection.Open();
            Snapshot(connection, at, queryId, executions, module);
        }
    }

    private void Run(string sql)
    {
        using (_store!.AcquireReadLock())
        using (var connection = _store.CreateConnection())
        {
            connection.Open();
            using var command = connection.CreateCommand();
            command.CommandText = sql;
            command.ExecuteNonQuery();
        }
    }

    /// <summary>Keeps what the log gets: each entry's level and whether it carries the stop line's ResetMb value.</summary>
    private sealed class LevelLog : ILogger
    {
        internal List<LogLevel> Levels { get; } = [];

        /// <summary>The Information entries that carry a <c>ResetMb</c> value, which only the bound's stop line does.</summary>
        internal int StopLines { get; private set; }

        /// <summary>The limit the last stop line named, in MB.</summary>
        internal double? StopLimitMb { get; private set; }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            Levels.Add(logLevel);
            if (logLevel == LogLevel.Information && state is IEnumerable<KeyValuePair<string, object?>> values && values.Any(v => v.Key == "ResetMb"))
            {
                StopLines++;
                StopLimitMb = (double?)values.Single(v => v.Key == "LimitMb").Value;
            }
        }
    }

    private static IEnumerable<(string, long)> ModuleTotals(PerformanceMonitor.Common.ObjectExecutionWindow window) =>
        window.Modules.OrderBy(m => m.ModuleName, StringComparer.Ordinal).Select(m => (m.ModuleName, m.Executions));

    private static IEnumerable<(string, string, long)> ReferenceTotals(PerformanceMonitor.Common.ObjectReferenceWindow window) =>
        window.References.OrderBy(r => r.SchemaName, StringComparer.Ordinal).ThenBy(r => r.ObjectName, StringComparer.Ordinal)
            .Select(r => (r.SchemaName, r.ObjectName, r.Executions));

    /// <summary>Reads the window's modules and references both ways, from every row and from the plan's sums, and asserts the two agree and are not empty.</summary>
    private async Task AssertReadEqualsScanAsync(LocalDataService service, DateTime start, ObjectUsageDayPlan plan, int serverId = ServerId)
    {
        var scanned = await service.GetObjectExecutionsAsync(serverId, "Sales", start, null, ObjectUsageDayPlan.None);
        var read = await service.GetObjectExecutionsAsync(serverId, "Sales", start, null, plan);
        Assert.NotEmpty(read.Modules);
        Assert.Equal(ModuleTotals(scanned), ModuleTotals(read));

        var scannedReferences = await service.GetObjectReferencesAsync(serverId, "Sales", start, scanned, null, null, ObjectUsageDayPlan.None);
        var readReferences = await service.GetObjectReferencesAsync(serverId, "Sales", start, scanned, null, null, plan);
        Assert.NotEmpty(readReferences.References);
        Assert.Equal(ReferenceTotals(scannedReferences), ReferenceTotals(readReferences));
    }

    [Fact]
    public async Task DaysBuiltBeforeTheHotStoreReset_AreReadFromTheirSumsAfterIt_WithoutAnotherPass()
    {
        var start = await BuildSixDaysAsync();
        var service = new LocalDataService(_store!);
        var before = await service.PlanObjectUsageDaysAsync(ServerId, start);
        var statementRows = CountOf("SELECT count(*) FROM object_usage_day_statements");
        Assert.True(statementRows > 0);

        await new ArchiveService(_store!, _store!.ArchivePath!, NullLogger<ArchiveService>.Instance).ArchiveAllAndResetAsync();
        Assert.Equal(0L, CountOf("SELECT count(*) FROM query_store_stats"));

        /* No pass has run since the reset: the days are summed from the restored tables, once each. */
        var after = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Equal(before.SummedDays, after.SummedDays);
        Assert.Equal(statementRows, CountOf("SELECT count(*) FROM object_usage_day_statements"));
        var scanned = await service.GetObjectExecutionsAsync(ServerId, "Sales", start, null, ObjectUsageDayPlan.None);
        var summed = await service.GetObjectExecutionsAsync(ServerId, "Sales", start, null, after);
        Assert.NotEmpty(summed.Modules);
        Assert.Equal(ModuleTotals(scanned), ModuleTotals(summed));
    }

    [Fact]
    public async Task SumsPastTheShareOfTheResetPoint_AreNotKeptThroughTheReset_AndTheReadEqualsTheScan()
    {
        var start = await BuildSixDaysAsync();
        var service = new LocalDataService(_store!);
        Assert.All(ObjectUsageDaySums.AllTables, t => Assert.True(CountOf($"SELECT count(*) FROM {t}") > 0));

        /* A reset point this small puts the blocks the sums take past the share, so the reset writes no copy of them. */
        Assert.Empty(await SumsWithACopyAtTheResetAsync(ArchiveWithResetPoint(0.0001)));
        Assert.Equal(0L, CountOf("SELECT count(*) FROM query_store_stats"));

        /* The catalog goes with the sums it vouches for, so no day is read from sums that are gone. */
        Assert.All(ObjectUsageDaySums.AllTables, t => Assert.Equal(0L, CountOf($"SELECT count(*) FROM {t}")));
        var plan = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Empty(plan.SummedDays);
        await AssertReadEqualsScanAsync(service, start, plan);
    }

    [Fact]
    public async Task SumsUnderTheShareOfTheResetPoint_AreKeptThroughTheReset_AndTheReadsStayOnThem()
    {
        var start = await BuildSixDaysAsync();
        var service = new LocalDataService(_store!);
        var tables = ObjectUsageDaySums.AllTables.ToDictionary(t => t, t => CountOf($"SELECT count(*) FROM {t}"));
        Assert.All(tables.Values, rows => Assert.True(rows > 0));

        /* Every copy exists between the reset and the restore, which is what makes the search of the past-the-share test mean something. */
        Assert.Equal(ObjectUsageDaySums.AllTables.Length, (await SumsWithACopyAtTheResetAsync(ArchiveWithResetPoint(HotStoreResetSetting.DefaultMb))).Length);
        Assert.Equal(0L, CountOf("SELECT count(*) FROM query_store_stats"));

        foreach (var (table, rows) in tables)
        {
            Assert.Equal(rows, CountOf($"SELECT count(*) FROM {table}"));
        }

        var plan = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Equal(6, plan.SummedDays.Count);
        await AssertReadEqualsScanAsync(service, start, plan);
    }

    [Fact]
    public async Task SumsWithinTheShareOfAStorePastIt_AreKeptThroughTheReset_AndTheReadsStayOnThem()
    {
        var start = await BuildSixDaysAsync();
        var service = new LocalDataService(_store!);
        var tables = ObjectUsageDaySums.AllTables.ToDictionary(t => t, t => CountOf($"SELECT count(*) FROM {t}"));
        Assert.All(tables.Values, rows => Assert.True(rows > 0));
        GrowTheStoreBeyondTheSums();

        /* The reset point's share lies between the sums' blocks and the store's used blocks: the sums are within it and the store is past it,
           so only a measure of the sums' own blocks keeps them. */
        var sumsBytes = SumsBlockBytes();
        var storeBytes = StoreUsedBytes();
        Assert.True(sumsBytes > 0);
        Assert.True(storeBytes > 2 * sumsBytes, $"the store takes {storeBytes} bytes and the sums {sumsBytes}");
        var resetMb = (sumsBytes + storeBytes) / 2.0 / ArchiveService.ObjectUsageSumsResetShare / (1024.0 * 1024.0);

        Assert.Equal(ObjectUsageDaySums.AllTables.Length, (await SumsWithACopyAtTheResetAsync(ArchiveWithResetPoint(resetMb))).Length);
        Assert.Equal(0L, CountOf("SELECT count(*) FROM query_store_stats"));

        foreach (var (table, rows) in tables)
        {
            Assert.Equal(rows, CountOf($"SELECT count(*) FROM {table}"));
        }

        var plan = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Equal(6, plan.SummedDays.Count);
        await AssertReadEqualsScanAsync(service, start, plan);
    }

    [Fact]
    public async Task APassStopsBeforeTheSumsPassTheTarget_EvenWhenNoCheckpointRunsBetweenItsDays()
    {
        var start = await SeedSixDaysAsync();

        /* The sums are empty, so the pass has no size to project from and builds one new day. */
        Assert.Equal(1, await PassAsync(Roomy()));
        var oneDay = CheckpointedSumsBytes();
        Assert.True(oneDay > 0);

        /* A target with room for one more day of that size and not two: the pass builds one and stops, though its own days are in no measure yet. */
        Assert.Equal(1, await PassAsync(LimitWithTarget(2.05 * oneDay)));

        var service = new LocalDataService(_store!);
        var plan = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Equal(new[] { DateOnly.FromDateTime(_today.AddDays(-2)), DateOnly.FromDateTime(_today.AddDays(-3)) }, plan.SummedDays.OrderByDescending(d => d));
        await AssertReadEqualsScanAsync(service, start, plan);
    }

    [Fact]
    public async Task AServerNobodyAskedAbout_StopsAtHalfOfTheTarget_AndGetsADayOnceAskedAbout()
    {
        var start = await SeedSixDaysAsync();
        var log = new LevelLog();
        Assert.Equal(1, await UnaskedPassAsync(Roomy()));
        var limit = LimitWithTarget(2.05 * CheckpointedSumsBytes());

        /* The target has room for a second day, and half of it has not. */
        Assert.Equal(0, await UnaskedPassAsync(limit, log));
        Assert.Equal(1, log.StopLines);

        Assert.Equal(1, await PassAsync(limit, log));

        var service = new LocalDataService(_store!);
        var plan = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Equal(2, plan.SummedDays.Count);
        await AssertReadEqualsScanAsync(service, start, plan);
    }

    [Fact]
    public async Task FromEmptySums_TheFirstPassBuildsOneNewDay_AndEachLaterPassBuildsNoMoreNewDaysThanTheCatalogHolds()
    {
        var start = await SeedSixDaysAsync();

        Assert.Equal(1, await PassAsync(Roomy()));
        Assert.Equal(1L, CountOf("SELECT count(*) FROM object_usage_day_catalog"));

        /* The target has room for the other five at the measured size, yet a pass builds at most as many new days as the catalog holds. */
        Assert.True(CheckpointedSumsBytes() > 0);
        Assert.Equal(1, await PassAsync(Roomy()));
        Assert.True(CheckpointedSumsBytes() > 0);
        Assert.Equal(2, await PassAsync(Roomy()));
        Assert.True(CheckpointedSumsBytes() > 0);
        Assert.Equal(2, await PassAsync(Roomy()));

        var service = new LocalDataService(_store!);
        var plan = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Equal(6, plan.SummedDays.Count);
        await AssertReadEqualsScanAsync(service, start, plan);
    }

    /// <summary>One pass, the days it built and whether it asked to run again after the next CHECKPOINT (#12772).</summary>
    private async Task<(int Built, bool AfterMeasure)> CappedPassAsync(HotStoreResetLimit limit, Action<string>? afterStep = null)
    {
        var afterMeasure = false;
        var built = await ObjectUsageDaySums.BuildAsync(
            _store!, logger: null, maxDays: 100, nowUtc: _today.AddHours(12), cancellationToken: TestContext.Current.CancellationToken,
            resetPoint: limit, afterStep: afterStep, moreDueAfterMeasure: () => afterMeasure = true);
        return (built, afterMeasure);
    }

    private Task<bool> SumsAreInFileAsync() =>
        ObjectUsageDaySums.SumsAreInFileAsync(_store!, logger: null, TestContext.Current.CancellationToken);

    [Fact]
    public async Task PassesTheDayCapEnded_RunAgainOnceACheckpointWritesTheSums_UntilEveryDayIsBuilt()
    {
        await SeedSixDaysAsync(fillerRows: 20000);
        var lastRun = DateTime.UtcNow;

        var (built, afterMeasure) = await CappedPassAsync(Roomy());
        var total = built;
        for (var pass = 0; pass < 6 && afterMeasure; pass++)
        {
            _ = CheckpointedSumsBytes();
            Assert.True(await SumsAreInFileAsync());
            Assert.True(await CollectionBackgroundService.ObjectUsageDaySumsIsDueAsync(
                _store!, logger: null, lastRun, afterMeasure, lastRun.AddMinutes(1), TestContext.Current.CancellationToken));
            (built, afterMeasure) = await CappedPassAsync(Roomy());
            total += built;
        }

        Assert.Equal(6, total);
        Assert.False(afterMeasure);
    }

    [Fact]
    public async Task ACappedPassWithNoCheckpointSince_IsNotDueUntilItsInterval()
    {
        await SeedSixDaysAsync();
        var lastRun = DateTime.UtcNow;
        var interval = CollectionBackgroundService.ObjectUsageDaySumsInterval;
        Task<bool> Due(bool afterMeasure, DateTime now) => CollectionBackgroundService.ObjectUsageDaySumsIsDueAsync(
            _store!, logger: null, lastRun, afterMeasure, now, TestContext.Current.CancellationToken);

        Assert.Equal((1, true), await CappedPassAsync(Roomy()));
        Assert.False(await SumsAreInFileAsync());
        Assert.False(await Due(true, lastRun.AddMinutes(1)));
        Assert.True(await Due(true, lastRun + interval));

        /* A CHECKPOINT alone is not enough: the pass must have asked. */
        _ = CheckpointedSumsBytes();
        Assert.False(await Due(false, lastRun.AddMinutes(1)));
        Assert.True(await Due(true, lastRun.AddMinutes(1)));
    }

    private Task<bool> DueAfterACappedPassAsync()
    {
        var lastRun = DateTime.UtcNow;
        return CollectionBackgroundService.ObjectUsageDaySumsIsDueAsync(
            _store!, logger: null, lastRun, true, lastRun.AddMinutes(1), TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task ACappedPassWhoseDaysAddNoBlock_IsDueAfterACheckpoint_AndGetsTheLargerCap()
    {
        await SeedSixDaysAsync();
        using (_store!.AcquireReadLock())
        using (var connection = _store.CreateConnection())
        {
            connection.Open();
            for (var d = 8; d <= 30; d++)
            {
                Snapshot(connection, _today.AddDays(-d).AddHours(3), 1, 1, "Adhoc");
            }
        }

        for (var pass = 0; pass < 2; pass++)
        {
            Assert.Equal((1, true), await CappedPassAsync(Roomy()));
            _ = CheckpointedSumsBytes();
        }

        Assert.Equal((2, true), await CappedPassAsync(Roomy()));

        /* The pass's two days fit in blocks already in use, so the CHECKPOINT leaves the block count as it was. */
        var before = SumsBytesAsTheyStand();
        Assert.Equal(before, CheckpointedSumsBytes());

        Assert.True(await DueAfterACappedPassAsync());
        Assert.Equal((4, true), await CappedPassAsync(Roomy()));
    }

    [Fact]
    public async Task ACheckpointBeforeACappedPassReturns_LeavesTheNextPassDue_WithTheLargerCap()
    {
        await SeedSixDaysAsync();
        Assert.Equal((1, true), await CappedPassAsync(Roomy()));
        _ = CheckpointedSumsBytes();

        var checkpoints = 0;
        Assert.Equal((1, true), await CappedPassAsync(Roomy(), step =>
        {
            if (step == "day catalog")
            {
                checkpoints++;
                _ = CheckpointedSumsBytes();
            }
        }));
        Assert.Equal(1, checkpoints);

        Assert.True(await DueAfterACappedPassAsync());
        Assert.Equal((2, true), await CappedPassAsync(Roomy()));
    }

    [Fact]
    public async Task APassTheSizeTargetHeldBack_DoesNotAskToRunAfterAMeasure()
    {
        await SeedSixDaysAsync(fillerRows: 20000);
        Assert.Equal(1, await PassAsync(Roomy()));
        _ = CheckpointedSumsBytes();
        Assert.Equal(1, await PassAsync(Roomy()));
        var twoDays = CheckpointedSumsBytes();

        /* A cap of two days and room for one more: the pass builds one, the size target holds the next and the cap the rest. */
        Assert.Equal((1, false), await CappedPassAsync(LimitWithTarget(twoDays * 1.75)));
    }

    [Fact]
    public async Task APassTheDayCapEnded_AsksToRunAfterAMeasure_ThoughADayOfAServerNobodyReadIsHeldBack()
    {
        _ = await SeedSixDaysAsync();
        await ObjectUsageDaySums.BuildAsync(
            _store!, logger: null, maxDays: 100, nowUtc: _today.AddHours(12), cancellationToken: TestContext.Current.CancellationToken);
        var limit = LimitWithTarget(1.9 * CheckpointedSumsBytes());
        ObjectUsageDaySums.NoteAsked(_store!, ServerId, _today.AddHours(12));

        /* The sums fill more than half of the target. The other server's day is held at that half, and the cap of six leaves one of the seven older days. */
        using (_store!.AcquireReadLock())
        using (var connection = _store.CreateConnection())
        {
            connection.Open();
            Snapshot(connection, _today.AddDays(-3).AddHours(3), 1, 1, "Adhoc", ServerId + 1);
            for (var d = 40; d <= 46; d++)
            {
                Snapshot(connection, _today.AddDays(-d).AddHours(3), 1, 1, "Adhoc");
            }
        }

        Assert.Equal((6, true), await CappedPassAsync(limit));
    }

    [Fact]
    public async Task SumsThePassesBuiltAfterAReset_AreKeptByTheNextReset_AndTheReadEqualsTheScan()
    {
        var start = await SeedSixDaysAsync(fillerRows: 20000);
        Assert.Equal(1, await PassAsync(Roomy()));
        Assert.True(CheckpointedSumsBytes() > 0);
        Assert.Equal(5, await BuildTheRestWithRoomAsync());
        var full = CheckpointedSumsBytes();

        /* A reset point whose share is 0.6 of the six days' sums: the reset drops them, and the days are due again. */
        var resetMb = full * 0.6 / ArchiveService.ObjectUsageSumsResetShare / (1024.0 * 1024.0);
        Assert.Empty(await SumsWithACopyAtTheResetAsync(ArchiveWithResetPoint(resetMb)));
        Assert.All(ObjectUsageDaySums.AllTables, t => Assert.Equal(0L, CountOf($"SELECT count(*) FROM {t}")));

        /* Passes with a CHECKPOINT between them and none between their days build until the target and stop. How many days fit
           depends on the sums tables' fixed block cost against one day's bytes (#12701). */
        var limit = new HotStoreResetLimit(resetMb, "test");
        var built = 0;
        var last = 0;
        for (var pass = 0; pass < 4; pass++)
        {
            last = await PassAsync(limit);
            built += last;
            _ = CheckpointedSumsBytes();
        }

        Assert.InRange(built, 1, 5);
        Assert.Equal(0, last);
        var kept = CheckpointedSumsBytes();
        Assert.True(ObjectUsageDaySums.WithinResetShare(kept, resetMb), $"the sums take {kept} bytes of a share of {full * 0.6}");

        /* The next reset has a hot row to archive, finds the sums within the share it keeps them under, and copies every table. */
        AddSnapshot(_today.AddHours(1), 9, 1, "Adhoc");
        var tables = ObjectUsageDaySums.AllTables.ToDictionary(t => t, t => CountOf($"SELECT count(*) FROM {t}"));
        Assert.Equal(ObjectUsageDaySums.AllTables.Length, (await SumsWithACopyAtTheResetAsync(ArchiveWithResetPoint(resetMb))).Length);
        foreach (var (table, rows) in tables)
        {
            Assert.Equal(rows, CountOf($"SELECT count(*) FROM {table}"));
        }

        var service = new LocalDataService(_store!);
        var plan = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Equal(built, plan.SummedDays.Count);
        await AssertReadEqualsScanAsync(service, start, plan);
    }

    [Fact]
    public async Task AtTheBound_ACatalogedDayWhoseRowsChangedWithoutGrowingIsRebuilt_AGrownOneKeepsItsSumsUnread_AndNewDaysStayUnbuilt()
    {
        var start = await SeedSixDaysAsync();
        Assert.Equal(1, await PassAsync(Roomy()));
        var oneDay = CheckpointedSumsBytes();
        Assert.True(oneDay > 0);

        /* A second day is built before the bound tightens, so the reads below mix a summed day with the rows of the day under test. */
        Assert.Equal(1, await PassAsync(LimitWithTarget(2.05 * oneDay)));
        Assert.True(CheckpointedSumsBytes() > 0);
        var other = DateOnly.FromDateTime(_today.AddDays(-3));

        /* A row of the built day changes in place, so its sums no longer match its rows while its row count stays. */
        var built = _today.AddDays(-2);
        var from = built.ToString("yyyy-MM-dd", System.Globalization.CultureInfo.InvariantCulture);
        var to = built.AddDays(1).ToString("yyyy-MM-dd", System.Globalization.CultureInfo.InvariantCulture);
        Run($"UPDATE query_store_stats SET execution_count = execution_count + 4, module_name = 'dbo.ReportProc' WHERE server_id = {ServerId} AND query_id = 2 "
            + $"AND collection_time >= TIMESTAMP '{from} 00:00:00' AND collection_time < TIMESTAMP '{to} 00:00:00'");

        /* The sums are past the target, so no new day is built, and the built day is rebuilt. */
        Assert.Equal(1, await PassAsync(Tiny()));
        Assert.Equal(2L, CountOf("SELECT count(*) FROM object_usage_day_catalog"));

        var service = new LocalDataService(_store!);
        var plan = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Equal(new[] { DateOnly.FromDateTime(built), other }, plan.SummedDays.OrderByDescending(d => d));
        await AssertReadEqualsScanAsync(service, start, plan);
        var summed = await service.GetObjectExecutionsAsync(ServerId, "Sales", start, null, plan);
        Assert.Contains(summed.Modules, m => m.ModuleName == "dbo.ReportProc");

        /* A late row grows the day, so its rebuild does not fit the target and waits: the day keeps its sums, and the read takes it from its rows. */
        AddSnapshot(built.AddHours(5), 3, 4, "dbo.LateProc");
        Assert.Equal(0, await PassAsync(Tiny()));
        Assert.Equal(0L, CountOf("SELECT count(*) FROM object_usage_day_statements WHERE query_id = 3"));
        Assert.Equal(2L, CountOf("SELECT count(*) FROM object_usage_day_catalog WHERE usable"));

        var stale = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Equal(new[] { other }, stale.SummedDays);
        await AssertReadEqualsScanAsync(service, start, stale);
        var read = await service.GetObjectExecutionsAsync(ServerId, "Sales", start, null, stale);
        Assert.Contains(read.Modules, m => m.ModuleName == "dbo.LateProc");
    }

    [Fact]
    public async Task ALargeServersNewDay_IsHeldBackByItsOwnRows_WhenASmallServersDaySetTheMeasure()
    {
        const int Large = ServerId + 2;
        Directory.CreateDirectory(_root);
        _store = new DuckDbInitializer(Path.Combine(_root, "monitor.duckdb"));
        await _store.InitializeFromTemplateAsync();
        using (_store.AcquireReadLock())
        using (var connection = _store.CreateConnection())
        {
            connection.Open();
            Snapshot(connection, _today.AddDays(-2).AddHours(3), 1, 7, "Adhoc");
            Snapshot(connection, _today.AddDays(-2).AddHours(4), 2, 5, "dbo.OrderProc");
            Snapshot(connection, _today.AddDays(-35).AddHours(3), 1, 8, "Adhoc", Large);
        }

        AddFiller(Large, _today.AddDays(-35).AddHours(5), 20000, 900_000_000);
        /* Both servers were asked about, so each may fill the whole target. */
        ObjectUsageDaySums.NoteAsked(_store, Large, _today.AddHours(12));
        var start = _today.AddDays(-9);

        /* The small server's day is in the last 30 days and the large one's is older (#12565), so it is the day built from empty sums and the one the measure holds. */
        Assert.Equal(1, await PassAsync(Roomy()));
        Assert.Equal(1L, CountOf($"SELECT count(*) FROM object_usage_day_catalog WHERE server_id = {ServerId}"));
        var oneDay = CheckpointedSumsBytes();
        Assert.True(oneDay > 0);

        /* A target with room for one more day the size of the measured one: the large server's day is far larger, so it waits. */
        Assert.Equal(0, await PassAsync(LimitWithTarget(2.05 * oneDay)));
        Assert.Equal(0L, CountOf($"SELECT count(*) FROM object_usage_day_catalog WHERE server_id = {Large}"));

        /* A target with room for its rows builds it. */
        Assert.Equal(1, await PassAsync(LimitWithTarget(20000.0 * oneDay)));
        Assert.Equal(1L, CountOf($"SELECT count(*) FROM object_usage_day_catalog WHERE server_id = {Large}"));

        var service = new LocalDataService(_store);
        var plan = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Equal(new[] { DateOnly.FromDateTime(_today.AddDays(-2)) }, plan.SummedDays);
        await AssertReadEqualsScanAsync(service, start, plan);
    }

    [Fact]
    public async Task ManyRebuildsAtTheBound_StopBeforeTheTarget_AndTheDaysLeftAreReadFromTheirRows()
    {
        var start = await SeedSixDaysAsync(fillerRows: 2000);
        Assert.Equal(1, await PassAsync(Roomy()));
        Assert.True(CheckpointedSumsBytes() > 0);
        Assert.Equal(5, await BuildTheRestWithRoomAsync());
        var six = CheckpointedSumsBytes();

        /* Every day's rows double, so each rebuild grows the sums by about a sixth of the measure, and a target 0.4 of it past the measure has room for two. */
        for (var d = 2; d <= 7; d++)
        {
            AddFiller(ServerId, _today.AddDays(-d).AddHours(5), 2000, 500_000_000L + d * 100_000L);
        }

        Assert.Equal(2, await PassAsync(LimitWithTarget(1.4 * six)));
        Assert.Equal(2L, CountOf("SELECT count(*) FROM object_usage_day_catalog WHERE row_count = 4002"));

        var service = new LocalDataService(_store!);
        var plan = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Equal(2, plan.SummedDays.Count);
        await AssertReadEqualsScanAsync(service, start, plan);
    }

    [Fact]
    public async Task ACheckpointBetweenTwoHoldsOfAPass_LeavesItsLaterDayOutOfTheNextMeasure_AndTheNextPassBuildsNoNewDayPastTheTarget()
    {
        var start = await SeedSixDaysAsync(fillerRows: 20000);
        Assert.Equal(1, await PassAsync(Roomy()));
        var oneDay = CheckpointedSumsBytes();
        Assert.True(oneDay > 0);
        Assert.Equal(1, await PassAsync(LimitWithTarget(2.05 * oneDay)));
        var twoDays = CheckpointedSumsBytes();
        Assert.True(twoDays > oneDay);

        /* Room for two more days of the measured size and not three. A CHECKPOINT runs after the first day's catalog slice, so it writes that day and not the second. */
        var limit = LimitWithTarget(2.4 * twoDays);
        var checkpoints = 0;
        Assert.Equal(2, await PassAsync(limit, afterStep: step =>
        {
            if (step == "day catalog" && checkpoints++ == 0)
            {
                _ = CheckpointedSumsBytes();
            }
        }));
        Assert.Equal(2, checkpoints);

        /* The next measure leaves out the second day, which the catalog counts: the target is full. The measure counts whole blocks, so its step from the last one depends on the block layout (#12701). */
        Assert.Equal(0, await PassAsync(limit));
        Assert.Equal(4L, CountOf("SELECT count(*) FROM object_usage_day_catalog WHERE usable"));

        var service = new LocalDataService(_store!);
        var plan = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Equal(4, plan.SummedDays.Count);
        await AssertReadEqualsScanAsync(service, start, plan);
    }

    [Fact]
    public async Task ACheckpointInTheFirstPassFromEmptySums_LeavesTheNextPassesBuildingANewDayEach_UntilAMeasureHoldsThem()
    {
        var start = await SeedSixDaysAsync();
        var log = new LevelLog();

        /* A CHECKPOINT after the day's catalog slice writes the day, so the pass ends on a measure that holds it while its start measure was empty. */
        var checkpoints = 0;
        Assert.Equal(1, await PassAsync(Roomy(), log, afterStep: step =>
        {
            if (step == "day catalog")
            {
                checkpoints++;
                _ = CheckpointedSumsBytes();
            }
        }));
        Assert.Equal(1, checkpoints);
        Assert.True(SumsBytesAsTheyStand() > 0);

        /* With no bytes per row to project from, each pass with no CHECKPOINT before it tries one new day, as from empty sums.
           The days that rule leaves are no stop at the bound, with room to spare. */
        Assert.Equal(1, await PassAsync(Roomy(), log));
        Assert.Equal(1, await PassAsync(Roomy(), log));
        Assert.Equal(0, log.StopLines);

        /* A measure after a CHECKPOINT holds the three days, so the next pass builds the rest within the cap. */
        Assert.True(CheckpointedSumsBytes() > 0);
        Assert.Equal(3, await PassAsync(Roomy()));

        var service = new LocalDataService(_store!);
        var plan = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Equal(6, plan.SummedDays.Count);
        await AssertReadEqualsScanAsync(service, start, plan);
    }

    [Fact]
    public async Task AFailedMeasure_BuildsNoNewDay_YetRebuildsAndPrunes_AndTheNextHealthyPassBuilds()
    {
        var start = await SeedSixDaysAsync();
        var log = new LevelLog();
        Assert.Equal(1, await PassAsync(Tiny()));
        Assert.True(CheckpointedSumsBytes() > 0);

        /* A day the sums no longer keep sits in the catalog, and the built day's rows moved. */
        var aged = ObjectUsageDaySums.FirstKeptDay(_today.AddHours(12)).AddDays(-5).ToString("yyyy-MM-dd", System.Globalization.CultureInfo.InvariantCulture);
        Run($"INSERT INTO object_usage_day_catalog VALUES ({ServerId}, DATE '{aged}', 1, 1, 1, TIMESTAMP '2000-01-01 00:00:00', TIMESTAMP '2000-01-01 00:00:00', true)");
        Assert.Equal(1L, CountOf($"SELECT count(*) FROM object_usage_day_catalog WHERE day = DATE '{aged}'"));
        AddSnapshot(_today.AddDays(-2).AddHours(5), 3, 4, "dbo.ReportProc");

        void FailTheMeasure(string step)
        {
            if (step == "bound")
            {
                throw new InvalidOperationException("the measure failed");
            }
        }

        /* The room is ample, but the measure failed: the built day is rebuilt, the aged day is pruned, and no new day is built. */
        Assert.Equal(1, await PassAsync(Roomy(), log, FailTheMeasure));
        Assert.Equal(1L, CountOf("SELECT count(*) FROM object_usage_day_catalog"));
        Assert.Equal(1L, CountOf("SELECT count(*) FROM object_usage_day_statements WHERE query_id = 3"));
        Assert.Single(log.Levels, level => level == LogLevel.Warning);

        /* A second failed pass builds nothing and logs nothing more. */
        Assert.Equal(0, await PassAsync(Roomy(), log, FailTheMeasure));
        Assert.Single(log.Levels, level => level == LogLevel.Warning);

        /* The next pass measures, so it builds a new day, and the passes after it build the rest. */
        Assert.Equal(1, await PassAsync(Roomy(), log));
        Assert.Equal(4, await BuildTheRestWithRoomAsync());
        var service = new LocalDataService(_store!);
        var plan = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Equal(6, plan.SummedDays.Count);
        await AssertReadEqualsScanAsync(service, start, plan);
    }

    [Fact]
    public async Task WithNoSizeToProjectFrom_APassTriesOneNewDayOrOneGrownRebuild_AndTheDayLeftIsReadFromItsRows()
    {
        var start = await SeedSixDaysAsync();

        /* Two days are built with no CHECKPOINT, so no measure holds a byte of them. */
        Assert.Equal(1, await PassAsync(Roomy()));
        Assert.Equal(1, await PassAsync(Roomy()));
        Assert.Equal(0L, SumsBytesAsTheyStand());

        /* Both built days grow: the newer one takes the pass's one try, and the older one and the days not built wait. */
        AddSnapshot(_today.AddDays(-2).AddHours(5), 3, 4, "dbo.ReportProc");
        AddSnapshot(_today.AddDays(-3).AddHours(5), 3, 4, "dbo.ReportProc");
        Assert.Equal(1, await PassAsync(Roomy()));
        Assert.Equal(1L, CountOf("SELECT count(*) FROM object_usage_day_statements WHERE query_id = 3"));
        Assert.Equal(2L, CountOf("SELECT count(*) FROM object_usage_day_catalog WHERE usable"));

        var service = new LocalDataService(_store!);
        var plan = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Equal(new[] { DateOnly.FromDateTime(_today.AddDays(-2)) }, plan.SummedDays);
        await AssertReadEqualsScanAsync(service, start, plan);

        /* A newer new day takes the try from the grown day. A built day that changed without growing is still rebuilt. */
        AddSnapshot(_today.AddDays(-1).AddHours(3), 1, 20, "Adhoc");
        Run($"UPDATE query_store_stats SET execution_count = execution_count + 4 WHERE server_id = {ServerId} AND query_id = 3");
        Assert.Equal(0L, SumsBytesAsTheyStand());
        Assert.Equal(2, await PassAsync(Roomy()));
        Assert.Equal(1L, CountOf("SELECT count(*) FROM object_usage_day_statements WHERE query_id = 3"));

        var next = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Equal(new[] { DateOnly.FromDateTime(_today.AddDays(-1)), DateOnly.FromDateTime(_today.AddDays(-2)) }, next.SummedDays.OrderByDescending(d => d));
        await AssertReadEqualsScanAsync(service, start, next);
    }

    [Fact]
    public async Task AFailedMeasure_RebuildsOneGrownDay_AndTheOtherIsReadFromItsRows()
    {
        var start = await SeedSixDaysAsync();
        Assert.Equal(1, await PassAsync(Roomy()));
        Assert.True(CheckpointedSumsBytes() > 0);
        Assert.Equal(1, await PassAsync(Roomy()));
        Assert.True(CheckpointedSumsBytes() > 0);

        AddSnapshot(_today.AddDays(-2).AddHours(5), 3, 4, "dbo.ReportProc");
        AddSnapshot(_today.AddDays(-3).AddHours(5), 3, 4, "dbo.ReportProc");

        Assert.Equal(1, await PassAsync(Roomy(), afterStep: step =>
        {
            if (step == "bound")
            {
                throw new InvalidOperationException("the measure failed");
            }
        }));
        Assert.Equal(1L, CountOf("SELECT count(*) FROM object_usage_day_statements WHERE query_id = 3"));

        var service = new LocalDataService(_store!);
        var plan = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Equal(new[] { DateOnly.FromDateTime(_today.AddDays(-2)) }, plan.SummedDays);
        await AssertReadEqualsScanAsync(service, start, plan);
    }

    [Fact]
    public async Task APassProjectingFromAnOlderMeasure_CapsNewDaysAtTheDaysThatMeasureHeld()
    {
        var start = await SeedSixDaysAsync();
        Assert.Equal(1, await PassAsync(Roomy()));
        Assert.True(CheckpointedSumsBytes() > 0);
        Assert.Equal(1, await PassAsync(Roomy()));

        /* No CHECKPOINT has written the second day, so the measure still holds one day while the catalog holds two, then three. */
        Assert.Equal(1, await PassAsync(Roomy()));
        Assert.Equal(1, await PassAsync(Roomy()));

        /* A measure after a CHECKPOINT holds the four days, so the next pass builds the other two. */
        Assert.True(CheckpointedSumsBytes() > 0);
        Assert.Equal(2, await PassAsync(Roomy()));

        var service = new LocalDataService(_store!);
        var plan = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Equal(6, plan.SummedDays.Count);
        await AssertReadEqualsScanAsync(service, start, plan);
    }

    [Fact]
    public async Task TheStopIsLoggedOnceWhileThePassesStayAtTheBound_AndAgainWhenItIsReachedAfterAPassBuiltANewDay()
    {
        await SeedSixDaysAsync();
        var log = new LevelLog();

        /* The first pass from empty sums builds its one new day and leaves the rest to the one-new-day rule, which is no stop.
           Only the stop line counts: other Information lines (a long hold) are not it. */
        Assert.Equal(1, await PassAsync(Tiny(), log));
        Assert.Equal(0, log.StopLines);

        /* The next pass starts on a measure past the target and logs the stop line, and the pass after it logs none. */
        Assert.True(CheckpointedSumsBytes() > 0);
        Assert.Equal(0, await PassAsync(Tiny(), log));
        Assert.Equal(1, log.StopLines);
        Assert.Equal(0, await PassAsync(Tiny(), log));
        Assert.Equal(1, log.StopLines);

        /* A pass that builds a new day clears the state without a line, the days the cap on new days leaves add none, and a new closed day then meets the bound again. */
        Assert.Equal(1, await PassAsync(Roomy(), log));
        Assert.Equal(1, log.StopLines);
        AddSnapshot(_today.AddDays(-1).AddHours(3), 1, 20, "Adhoc");
        Assert.True(CheckpointedSumsBytes() > 0);
        Assert.Equal(0, await PassAsync(Tiny(), log));
        Assert.Equal(2, log.StopLines);
    }

    [Fact]
    public async Task APassWhoseMeasureHasNotMoved_CountsTheDaysTheLastPassBuilt_AndBuildsNoNewDayPastTheTarget()
    {
        var start = await SeedSixDaysAsync();
        Assert.Equal(1, await PassAsync(Roomy()));
        var oneDay = CheckpointedSumsBytes();
        var limit = LimitWithTarget(2.05 * oneDay);
        Assert.Equal(1, await PassAsync(limit));

        /* No CHECKPOINT has written the second day: the next passes see the same measure and one more usable day, which fills the target. */
        Assert.Equal(0, await PassAsync(limit));
        Assert.Equal(0, await PassAsync(limit));
        Assert.Equal(2L, CountOf("SELECT count(*) FROM object_usage_day_catalog WHERE usable"));

        var service = new LocalDataService(_store!);
        var plan = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Equal(2, plan.SummedDays.Count);
        await AssertReadEqualsScanAsync(service, start, plan);
    }

    [Fact]
    public async Task AtTheBound_ADayCatalogedUnusableWhoseRowsChangedIsANewDay_AndStaysUnbuilt()
    {
        var start = await SeedSixDaysAsync();
        Assert.Equal(1, await PassAsync(Tiny()));
        Assert.True(CheckpointedSumsBytes() > 0);

        /* The built day is cataloged unusable, so it holds no sums the read uses, and a late row moves its fingerprint. */
        Run("UPDATE object_usage_day_catalog SET usable = false");
        AddSnapshot(_today.AddDays(-2).AddHours(5), 3, 4, "dbo.ReportProc");

        Assert.Equal(0, await PassAsync(Tiny()));
        Assert.Equal(0L, CountOf("SELECT count(*) FROM object_usage_day_catalog WHERE usable"));

        var service = new LocalDataService(_store!);
        var plan = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Empty(plan.SummedDays);
        await AssertReadEqualsScanAsync(service, start, plan);
    }

    [Fact]
    public async Task AFailedCatalogRead_BuildsNoDay_YetPrunes_AndWarnsOnce()
    {
        await SeedSixDaysAsync();
        var log = new LevelLog();
        Assert.Equal(1, await PassAsync(Tiny()));
        Assert.True(CheckpointedSumsBytes() > 0);

        var aged = ObjectUsageDaySums.FirstKeptDay(_today.AddHours(12)).AddDays(-5).ToString("yyyy-MM-dd", System.Globalization.CultureInfo.InvariantCulture);
        Run($"INSERT INTO object_usage_day_catalog VALUES ({ServerId}, DATE '{aged}', 1, 1, 1, TIMESTAMP '2000-01-01 00:00:00', TIMESTAMP '2000-01-01 00:00:00', true)");

        void FailTheCatalogRead(string step)
        {
            if (step == "catalog")
            {
                throw new InvalidOperationException("the catalog read failed");
            }
        }

        Assert.Equal(0, await PassAsync(Roomy(), log, FailTheCatalogRead));
        Assert.Equal(1L, CountOf("SELECT count(*) FROM object_usage_day_catalog"));
        Assert.Equal(0L, CountOf($"SELECT count(*) FROM object_usage_day_catalog WHERE day = DATE '{aged}'"));
        Assert.Single(log.Levels, level => level == LogLevel.Warning);
    }

    [Fact]
    public async Task SumsTheGuardDropped_StayOutAtTheNextStart_WhenAnotherTablesRestoreFailed()
    {
        var start = await BuildSixDaysAsync();
        var service = new LocalDataService(_store!);
        using (_store!.AcquireReadLock())
        using (var connection = _store.CreateConnection())
        {
            connection.Open();
            using var insert = connection.CreateCommand();
            insert.CommandText = "INSERT INTO collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES (1, 'c', 'k', 'v', TIMESTAMP '2026-10-01 00:00:00')";
            insert.ExecuteNonQuery();
        }

        await ResetFailingToRestoreAsync("collector_state", ArchiveWithResetPoint(0.0001));

        /* The preserve folder holds the failed table's copy and none of the sums', and the marker names the failed table and none of the
           sums, so the next start has no catalog to put back without its sums. */
        Assert.Single(Directory.GetFiles(_store.ArchivePath!, "collector_state.parquet", SearchOption.AllDirectories));
        Assert.Empty(SumsWithACopyOnDisk());
        Assert.True(PreservedTableRestore.IsRestorePendingFor(_store.ArchivePath!, "collector_state"));
        Assert.All(ObjectUsageDaySums.AllTables, t => Assert.False(PreservedTableRestore.IsRestorePendingFor(_store.ArchivePath!, t)));

        await _store.InitializeAsync();
        Assert.Equal(1L, CountOf("SELECT count(*) FROM collector_state"));
        Assert.All(ObjectUsageDaySums.AllTables, t => Assert.Equal(0L, CountOf($"SELECT count(*) FROM {t}")));
        var plan = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Empty(plan.SummedDays);
        await AssertReadEqualsScanAsync(service, start, plan);
    }

    [Fact]
    public async Task AFailedSumsTableRestore_KeepsTheCatalogOut_AndTheNextStartPutsEveryTableBackOnce()
    {
        var start = await BuildSixDaysAsync();
        var service = new LocalDataService(_store!);
        var tables = ObjectUsageDaySums.AllTables.ToDictionary(t => t, t => CountOf($"SELECT count(*) FROM {t}"));
        Assert.All(tables.Values, rows => Assert.True(rows > 0));

        await ResetFailingToRestoreAsync(ObjectUsageDaySums.StatementsTable);
        /* A copy taken by a v98 store has no text_hash (#14155). */
        var copy = Directory.GetFiles(_store!.ArchivePath!, ObjectUsageDaySums.StatementsTable + ".parquet", SearchOption.AllDirectories).Single();
        Run($"COPY (SELECT * EXCLUDE (text_hash) FROM read_parquet('{copy}')) TO '{copy}.v98' (FORMAT PARQUET)");
        File.Move(copy + ".v98", copy, overwrite: true);

        /* The catalog vouches for the statements, which did not come back, so no day is read from sums that hold nothing of it. */
        Assert.Equal(0L, CountOf("SELECT count(*) FROM object_usage_day_catalog"));
        Assert.Equal(0L, CountOf("SELECT count(*) FROM object_usage_day_statements"));
        Assert.Empty((await service.PlanObjectUsageDaysAsync(ServerId, start)).SummedDays);
        Assert.True(PreservedTableRestore.IsRestorePendingFor(_store!.ArchivePath!, ObjectUsageDaySums.CatalogTable));

        /* The tables that did come back are restored again at the next start, and skip what they hold. */
        await _store.InitializeAsync();
        foreach (var (table, rows) in tables)
        {
            Assert.Equal(rows, CountOf($"SELECT count(*) FROM {table}"));
        }

        Assert.Equal(tables[ObjectUsageDaySums.StatementsTable], CountOf("SELECT count(text_hash) FROM object_usage_day_statements"));
        Assert.False(PreservedTableRestore.IsRestorePendingFor(_store.ArchivePath!, ObjectUsageDaySums.CatalogTable));
        Assert.Equal(6, (await service.PlanObjectUsageDaysAsync(ServerId, start)).SummedDays.Count);
    }

    [Fact]
    public async Task AMissingSumsCopyAtTheNextStart_KeepsTheCatalogOut_SoItsDaysAreReadFromTheirRows()
    {
        var start = await BuildSixDaysAsync();
        await ResetFailingToRestoreAsync(ObjectUsageDaySums.StatementsTable);
        var copy = Directory.GetFiles(_store!.ArchivePath!, ObjectUsageDaySums.StatementsTable + ".parquet", SearchOption.AllDirectories).Single();
        File.Delete(copy);

        await _store.InitializeAsync();

        Assert.Equal(0L, CountOf("SELECT count(*) FROM object_usage_day_catalog"));
        Assert.True(PreservedTableRestore.IsRestorePendingFor(_store.ArchivePath!, ObjectUsageDaySums.CatalogTable), "the restore stays pending, so a later start retries");
        var service = new LocalDataService(_store);
        var plan = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Empty(plan.SummedDays);
        var scanned = await service.GetObjectExecutionsAsync(ServerId, "Sales", start, null, ObjectUsageDayPlan.None);
        var read = await service.GetObjectExecutionsAsync(ServerId, "Sales", start, null, plan);
        Assert.NotEmpty(read.Modules);
        Assert.Equal(ModuleTotals(scanned), ModuleTotals(read));
    }

    [Fact]
    public async Task AResetBetweenADaysSlices_LeavesThatDayWithNoCatalogRow_AndTheReadEqualsTheScan()
    {
        var start = await SeedSixDaysAsync();
        var resets = 0;
        Exception? resetFailure = null;

        /* The reset lands after the day's statements slice and does not put the statements back, so the day's later slices run on a store that lost them. */
        var built = await ObjectUsageDaySums.BuildAsync(
            _store!, logger: null, maxDays: 1, nowUtc: _today.AddHours(12), cancellationToken: TestContext.Current.CancellationToken,
            afterStep: step =>
            {
                if (step == "day statements" && resets++ == 0)
                {
                    try
                    {
                        ResetFailingToRestoreAsync(ObjectUsageDaySums.StatementsTable).GetAwaiter().GetResult();
                    }
                    catch (Exception ex)
                    {
                        resetFailure = ex;
                    }
                }
            });

        Assert.Null(resetFailure);
        Assert.Equal(1, resets);
        Assert.Equal(0, built);
        Assert.Equal(0L, CountOf("SELECT count(*) FROM object_usage_day_catalog"));
        var service = new LocalDataService(_store!);
        var plan = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Empty(plan.SummedDays);
        await AssertReadEqualsScanAsync(service, start, plan);
    }

    [Fact]
    public async Task APassBetweenAFailedRestoreAndTheNextStart_LeavesEachDayWithOneSourceOfSums_AndTheReadEqualsTheScan()
    {
        var start = await BuildSixDaysAsync();
        await ResetFailingToRestoreAsync(ObjectUsageDaySums.StatementsTable);

        /* A snapshot collected after the reset lands in the hot table on the newest day, beside the rows the archive file holds. */
        using (_store!.AcquireReadLock())
        using (var connection = _store.CreateConnection())
        {
            connection.Open();
            Snapshot(connection, _today.AddDays(-2).AddHours(5), 3, 4, "dbo.ReportProc");
        }

        /* The pass rebuilds the two newest days from the live and archived rows, and the next start restores the other days from the copy. */
        var built = await ObjectUsageDaySums.BuildAsync(_store, logger: null, maxDays: 2, nowUtc: _today.AddHours(12), cancellationToken: TestContext.Current.CancellationToken);
        Assert.Equal(2, built);
        await _store.InitializeAsync();

        Assert.False(PreservedTableRestore.IsRestorePendingFor(_store.ArchivePath!, ObjectUsageDaySums.CatalogTable));
        foreach (var (table, key) in new[]
        {
            (ObjectUsageDaySums.CatalogTable, "server_id, day"),
            (ObjectUsageDaySums.StatementsTable, "server_id, day, database_name, query_id"),
            (ObjectUsageDaySums.ModulesTable, "server_id, day, database_name, module_name"),
            (ObjectUsageDaySums.TextsTable, "server_id, day, database_name, query_id, text_hash"),
            (ObjectUsageDaySums.TextDimTable, "text_hash"),
        })
        {
            Assert.Equal(0L, CountOf($"SELECT count(*) FROM (SELECT 1 FROM {table} GROUP BY {key} HAVING count(*) > 1)"));
        }

        var service = new LocalDataService(_store);
        var plan = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Equal(6, plan.SummedDays.Count);
        var summed = await service.GetObjectExecutionsAsync(ServerId, "Sales", start, null, plan);
        Assert.Contains(summed.Modules, m => m.ModuleName == "dbo.ReportProc");
        await AssertReadEqualsScanAsync(service, start, plan);
    }

    private const int OtherServerId = ServerId + 1;

    private async Task OpenStoreAsync()
    {
        Directory.CreateDirectory(_root);
        await CreateSmallBlockStoreAsync();
    }

    /// <summary>One snapshot of the server on each of the days.</summary>
    private void AddSnapshots(int serverId, params int[] daysAgo)
    {
        using (_store!.AcquireReadLock())
        using (var connection = _store.CreateConnection())
        {
            connection.Open();
            foreach (var d in daysAgo)
            {
                Snapshot(connection, _today.AddDays(-d).AddHours(3), d, d, "dbo.OrderProc", serverId);
            }
        }
    }

    private List<(int Server, int DaysAgo)> CatalogDays()
    {
        using (_store!.AcquireReadLock())
        using (var connection = _store.CreateConnection())
        {
            connection.Open();
            using var command = connection.CreateCommand();
            command.CommandText = "SELECT server_id, CAST(day AS TIMESTAMP) FROM object_usage_day_catalog ORDER BY server_id, day DESC";
            using var reader = command.ExecuteReader();
            var days = new List<(int Server, int DaysAgo)>();
            while (reader.Read())
            {
                days.Add((reader.GetInt32(0), (_today - reader.GetDateTime(1)).Days));
            }

            return days;
        }
    }

    private Task<int> UnboundedPassAsync(int maxDays = 100) =>
        ObjectUsageDaySums.BuildAsync(_store!, logger: null, maxDays, nowUtc: _today.AddHours(12), cancellationToken: TestContext.Current.CancellationToken);

    private Task<int> PassAtAsync(DateTime nowUtc, HotStoreResetLimit? limit, int maxDays = 100) =>
        ObjectUsageDaySums.BuildAsync(_store!, logger: null, maxDays, nowUtc, TestContext.Current.CancellationToken, resetPoint: limit);

    /// <summary>One snapshot and <paramref name="rows"/> filler statements of the server on each of the days.</summary>
    private void AddFullDays(int serverId, int rows, params int[] daysAgo)
    {
        AddSnapshots(serverId, daysAgo);
        foreach (var d in daysAgo)
        {
            AddFiller(serverId, _today.AddDays(-d).AddHours(3), rows, (((serverId - ServerId) * 1000L) + 500 + d) * 100_000L);
        }
    }

    [Fact]
    public async Task AServerThatWasRead_GetsSums_ThoughTheSumsOfAServerNobodyReadFillTheTarget()
    {
        await OpenStoreAsync();
        for (var d = 1; d <= 12; d++)
        {
            AddFiller(OtherServerId, _today.AddDays(-d).AddHours(3), 10_000, d * 1_000_000L);
        }

        Assert.Equal(12, await UnboundedPassAsync());
        /* The other server's sums are past this target, so no day fits beside them. */
        var target = 0.9 * CheckpointedSumsBytes();
        var limit = LimitWithTarget(target);
        for (var d = 1; d <= ObjectUsageDaySums.AskedDays; d++)
        {
            AddFiller(ServerId, _today.AddDays(-d).AddHours(3), 200, 100_000_000L + d * 1_000L);
        }

        for (var pass = 0; pass < 14; pass++)
        {
            _ = await PassAsync(limit);
            _ = CheckpointedSumsBytes();
        }

        var plan = await new LocalDataService(_store!).PlanObjectUsageDaysAsync(ServerId, _today.AddDays(-ObjectUsageDaySums.AskedDays));
        Assert.True(plan.UsesSums);
        var kept = CheckpointedSumsBytes();
        Assert.True(kept <= target, $"the sums take {kept} bytes of a target of {target}");

        /* Settled: a later pass builds nothing and removes nothing. */
        var days = CatalogDays();
        Assert.Equal(0, await PassAsync(limit));
        Assert.Equal(days, CatalogDays());
    }

    [Fact]
    public async Task AcrossMidnights_AFullStoreKeepsTheReadServersWindowOnItsSums_AndRemovesFewDays()
    {
        await OpenStoreAsync();
        /* More midnights than a read may take from rows, so the plan fails if new days stop getting sums. */
        const int Midnights = 22;
        const int Rows = 3000;
        /* 40 closed days before the first midnight, the newest 34 of them built: 0.85 of a target of 40 days. */
        AddFullDays(ServerId, Rows, Enumerable.Range(Midnights + 1, 40).ToArray());
        /* A read at midday holds part of its first day, which has rows after noon, so its window touches 31 days. */
        for (var d = Midnights + 1; d <= Midnights + 40; d++)
        {
            AddSnapshot(_today.AddDays(-d).AddHours(13), 900 + d, d, "dbo.OrderProc");
        }

        var first = _today.AddDays(-Midnights);
        ObjectUsageDaySums.NoteAsked(_store!, ServerId, first);
        Assert.Equal(34, await PassAtAsync(first, limit: null, maxDays: 34));
        var limit = LimitWithTarget(CheckpointedSumsBytes() * 40.0 / 34.0);

        var removingNights = 0;
        var removedDays = 0;
        for (var night = 1; night <= Midnights; night++)
        {
            var now = first.AddDays(night);
            AddFullDays(ServerId, Rows, Midnights + 1 - night);
            AddSnapshots(ServerId, Midnights - night);
            var before = CatalogDays();
            _ = await PassAtAsync(now.AddHours(1), limit);
            _ = CheckpointedSumsBytes();
            var removed = before.Except(CatalogDays()).Count();
            if (removed > 0)
            {
                removingNights++;
                removedDays += removed;
                _ = await PassAtAsync(now.AddHours(2), limit);
                _ = CheckpointedSumsBytes();
            }

            ObjectUsageDaySums.NoteAsked(_store!, ServerId, now.AddHours(12));
            var plan = await new LocalDataService(_store!).PlanObjectUsageDaysAsync(ServerId, now.AddHours(12).AddDays(-ObjectUsageDaySums.AskedDays));
            Assert.True(plan.UsesSums, $"the window reads every row after midnight {night}");
        }

        /* A removal comes down to SpareShare, 6 days under a target of 40, and each midnight adds one day, so over the run no more days
           go than the midnights add and one such gap, and a removal is due about one midnight in six. */
        Assert.InRange(removedDays, 1, Midnights + 6);
        Assert.InRange(removingNights, 1, Midnights / 3);
    }

    [Fact]
    public async Task MakingRoomAmongInterleavedDays_FreesTheBlocks_TakesTheUnreadServersOldestDays_AndReadsStayRight()
    {
        await OpenStoreAsync();
        var days = Enumerable.Range(2, 10).ToArray();
        AddFullDays(ServerId, 3000, days);
        AddFullDays(OtherServerId, 3000, days);
        /* One pass builds the two servers' days turn about, so each table's one row group holds both. */
        Assert.Equal(20, await UnboundedPassAsync());
        var full = CheckpointedSumsBytes();
        AddFullDays(ServerId, 3000, 1);

        _ = await PassAsync(LimitWithTarget(full));
        _ = CheckpointedSumsBytes();

        Assert.Equal(0L, RemovedRowsStillInTheSums());
        var others = CatalogDays().Where(d => d.Server == OtherServerId).Select(d => d.DaysAgo).ToArray();
        Assert.InRange(others.Length, 1, 8);
        Assert.Equal(Enumerable.Range(2, others.Length), others);
        Assert.Equal(days, CatalogDays().Where(d => d.Server == ServerId).Select(d => d.DaysAgo));
        var service = new LocalDataService(_store!);
        var start = _today.AddDays(-20);
        foreach (var serverId in new[] { ServerId, OtherServerId })
        {
            var plan = await service.PlanObjectUsageDaysAsync(serverId, start);
            Assert.True(plan.UsesSums);
            await AssertReadEqualsScanAsync(service, start, plan, serverId);
        }

        _ = await PassAsync(LimitWithTarget(full));
        Assert.Contains((ServerId, 1), CatalogDays());
    }

    [Fact]
    public async Task AServerFirstReadBetweenTwoRemovals_KeepsItsOnlySummedDay()
    {
        await OpenStoreAsync();
        AddFullDays(ServerId, 3000, 2, 3, 4, 5, 6);
        AddFullDays(OtherServerId, 3000, 8);
        AddFullDays(ThirdServerId, 3000, 7);
        Assert.Equal(7, await UnboundedPassAsync());
        var limit = LimitWithTarget(CheckpointedSumsBytes());
        AddFullDays(ServerId, 3000, 1);

        /* The room for the read server's new day takes both unread servers' days, the older one first. */
        var turns = 0;
        _ = await PassAsync(limit, afterStep: step =>
        {
            if (step == "make room" && ++turns == 1)
            {
                ObjectUsageDaySums.NoteAsked(_store!, ThirdServerId, _today.AddHours(12));
            }
        });

        Assert.Equal(2, turns);
        Assert.DoesNotContain((OtherServerId, 8), CatalogDays());
        Assert.Contains((ThirdServerId, 7), CatalogDays());
    }

    [Fact]
    public async Task AServerFirstReadWhileItsRemovalWaitsForTheLock_KeepsItsOnlySummedDay()
    {
        await OpenStoreAsync();
        AddFullDays(ServerId, 3000, 2, 3, 4, 5, 6);
        AddFullDays(OtherServerId, 3000, 8);
        AddFullDays(ThirdServerId, 3000, 7);
        Assert.Equal(7, await UnboundedPassAsync());
        var limit = LimitWithTarget(CheckpointedSumsBytes());
        AddFullDays(ServerId, 3000, 1);

        /* A writer takes the lock after the first removal, so the second one waits. The read comes in while it does. */
        Thread? writer = null;
        _ = await PassAsync(limit, afterStep: step =>
        {
            if (step != "make room" || writer is not null)
            {
                return;
            }

            using var held = new ManualResetEventSlim();
            writer = new Thread(() =>
            {
                using var writeLock = _store!.AcquireWriteLock(TimeSpan.FromSeconds(30));
                held.Set();
                TestWait.Elapse(TimeSpan.FromSeconds(1));
                ObjectUsageDaySums.NoteAsked(_store!, ThirdServerId, _today.AddHours(12));
            });
            writer.Start();
            Assert.True(held.Wait(TimeSpan.FromSeconds(30)));
        });

        Assert.NotNull(writer);
        writer.Join();
        Assert.DoesNotContain((OtherServerId, 8), CatalogDays());
        Assert.Contains((ThirdServerId, 7), CatalogDays());
    }

    [Fact]
    public async Task AServerReadAfterAnotherFilledTheTarget_GetsSumsForItsWindowWithinAFewPasses()
    {
        await OpenStoreAsync();
        AddFullDays(ServerId, 3000, Enumerable.Range(1, 40).ToArray());
        ObjectUsageDaySums.NoteAsked(_store!, ServerId, _today.AddHours(11));
        Assert.Equal(40, await UnboundedPassAsync());
        /* Room above the first server's days for the partly filled blocks, whose layout varies from run to run. */
        var limit = LimitWithTarget(CheckpointedSumsBytes() * 1.1);
        AddFullDays(OtherServerId, 3000, Enumerable.Range(1, ObjectUsageDaySums.AskedDays).ToArray());
        ObjectUsageDaySums.NoteAsked(_store!, OtherServerId, _today.AddHours(12));

        for (var pass = 0; pass < 6; pass++)
        {
            _ = await PassAtAsync(_today.AddHours(12), limit);
            _ = CheckpointedSumsBytes();
        }

        var service = new LocalDataService(_store!);
        var start = _today.AddDays(-ObjectUsageDaySums.AskedDays);
        Assert.True((await service.PlanObjectUsageDaysAsync(OtherServerId, start)).UsesSums);
        Assert.True((await service.PlanObjectUsageDaysAsync(ServerId, start)).UsesSums);
    }

    [Fact]
    public async Task AReadServersDayThatCanNeverFit_RemovesNothing_AndOlderDaysAreStillBuilt()
    {
        await OpenStoreAsync();
        AddFullDays(ServerId, 1000, 2, 3);
        AddFullDays(OtherServerId, 1000, 2);
        Assert.Equal(3, await UnboundedPassAsync());
        var limit = LimitWithTarget(4 * CheckpointedSumsBytes());
        AddFullDays(ServerId, 40_000, 4);
        AddFullDays(ServerId, 1000, 40);

        Assert.Equal(1, await PassAsync(limit));
        _ = CheckpointedSumsBytes();
        Assert.Equal(0, await PassAsync(limit));

        Assert.Equal(new[] { (ServerId, 2), (ServerId, 3), (ServerId, 40), (OtherServerId, 2) }, CatalogDays());
    }

    /// <summary>A new initializer over the same file, as after a restart of the app: nothing in memory.</summary>
    private async Task RestartStoreAsync()
    {
        _store!.Dispose();
        _store = new DuckDbInitializer(Path.Combine(_root, "monitor.duckdb"));
        await _store.InitializeAsync();
        UseOneTextCompression();
    }

    [Fact]
    public async Task AfterARestart_AServerThatWasReadKeepsItsNewestDays_WhenTheOtherReadOneNeedsRoom()
    {
        await OpenStoreAsync();
        AddFullDays(ServerId, 2000, Enumerable.Range(2, 29).ToArray());
        AddFullDays(OtherServerId, 2000, Enumerable.Range(2, 18).ToArray());
        ObjectUsageDaySums.NoteAsked(_store!, ServerId, _today.AddHours(11));
        ObjectUsageDaySums.NoteAsked(_store!, OtherServerId, _today.AddHours(11));
        Assert.Equal(47, await UnboundedPassAsync());
        var limit = LimitWithTarget(CheckpointedSumsBytes());
        AddFullDays(ServerId, 2000, 1);
        AddFullDays(OtherServerId, 2000, 1);

        await RestartStoreAsync();
        for (var pass = 0; pass < 3; pass++)
        {
            _ = await PassAsync(limit);
            _ = CheckpointedSumsBytes();
        }

        var others = CatalogDays().Where(d => d.Server == OtherServerId).Select(d => d.DaysAgo).ToArray();
        Assert.All(Enumerable.Range(1, 17), d => Assert.Contains(d, others));
        var plan = await new LocalDataService(_store!).PlanObjectUsageDaysAsync(OtherServerId, _today.AddDays(-ObjectUsageDaySums.AskedDays));
        Assert.True(plan.UsesSums);
    }

    [Fact]
    public async Task AGrownNeededDayOnAFullStore_GetsItsRoomAndItsSums_AndTheReadEqualsTheScan()
    {
        await OpenStoreAsync();
        AddFullDays(ServerId, 2000, Enumerable.Range(1, ObjectUsageDaySums.AskedDays).ToArray());
        ObjectUsageDaySums.NoteAsked(_store!, ServerId, _today.AddHours(11));
        Assert.Equal(ObjectUsageDaySums.AskedDays, await UnboundedPassAsync());
        var limit = LimitWithTarget(CheckpointedSumsBytes());
        AddFiller(ServerId, _today.AddDays(-1).AddHours(4), 6000, 900_000_000L);

        for (var pass = 0; pass < 3; pass++)
        {
            _ = await PassAsync(limit);
            _ = CheckpointedSumsBytes();
        }

        var service = new LocalDataService(_store!);
        var start = _today.AddDays(-ObjectUsageDaySums.AskedDays);
        var plan = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Contains(DateOnly.FromDateTime(_today.AddDays(-1)), plan.SummedDays);
        await AssertReadEqualsScanAsync(service, start, plan);
    }

    [Fact]
    public async Task ARewriteThatFailed_RunsAgainBeforeAnyMoreDaysGo_AndThenFreesTheBlocks()
    {
        await OpenStoreAsync();
        AddFullDays(ServerId, 2000, Enumerable.Range(2, 25).ToArray());
        ObjectUsageDaySums.NoteAsked(_store!, ServerId, _today.AddHours(11));
        Assert.Equal(25, await UnboundedPassAsync());
        var limit = LimitWithTarget(CheckpointedSumsBytes());
        AddFullDays(ServerId, 2000, 1);

        var failures = 0;
        _ = await PassAsync(limit, afterStep: step =>
        {
            if (step == "room prune" && failures++ == 0)
            {
                throw new InvalidOperationException("rewrite failed");
            }
        });
        _ = CheckpointedSumsBytes();
        var kept = CatalogDays();
        Assert.True(kept.Count < 25);

        /* Inside the wait after a failure, a pass neither rewrites nor removes. */
        var waiting = new List<string>();
        _ = await PassAsync(limit, afterStep: waiting.Add);
        _ = CheckpointedSumsBytes();
        Assert.DoesNotContain(waiting, s => s is "room prune" or "rewrite" or "make room");
        Assert.All(kept, d => Assert.Contains(d, CatalogDays()));
        kept = CatalogDays();

        /* Counted right after the rewrite, before the same pass builds a day. */
        var steps = new List<string>();
        var atRewrite = CatalogDays();
        var left = RemovedRowsStillInTheSums();
        Assert.True(left > 0, "the removed rows' blocks went without a rewrite");
        _ = await UnaskedPassAsync(limit, after: TimeSpan.FromHours(1), afterStep: step =>
        {
            steps.Add(step);
            if (step == "rewrite")
            {
                atRewrite = CatalogDays();
                _ = CheckpointedSumsBytes();
                left = RemovedRowsStillInTheSums();
            }
        });

        Assert.Equal(1, failures);
        var rewritten = steps.IndexOf("rewrite");
        Assert.True(rewritten >= 0, "the next pass ran no rewrite");
        Assert.DoesNotContain(steps.Take(rewritten), s => s == "make room" || s.StartsWith("day ", StringComparison.Ordinal));
        Assert.All(kept, d => Assert.Contains(d, atRewrite));
        Assert.Equal(0L, left);
    }

    [Fact]
    public async Task ARewriteOwedAtARestart_RunsBeforeAnyMoreDaysGo_AndOnlyOnce()
    {
        await OpenStoreAsync();
        AddFullDays(ServerId, 2000, Enumerable.Range(2, 25).ToArray());
        ObjectUsageDaySums.NoteAsked(_store!, ServerId, _today.AddHours(11));
        Assert.Equal(25, await UnboundedPassAsync());
        var limit = LimitWithTarget(CheckpointedSumsBytes());
        AddFullDays(ServerId, 2000, 1);

        _ = await PassAsync(limit, afterStep: step =>
        {
            if (step == "room prune")
            {
                throw new InvalidOperationException("rewrite failed");
            }
        });
        _ = CheckpointedSumsBytes();
        var kept = CatalogDays();
        Assert.True(kept.Count < 25);

        await RestartStoreAsync();
        var steps = new List<string>();
        var atRewrite = new List<(int Server, int DaysAgo)>();
        _ = await PassAsync(limit, afterStep: step =>
        {
            steps.Add(step);
            if (step == "rewrite")
            {
                atRewrite = CatalogDays();
            }
        });
        _ = CheckpointedSumsBytes();

        var rewritten = steps.IndexOf("rewrite");
        Assert.True(rewritten >= 0, "the pass after the restart ran no rewrite");
        Assert.DoesNotContain(steps.Take(rewritten), s => s == "make room" || s.StartsWith("day ", StringComparison.Ordinal));
        Assert.All(kept, d => Assert.Contains(d, atRewrite));

        await RestartStoreAsync();
        steps.Clear();
        _ = await PassAsync(limit, afterStep: steps.Add);
        Assert.DoesNotContain("rewrite", steps);
    }

    [Fact]
    public async Task MakingRoomAmongSmallAndLargeDays_RemovesNoDayTheNextPassBuildsAgain()
    {
        await OpenStoreAsync();
        /* A full target of 100 units: 63 in the newest 17 days, one small day of 1 unit as the oldest, and 9 large days of 4 between them. */
        const int Unit = 1000;
        AddFullDays(ServerId, 3 * Unit, 2);
        AddFullDays(ServerId, 4 * Unit, Enumerable.Range(3, 15).ToArray());
        AddFullDays(ServerId, 4 * Unit, Enumerable.Range(18, 9).ToArray());
        AddFullDays(ServerId, Unit, 27);
        ObjectUsageDaySums.NoteAsked(_store!, ServerId, _today.AddHours(11));
        Assert.Equal(26, await UnboundedPassAsync());
        var limit = LimitWithTarget(CheckpointedSumsBytes());
        AddFullDays(ServerId, 4 * Unit, 1);

        var before = CatalogDays();
        _ = await PassAsync(limit);
        _ = CheckpointedSumsBytes();
        var removed = before.Except(CatalogDays()).ToArray();
        Assert.NotEmpty(removed);

        _ = await PassAsync(limit);
        _ = CheckpointedSumsBytes();
        Assert.Contains((ServerId, 1), CatalogDays());
        Assert.Empty(removed.Intersect(CatalogDays()));
    }

    /// <summary>#14222: the passes after the restart have ample room, so only the stored removal keeps the removed days out.</summary>
    [Fact]
    public async Task AfterARestart_ADayRemovedToMakeRoom_IsNotBuiltAgainUntilTheNextUtcDay()
    {
        await OpenStoreAsync();
        AddFullDays(ServerId, 2000, Enumerable.Range(2, 25).ToArray());
        ObjectUsageDaySums.NoteAsked(_store!, ServerId, _today.AddHours(11));
        Assert.Equal(25, await UnboundedPassAsync());
        var limit = LimitWithTarget(CheckpointedSumsBytes());
        AddFullDays(ServerId, 2000, 1);
        var before = CatalogDays();
        _ = await PassAsync(limit);
        _ = CheckpointedSumsBytes();
        var removed = before.Except(CatalogDays()).ToArray();
        Assert.NotEmpty(removed);

        await RestartStoreAsync();
        _ = await BuildTheRestWithRoomAsync();
        Assert.Contains((ServerId, 1), CatalogDays());
        Assert.Empty(removed.Intersect(CatalogDays()));

        await RestartStoreAsync();
        for (var pass = 0; pass < 3; pass++)
        {
            _ = await PassAtAsync(_today.AddDays(1).AddHours(12), Roomy());
            _ = CheckpointedSumsBytes();
        }

        Assert.Empty(removed.Except(CatalogDays()));
    }

    private const int ThirdServerId = ServerId + 2;

    private int[] DaysOf(int serverId) => [.. CatalogDays().Where(d => d.Server == serverId).Select(d => d.DaysAgo)];

    /// <summary>The bytes the sums of these servers' last 17 days take, built and in the file.</summary>
    private async Task<long> BuildNeededDaysAsync(params (int Server, int Rows)[] servers)
    {
        foreach (var (server, rows) in servers)
        {
            AddFullDays(server, rows, Enumerable.Range(1, ObjectUsageDaySums.NeededDays).ToArray());
        }

        Assert.Equal(servers.Length * ObjectUsageDaySums.NeededDays, await UnboundedPassAsync());
        return CheckpointedSumsBytes();
    }

    private async Task PassesAsync(HotStoreResetLimit limit, int passes, ILogger? log = null)
    {
        for (var pass = 0; pass < passes; pass++)
        {
            _ = await UnaskedPassAsync(limit, log);
            _ = CheckpointedSumsBytes();
        }
    }

    /// <summary>Passes over an unchanged store build nothing and remove nothing.</summary>
    private async Task AssertSettledAsync(HotStoreResetLimit limit)
    {
        var days = CatalogDays();
        for (var pass = 0; pass < 3; pass++)
        {
            Assert.Equal(0, await PassAtAsync(_today.AddHours(12), limit));
            _ = CheckpointedSumsBytes();
            Assert.Equal(days, CatalogDays());
        }
    }

    [Fact]
    public async Task WhenTheReadServersDaysDoNotFitTogether_EachGetsItsNewestDays_AndLaterPassesChangeNothing()
    {
        await OpenStoreAsync();
        var full = await BuildNeededDaysAsync((ServerId, 2000), (OtherServerId, 2000));
        var target = full * 1.05;
        var limit = LimitWithTarget(target);
        AddFullDays(ThirdServerId, 2000, Enumerable.Range(1, ObjectUsageDaySums.NeededDays).ToArray());
        ObjectUsageDaySums.NoteAsked(_store!, ThirdServerId, _today.AddHours(9));
        ObjectUsageDaySums.NoteAsked(_store!, OtherServerId, _today.AddHours(10));
        ObjectUsageDaySums.NoteAsked(_store!, ServerId, _today.AddHours(11));

        var log = new LevelLog();
        await PassesAsync(limit, 8, log);
        Assert.Equal(target / (1024 * 1024), log.StopLimitMb!.Value, 3);

        /* 34 equal days and a little room for 51: about 11 for each server. */
        foreach (var server in new[] { ServerId, OtherServerId, ThirdServerId })
        {
            var days = DaysOf(server);
            Assert.InRange(days.Length, 8, 14);
            Assert.Equal(Enumerable.Range(1, days.Length), days);
        }

        var kept = CheckpointedSumsBytes();
        Assert.True(kept <= target, $"the sums take {kept} bytes of a target of {target}");
        Assert.Equal(0L, RemovedRowsStillInTheSums());
        await AssertSettledAsync(limit);
    }

    [Fact]
    public async Task WhenOneReadServerIsLargerThanTheTarget_TheSmallOnesStillGetAllTheirDays_AndItGetsTheRest()
    {
        await OpenStoreAsync();
        var full = await BuildNeededDaysAsync((ServerId, 6000));
        var limit = LimitWithTarget(full * 0.9);
        foreach (var server in new[] { OtherServerId, ThirdServerId })
        {
            AddFullDays(server, 600, Enumerable.Range(1, ObjectUsageDaySums.NeededDays).ToArray());
            ObjectUsageDaySums.NoteAsked(_store!, server, _today.AddHours(9));
        }

        ObjectUsageDaySums.NoteAsked(_store!, ServerId, _today.AddHours(11));

        await PassesAsync(limit, 8);

        Assert.Equal(Enumerable.Range(1, ObjectUsageDaySums.NeededDays), DaysOf(OtherServerId));
        Assert.Equal(Enumerable.Range(1, ObjectUsageDaySums.NeededDays), DaysOf(ThirdServerId));
        var large = DaysOf(ServerId);
        Assert.InRange(large.Length, 7, 14);
        Assert.Equal(Enumerable.Range(1, large.Length), large);
        await AssertSettledAsync(limit);
    }

    /// <summary>The measured bytes per row move when the large day comes or goes, and with them the days that have a place in the target.</summary>
    [Fact]
    public async Task WhenALargeDayAndSmallOnesDoNotFitTogether_TheSummedDaysStopChanging()
    {
        await OpenStoreAsync();
        /* Snapshots and statements a day. The large server has a statement for each snapshot, so its rows take the most bytes. */
        var servers = new (int Server, int Rows, int Statements, bool BuiltFirst)[]
        {
            (ServerId, 515, 314, false),
            (OtherServerId, 5960, 5960, true),
            (ServerId + 2, 3725, 1357, true),
            (ServerId + 3, 4790, 1888, true),
            (ServerId + 4, 1895, 1641, false),
        };
        void AddDays((int Server, int Rows, int Statements, bool BuiltFirst) s)
        {
            for (var d = 1; d <= ObjectUsageDaySums.NeededDays; d++)
            {
                AddFiller(s.Server, _today.AddDays(-d).AddHours(3), s.Rows, (((s.Server - ServerId) * 1000L) + 500 + d) * 100_000L, s.Statements);
            }
        }

        foreach (var s in servers.Where(s => s.BuiltFirst))
        {
            AddDays(s);
        }

        _ = await UnboundedPassAsync();
        var perStatement = (double)CheckpointedSumsBytes() / servers.Where(s => s.BuiltFirst).Sum(s => s.Statements * ObjectUsageDaySums.NeededDays);
        /* About two and a half days of the large server. */
        var limit = LimitWithTarget(14_330 * perStatement);
        foreach (var s in servers)
        {
            if (!s.BuiltFirst)
            {
                AddDays(s);
            }

            ObjectUsageDaySums.NoteAsked(_store!, s.Server, _today.AddHours(9 + s.Server - ServerId));
        }

        await PassesAsync(limit, 14);
        Assert.All(servers, s => Assert.Contains((s.Server, 1), CatalogDays()));
        await AssertSettledAsync(limit);
    }

    /// <summary>A server that runs the same few statements all day has many snapshots that take few bytes, far below the average of all servers.</summary>
    [Fact]
    public async Task AReadServerWithManySnapshotsOfFewStatements_KeepsItsNewestDay_BesideServersWithATextForEachSnapshot()
    {
        await OpenStoreAsync();
        var days = Enumerable.Range(1, ObjectUsageDaySums.NeededDays).ToArray();
        void AddDay(int serverId, int rows, int statements, int daysAgo) =>
            AddFiller(serverId, _today.AddDays(-daysAgo).AddHours(3), rows, (((serverId - ServerId) * 1000L) + 500 + daysAgo) * 100_000L, statements);
        foreach (var d in days)
        {
            AddDay(ServerId, 14_335, 1790, d);
        }

        _ = await UnboundedPassAsync();
        /* A day of this server takes about 4% of the target. */
        var target = CheckpointedSumsBytes() / (days.Length * 1790.0) * 48_000;
        var limit = LimitWithTarget(target);
        var others = new[] { OtherServerId, ThirdServerId, ServerId + 3 };
        foreach (var (server, d) in others.SelectMany(s => days.Select(d => (s, d))))
        {
            AddDay(server, 1000, 1000, d);
        }

        foreach (var server in others.Prepend(ServerId))
        {
            ObjectUsageDaySums.NoteAsked(_store!, server, _today.AddHours(8 + server - ServerId));
        }

        await PassesAsync(limit, 14);
        Assert.Contains((ServerId, 1), CatalogDays());

        /* The next UTC day closes one more day of each server. */
        AddDay(ServerId, 14_335, 1790, 0);
        foreach (var server in others)
        {
            AddDay(server, 1000, 1000, 0);
        }

        for (var pass = 0; pass < 14; pass++)
        {
            _ = await PassAtAsync(_today.AddDays(1).AddHours(12), limit);
            _ = CheckpointedSumsBytes();
        }

        var settled = CatalogDays();
        Assert.All(others.Prepend(ServerId), s => Assert.Contains(settled, d => d.Server == s && d.DaysAgo <= 1));
        var kept = CheckpointedSumsBytes();
        Assert.True(kept <= target * 1.05, $"the sums take {kept} bytes of a target of {target}");
        Assert.Equal(0, await PassAtAsync(_today.AddDays(1).AddHours(12), limit));
        Assert.Equal(settled, CatalogDays());
    }

    private const int CheapStatements = 250;

    /// <summary>The last 17 days of a server with 24,000 snapshots of <see cref="CheapStatements"/> statements on each.</summary>
    private void AddCheapDays(int serverId) => AddDaysOfStatements(serverId, 24_000, CheapStatements);

    private void AddDaysOfStatements(int serverId, int rows, int statements)
    {
        for (var d = 1; d <= ObjectUsageDaySums.NeededDays; d++)
        {
            AddFiller(serverId, _today.AddDays(-d).AddHours(3), rows, (((serverId - ServerId) * 1000L) + 500 + d) * 100_000L, statements);
        }
    }

    /// <summary>A day of the server read second has more snapshots than the free half of the target would hold of the others' rows, and takes few bytes.</summary>
    [Fact]
    public async Task AServerWithFewStatements_ReadAfterServersWithATextForEachSnapshot_HasAllItsNewestDays()
    {
        await OpenStoreAsync();
        var others = new[] { OtherServerId, ThirdServerId };
        foreach (var server in others)
        {
            AddDaysOfStatements(server, 500, 500);
        }

        _ = await UnboundedPassAsync();
        var target = CheckpointedSumsBytes() * 2.0;
        AddCheapDays(ServerId);
        foreach (var server in others.Prepend(ServerId))
        {
            ObjectUsageDaySums.NoteAsked(_store!, server, _today.AddHours(8 + server - ServerId));
        }

        await PassesAsync(LimitWithTarget(target), 8);

        var bytes = CheckpointedSumsBytes();
        var needed = Enumerable.Range(1, ObjectUsageDaySums.NeededDays).ToArray();
        Assert.All(others.Prepend(ServerId), s => Assert.Equal(needed, DaysOf(s)));
        Assert.True(bytes <= target, $"the sums take {bytes} bytes of a target of {target}");
    }

    /// <summary>The kept days leave less room than the largest size a first day is expected to have.</summary>
    [Fact]
    public async Task AServerWithFewStatements_ReadWhenTheKeptDaysOfOthersTakeMostOfTheTarget_GetsItsNewestDay()
    {
        await OpenStoreAsync();
        var others = new[] { OtherServerId, ThirdServerId, ServerId + 3, ServerId + 4 };
        foreach (var server in others)
        {
            AddFiller(server, _today.AddDays(-1).AddHours(3), 4000, (((server - ServerId) * 1000L) + 501) * 100_000L, 4000);
        }

        Assert.Equal(others.Length, await UnboundedPassAsync());
        var target = CheckpointedSumsBytes() / 0.8;
        AddFiller(ServerId, _today.AddDays(-1).AddHours(3), 24_000, 501 * 100_000L, CheapStatements);
        foreach (var server in others.Prepend(ServerId))
        {
            ObjectUsageDaySums.NoteAsked(_store!, server, _today.AddHours(8 + server - ServerId));
        }

        await PassesAsync(LimitWithTarget(target), 4);

        var bytes = CheckpointedSumsBytes();
        Assert.All(others.Prepend(ServerId), s => Assert.Equal([1], DaysOf(s)));
        Assert.True(bytes <= target, $"the sums take {bytes} bytes of a target of {target}");
    }

    /// <summary>The first server's rows take few bytes each, so they tell nothing about the size of the second server's days.</summary>
    [Fact]
    public async Task AServerWithATextForEachSnapshot_ReadAfterAServerWithFewStatements_PassesTheTargetByOneDayAtMost()
    {
        await OpenStoreAsync();
        AddCheapDays(ServerId);
        _ = await UnboundedPassAsync();
        var cheapBytes = CheckpointedSumsBytes();
        var target = cheapBytes * 2.0;
        const int costlyRows = 1000;
        var costlyDay = (double)cheapBytes / (ObjectUsageDaySums.NeededDays * CheapStatements) * costlyRows;
        AddDaysOfStatements(OtherServerId, costlyRows, costlyRows);
        ObjectUsageDaySums.NoteAsked(_store!, ServerId, _today.AddHours(8));
        ObjectUsageDaySums.NoteAsked(_store!, OtherServerId, _today.AddHours(9));

        for (var pass = 1; pass <= 8; pass++)
        {
            await PassesAsync(LimitWithTarget(target), 1);
            var bytes = CheckpointedSumsBytes();
            Assert.True(bytes <= target + costlyDay, $"after pass {pass} the sums take {bytes} bytes of a target of {target}, a day taking {costlyDay}");
        }

        Assert.Contains(1, DaysOf(ServerId));
        Assert.Contains(1, DaysOf(OtherServerId));
    }

    [Fact]
    public async Task WhenTheReadServersDaysAllFit_EachKeepsAllOfThem_AndOnlyOlderDaysGo()
    {
        await OpenStoreAsync();
        AddFullDays(ServerId, 2000, Enumerable.Range(18, 13).ToArray());
        Assert.Equal(13, await UnboundedPassAsync());
        var full = await BuildNeededDaysAsync((ServerId, 2000), (OtherServerId, 2000));
        /* 47 days fill the target, and the third server's 6 days need the place of older ones. */
        var limit = LimitWithTarget(full);
        AddFullDays(ThirdServerId, 2000, Enumerable.Range(1, 6).ToArray());
        ObjectUsageDaySums.NoteAsked(_store!, ServerId, _today.AddHours(9));
        ObjectUsageDaySums.NoteAsked(_store!, OtherServerId, _today.AddHours(10));
        ObjectUsageDaySums.NoteAsked(_store!, ThirdServerId, _today.AddHours(11));

        await PassesAsync(limit, 8);

        Assert.Equal(Enumerable.Range(1, ObjectUsageDaySums.NeededDays), DaysOf(ServerId).Where(d => d <= ObjectUsageDaySums.NeededDays));
        Assert.Equal(Enumerable.Range(1, ObjectUsageDaySums.NeededDays), DaysOf(OtherServerId));
        Assert.Equal(Enumerable.Range(1, 6), DaysOf(ThirdServerId));
        await AssertSettledAsync(limit);
    }
}
