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
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Alerting;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11715: the seeded 7-day store (<see cref="LiteSpeedBudgetStore"/>) at a small scale. One store is seeded for the class. The tests read
/// it back the way Lite does: the hot tables for the newest hour, and the <c>v_</c> views, which are the table plus the archive files,
/// for the oldest day.
/// </summary>
[Collection(LiteSpeedBudgetStoreCollection.Name)]
public sealed class LiteSpeedBudgetStoreTests : IClassFixture<LiteSpeedBudgetStoreTests.SeedFixture>
{
    private readonly SeedFixture _fixture;

    public LiteSpeedBudgetStoreTests(SeedFixture fixture) => _fixture = fixture;

    public sealed class SeedFixture : IAsyncLifetime
    {
        internal string Root { get; } = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);

        internal LiteSpeedBudgetStore.Seeded Seeded { get; private set; } = null!;

        public async ValueTask InitializeAsync() =>
            Seeded = await LiteSpeedBudgetStore.SeedAsync(Root, DateTime.UtcNow, 0.02, TestContext.Current.CancellationToken);

        public ValueTask DisposeAsync()
        {
            try
            {
                if (Directory.Exists(Root)) Directory.Delete(Root, recursive: true);
            }
            catch
            {
                /* Best-effort cleanup */
            }

            return ValueTask.CompletedTask;
        }
    }

    private static string Ts(DateTime t) => "TIMESTAMP '" + t.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) + "'";

    /// <summary>Opens the seeded store the way a test opens one and runs <paramref name="read"/> over a connection under the read lock.</summary>
    private T Read<T>(Func<DuckDBConnection, T> read)
    {
        using var duckDb = new DuckDbInitializer(_fixture.Seeded.StorePath);
        duckDb.InitializeAsync().GetAwaiter().GetResult();
        /* Synchronous on purpose: the database lock is thread-affine (#2463). */
        using var readLock = duckDb.AcquireReadLock();
        using var connection = duckDb.CreateConnection();
        connection.Open();
        return read(connection);
    }

    private static long Count(DuckDBConnection connection, string sql)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        return Convert.ToInt64(cmd.ExecuteScalar(), CultureInfo.InvariantCulture);
    }

    [Fact]
    public void EveryCollectorTableHasRowsInTheNewestHour()
    {
        var seeded = _fixture.Seeded;
        Assert.Equal(PerformanceMonitor.Common.ServerIdHelper.GetDeterministicHashCode(seeded.StorageName), seeded.ServerId);

        var empty = Read(connection => ArchiveService.ArchivableTables
            .Where(t => Count(connection,
                $"SELECT count(*) FROM {t.Table} WHERE {t.TimeColumn} > {Ts(seeded.WindowEndUtc.AddHours(-1))} AND {t.TimeColumn} <= {Ts(seeded.WindowEndUtc)}" +
                $" AND server_id = {seeded.ServerId}") == 0)
            .Select(t => t.Table)
            .ToList());

        Assert.Empty(empty);
        Assert.True(seeded.RowsByTable.Count >= ArchiveService.ArchivableTables.Length);

        /* No table the collectors write is left empty: the text dimension and the Query Store newest-row tables are filled too. */
        Assert.Empty(seeded.RowsByTable.Where(p => p.Value == 0).Select(p => p.Key));
        Assert.True(seeded.RowsByTable.ContainsKey("query_text_dim"));
        Assert.True(seeded.RowsByTable.ContainsKey("qs_interval_newest"));
        Assert.True(seeded.RowsByTable.ContainsKey("qs_interval_pending"));

        var (unjoined, changedQueries, changedStoreQueries) = Read(connection => (
            Count(connection, "SELECT count(*) FROM query_stats f LEFT JOIN query_text_dim d ON d.digest = f.query_text_digest WHERE d.digest IS NULL")
            + Count(connection, "SELECT count(*) FROM query_store_stats f LEFT JOIN query_text_dim d ON d.digest = f.query_text_digest WHERE d.digest IS NULL"),
            Count(connection, "SELECT count(*) FROM (SELECT query_hash FROM query_stats GROUP BY query_hash HAVING count(DISTINCT query_plan_hash) > 1)"),
            Count(connection, "SELECT count(*) FROM (SELECT query_id FROM query_store_stats GROUP BY query_id HAVING count(DISTINCT query_plan_hash) > 1)")));
        /* Every numeric delta column has positive rows, and zero rows too (an idle query), so a read that filters on a delta does real work. */
        var deltaProblems = Read(connection =>
        {
            var found = new List<string>();
            using var columns = connection.CreateCommand();
            columns.CommandText = "SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = 'main' " +
                                  "AND column_name LIKE 'delta\\_%' ESCAPE '\\' AND data_type IN ('BIGINT', 'INTEGER', 'SMALLINT', 'DOUBLE', 'FLOAT', 'REAL') " +
                                  "AND table_name NOT LIKE 'v\\_%' ESCAPE '\\'";
            var list = new List<(string Table, string Column)>();
            using (var reader = columns.ExecuteReader())
            {
                while (reader.Read()) list.Add((reader.GetString(0), reader.GetString(1)));
            }

            foreach (var (table, column) in list)
            {
                if (Count(connection, $"SELECT count(*) FROM {table} WHERE {column} > 0") == 0) found.Add($"{table}.{column}: no positive delta");
                if (Count(connection, $"SELECT count(*) FROM {table} WHERE {column} = 0") == 0) found.Add($"{table}.{column}: no idle row");
            }

            if (list.Count == 0) found.Add("no delta column found");
            return found;
        });
        Assert.Empty(deltaProblems);
        Assert.Equal(0, unjoined);
        Assert.True(changedQueries > 0, "no query in query_stats changed plan");
        Assert.True(changedStoreQueries > 0, "no query in query_store_stats changed plan");
    }

    /// <summary>The delta columns of query_stats and procedure_stats agree with their cumulative twins: for a plan's consecutive snapshots,
    /// cumulative = previous cumulative + delta. A read on the delta (get_top_queries_by_cpu) and a read on the cumulative columns
    /// (the plan cache reads) then say the same thing about a query.</summary>
    [Fact]
    public void TheDeltaColumnsAgreeWithTheCumulativeColumnsOfThePlansConsecutiveSnapshots()
    {
        var problems = Read(connection =>
        {
            var found = new List<string>();
            var checkedPairs = 0;
            foreach (var table in new[] { "query_stats", "procedure_stats" })
            {
                var names = new List<string>();
                using (var cmd = connection.CreateCommand())
                {
                    cmd.CommandText = $"SELECT column_name FROM information_schema.columns WHERE table_schema = 'main' AND table_name = '{table}'";
                    using var reader = cmd.ExecuteReader();
                    while (reader.Read()) names.Add(reader.GetString(0));
                }

                Assert.Contains("plan_handle", names);
                foreach (var delta in names.Where(n => n.StartsWith("delta_", StringComparison.Ordinal)))
                {
                    var core = delta["delta_".Length..];
                    var cumulative = names.FirstOrDefault(n => n == core || n == "total_" + core);
                    if (cumulative is null) continue;
                    checkedPairs++;
                    var rows = Count(connection,
                        $"SELECT count(*) FROM (SELECT {delta} AS d, {cumulative} - lag({cumulative}) OVER (PARTITION BY plan_handle ORDER BY collection_time, collection_id) AS step FROM {table}) WHERE step IS NOT NULL");
                    var disagree = Count(connection,
                        $"SELECT count(*) FROM (SELECT {delta} AS d, {cumulative} - lag({cumulative}) OVER (PARTITION BY plan_handle ORDER BY collection_time, collection_id) AS step FROM {table}) WHERE step IS NOT NULL AND step <> d");
                    if (rows == 0) found.Add($"{table}.{cumulative}: no plan has two snapshots");
                    if (disagree > 0) found.Add($"{table}.{cumulative}: {disagree} of {rows} steps differ from {delta}");
                }
            }

            if (checkedPairs == 0) found.Add("no delta column has a cumulative twin");
            return found;
        });
        Assert.Empty(problems);
    }

    [Fact]
    public void TheOldestDayIsReadBackThroughTheArchiveFiles()
    {
        var seeded = _fixture.Seeded;
        var firstDayEnd = seeded.WindowStartUtc.AddDays(1);
        Assert.True(seeded.ArchiveFileCount >= ArchiveService.ArchivableTables.Length);

        /* A Lite archives every hour (one pass per hour of the archived span) and its compaction folds each pass's files into the
           stamp period's file: one per month for most tables, one per day for query_stats, query_store_stats and query_snapshots. The
           oldest day is read back through every file of its table, and a table has a file for each period the passes' stamps fall in. */
        Assert.Equal(24 / LiteSpeedBudgetStore.ArchiveStepHours, seeded.ArchivePasses);
        var stampMonths = seeded.ArchiveStampDays.Select(d => d[..6]).Distinct().Count();
        var filesPerTable = ArchiveService.ArchivableTables.ToDictionary(t => t.Table, t => seeded.ArchiveFilesByTable.GetValueOrDefault(t.Table));
        Assert.Empty(filesPerTable.Where(p => p.Value < (ParquetCompaction.IsDailyTable(p.Key) ? seeded.ArchiveStampDays.Count : stampMonths)).Select(p => p.Key));

        var problems = Read(connection =>
        {
            var found = new List<string>();
            foreach (var (table, timeColumn) in ArchiveService.ArchivableTables)
            {
                var hot = Count(connection, $"SELECT count(*) FROM {table} WHERE {timeColumn} <= {Ts(firstDayEnd)}");
                var viaView = Count(connection, $"SELECT count(*) FROM v_{table} WHERE {timeColumn} <= {Ts(firstDayEnd)}");
                var all = Count(connection, $"SELECT count(*) FROM v_{table}");
                if (hot != 0) found.Add($"{table}: {hot} rows of the oldest day are still in the hot table");
                if (viaView == 0) found.Add($"{table}: the oldest day is not in the view");
                if (all != seeded.RowsByTable[table]) found.Add($"{table}: the view holds {all} rows, {seeded.RowsByTable[table]} were seeded");
            }

            return found;
        });

        Assert.Empty(problems);
    }

    /// <summary>
    /// #11715: the reads behind get_top_queries_by_cpu and get_top_procedures_by_cpu floor last_execution_time at the window's start on the
    /// SERVER's clock, which comes from server_properties. A seed that stored a made-up UTC offset pushed the floor past every row and both
    /// tools answered with no rows. Called the way the tools call them (the server's clock read first, the default 24 hours).
    /// </summary>
    [Fact]
    public async Task TheCpuRankings_OnTheSeededStore_ReturnRows()
    {
        var seeded = _fixture.Seeded;
        using var duckDb = new DuckDbInitializer(seeded.StorePath);
        await duckDb.InitializeAsync();
        var data = new LocalDataService(duckDb);

        var clock = await data.GetServerClockAsync(seeded.ServerId);
        Assert.NotNull(clock);
        var now = DateTime.UtcNow;
        var queries = await data.GetTopQueriesByCpuAsync(seeded.ServerId, 24, 20, serverClock: clock, asOfUtc: now);
        var procedures = await data.GetTopProceduresByCpuAsync(seeded.ServerId, 24, 20, serverClock: clock, asOfUtc: now);

        Assert.NotEmpty(queries);
        Assert.NotEmpty(procedures);
    }

    /// <summary>
    /// #11715: the seeded system_health events hold only wait_info events, so the other eight get_health_parser_* reads answered with no rows and
    /// timed a read that did nothing. Every read the tools call, over the same 48 hours, returns rows on the seeded store.
    /// </summary>
    [Fact]
    public async Task TheHealthParserReads_OnTheSeededStore_ReturnRows()
    {
        var seeded = _fixture.Seeded;
        using var duckDb = new DuckDbInitializer(seeded.StorePath);
        await duckDb.InitializeAsync();
        var data = new LocalDataService(duckDb);
        var now = DateTime.UtcNow;
        var id = seeded.ServerId;

        Assert.NotEmpty(await data.GetSchedulerIssuesAsync(id, 48, asOfUtc: now));
        Assert.NotEmpty(await data.GetSevereErrorsAsync(id, 48, asOfUtc: now));
        Assert.NotEmpty(await data.GetMemoryConditionsAsync(id, 48, asOfUtc: now));
        Assert.NotEmpty(await data.GetCpuTasksAsync(id, 48, asOfUtc: now));
        Assert.NotEmpty(await data.GetIoIssuesAsync(id, 48, asOfUtc: now));
        Assert.NotEmpty(await data.GetSystemHealthAsync(id, 48, asOfUtc: now));
        Assert.NotEmpty(await data.GetMemoryNodeOomAsync(id, 48, asOfUtc: now));
        Assert.NotEmpty(await data.GetMemoryBrokerAsync(id, 48, asOfUtc: now));
        Assert.NotEmpty((await data.GetSignificantWaitsWithCaptureAsync(id, 48, asOfUtc: now)).Rows);
    }

    /// <summary>#11715: get_client_timeouts answered with no data because no attention row was a counter row. Its window now holds one the counter moved in.</summary>
    [Fact]
    public async Task TheAttentionCounter_OnTheSeededStore_HasMovedInTheNewestHours()
    {
        var seeded = _fixture.Seeded;
        using var duckDb = new DuckDbInitializer(seeded.StorePath);
        await duckDb.InitializeAsync();
        var data = new LocalDataService(duckDb);
        var now = DateTime.UtcNow;

        var (window, _) = await data.GetAttentionRangeAsync(seeded.ServerId, now.AddHours(-2), now, 20);
        var (kind, reading) = ClientTimeoutsRead.Classify(window, now);

        Assert.Equal(ClientTimeoutsKind.Data, kind);
        Assert.True(reading!.TotalCount > 0);
    }

    /// <summary>#11715: test_query_tag_rule tests a rule against the collectors' query sightings, and the seeded store held none, so it answered "nothing to test against".</summary>
    [Fact]
    public void TheQuerySightings_OnTheSeededStore_AreHeldForTheNewestHours()
    {
        var found = Read(connection => Count(connection,
            "SELECT count(*) FROM query_tag_sightings WHERE key_kind = 'hash' AND last_seen > current_timestamp::TIMESTAMP - INTERVAL 7 DAY"));
        Assert.True(found > 0);
    }

    /// <summary>#11715: audit_config reads the capture's real option names, so a capture holds them, at the values of a tuned server.</summary>
    [Fact]
    public void TheConfigCapture_HoldsTheOptionsAuditConfigReads()
    {
        var found = Read(connection => Count(connection,
            "SELECT count(*) FROM server_config WHERE configuration_name = 'max degree of parallelism' AND value_in_use = 8"));
        Assert.True(found > 0);
    }
}

/// <summary>
/// #11715: the seed's archive passes take <see cref="ArchiveService"/>'s one process-wide lock, and a pass that finds it taken returns at once
/// having written nothing. Every other archive test class has no collection, so they run side by side and take the lock from each other. This
/// collection runs alone, after the parallel ones, so neither the seed nor an archive test finds the lock taken by the other.
/// </summary>
[CollectionDefinition(LiteSpeedBudgetStoreCollection.Name, DisableParallelization = true)]
public sealed class LiteSpeedBudgetStoreCollection
{
    internal const string Name = "speed-budget-seed";
}
