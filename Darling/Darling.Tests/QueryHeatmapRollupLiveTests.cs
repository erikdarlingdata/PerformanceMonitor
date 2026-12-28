/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: this class mints its own scratch databases through ScratchPostgres and never touches another test's rows. */

/// <summary>
/// #8570: the query heat map reads whole hours from the hourly rollup at a bin width of 60 minutes or more, and the raw rows for the hours the
/// rollup does not hold. The raw read is the oracle: with one sample per query per hour the two routes must give the same cells.
/// </summary>
public sealed class QueryHeatmapRollupLiveTests
{
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #8570 heat map tests.";
    private const int ServerId = -857101;
    private const string ServerName = "a8570-heatmap";

    /// <summary><c>End</c> is a whole hour three hours back: the rollup is refreshed up to it, so the hour that starts at <c>End</c> is closed but not built.</summary>
    private sealed record Timeline(DateTime End)
    {
        public DateTime Utc(DateTime naive) => DateTime.SpecifyKind(naive, DateTimeKind.Utc);
    }

    private static Timeline NewTimeline()
    {
        /* The reply tests send the window's end as as_of, and the product refuses an as_of after its own clock. A pinned test clock ahead of the
           real clock (the 23:30 and 00:30 passes) would put that end in the future, so the timeline stands on the earlier of the two clocks. */
        var now = LiveClock.Now();
        var real = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        if (real < now)
        {
            now = real;
        }

        return new Timeline(new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified).AddHours(-3));
    }

    private sealed record Store(ScratchPostgres Scratch, NpgsqlConnection Connection);

    private static async Task<Store> CreateStoreAsync(CancellationToken ct)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        try
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
            Assert.SkipWhen(!timescaleEnabled, "The live #8570 heat map tests need TimescaleDB.");
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
            await Exec(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            return new Store(scratch, connection);
        }
        catch
        {
            await connection.DisposeAsync();
            await scratch.DisposeAsync();
            throw;
        }
    }

    private static async Task Exec(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task RefreshAsync(NpgsqlConnection connection, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var refresh = new NpgsqlCommand(
            $"CALL refresh_continuous_aggregate('collect.{TimescaleSupport.QueryStatsIntervalHourlyView}'::regclass, $1::timestamp, $2::timestamp)", connection);
        refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(from, DateTimeKind.Unspecified));
        refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(to, DateTimeKind.Unspecified));
        await refresh.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// <paramref name="hashes"/> queries, each with <paramref name="samplesPerHour"/> samples in every hour of [from, to). Query k runs 1 + k times in a
    /// sample (so the most-executed query of a cell is the highest k in it, with no ties) and takes 2 * 10^(k mod 4) * (1 + 2 * (hour mod 5)) ms an execution, so the
    /// queries land in different magnitude buckets and move between them from hour to hour. The text of a query never changes.
    /// </summary>
    private static async Task SeedAsync(NpgsqlConnection connection, DateTime from, DateTime to, int hashes, int samplesPerHour, CancellationToken ct)
    {
        var step = 40 / samplesPerHour;
        await using var command = new NpgsqlCommand(
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, query_text,
                  delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, total_logical_reads, sample_interval_seconds)
              SELECT $5::bigint + row_number() OVER (), x.h + ((10 + s * $6::int) * INTERVAL '1 minute'), $3, $4, 'Alpha',
                     '0xHM' || lpad(k::text, 3, '0'), '0xSH' || lpad(k::text, 3, '0'), 'SELECT ' || k,
                     1 + k,
                     (1 + k) * (pow(10, k % 4)::bigint * (1 + 2 * (floor(extract(epoch FROM x.h) / 3600)::bigint % 5)) * 1000),
                     (1 + k) * (2 * pow(10, k % 4)::bigint * (1 + 2 * (floor(extract(epoch FROM x.h) / 3600)::bigint % 5)) * 1000),
                     100, 1000, 3600
              FROM generate_series($1::timestamp, $2::timestamp - INTERVAL '1 hour', INTERVAL '1 hour') AS x(h)
              CROSS JOIN generate_series(0, $7::int - 1) AS k
              CROSS JOIN generate_series(0, $8::int - 1) AS s", connection);
        command.CommandTimeout = 300;
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(from, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(to, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next() + 1_000_000_000L);
        command.Parameters.AddWithValue(step);
        command.Parameters.AddWithValue(hashes);
        command.Parameters.AddWithValue(samplesPerHour);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static Task InsertAsync(NpgsqlConnection connection, DateTime at, string hash, long executions, long elapsedUs, CancellationToken ct)
        => DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, query_text,
                  delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, total_logical_reads, sample_interval_seconds)
              VALUES ($1, $2, $3, $4, 'Alpha', $5, $6, $7, $8, $9, $9, 100, 1000, 3600)",
            CollectionIdGenerator.Next(), at, ServerId, ServerName, hash, "0xSH" + hash, "SELECT " + hash, executions, elapsedUs);

    private static async Task<(NpgsqlDataSource Pg, RollupCoverage Coverage)> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var pg = NpgsqlDataSource.Create(scratch.ConnectionString);
        var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(pg, ct);
        return (pg, coverage);
    }

    private static Task<List<DarlingQueryHeatmapReader.HeatmapCellRow>> RawAsync(NpgsqlDataSource pg, HeatmapMetric metric, DateTime start, DateTime end, int bin, CancellationToken ct)
        => DarlingQueryHeatmapReader.GetQueryHeatmapAsync(pg, ServerId, metric, start, end, DatabaseFilter.One(null), bin, 5000, 80, ct);

    private static string AsOf(DateTime naive) => DateTime.SpecifyKind(naive, DateTimeKind.Utc).ToString("o");

    private static JsonElement Root(string json)
    {
        Assert.False(McpHelpers.IsErrorEnvelope(json), json);
        return JsonDocument.Parse(json).RootElement.Clone();
    }

    /// <summary>One sample per query per hour: the rollup's hour and the raw sample are the same figure, so both routes must give the same cell for cell
    /// at 60, 120 and 240 minute bins, for both metrics the rollup carries. The window starts and ends inside an hour, so both edges read raw.</summary>
    [Fact]
    public async Task RollupRoute_GivesTheRawCells_AtEveryWholeHourBin()
    {
        var ct = TestContext.Current.CancellationToken;
        var t = NewTimeline();
        var store = await CreateStoreAsync(ct);
        await using var scratch = store.Scratch;
        await using var connection = store.Connection;
        var bodySucceeded = false;
        try
        {
            await SeedAsync(connection, t.End.AddHours(-30), t.End.AddHours(1), hashes: 9, samplesPerHour: 1, ct);
            await RefreshAsync(connection, t.End.AddHours(-31), t.End, ct);
            var (pg, coverage) = await OpenAsync(scratch, ct);
            await using var _ = pg;
            var start = t.End.AddHours(-27).AddMinutes(5);
            var end = t.End.AddMinutes(30);

            foreach (var metric in new[] { HeatmapMetric.Duration, HeatmapMetric.Cpu })
            {
                foreach (var bin in new[] { 60, 120, 240 })
                {
                    var routed = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
                        pg, coverage, ServerId, metric, start, end, DatabaseFilter.One(null), bin, 5000, 80, ct);
                    var raw = await RawAsync(pg, metric, start, end, bin, ct);

                    Assert.Equal(DarlingQueryHeatmapReader.SourceHourlyRollup, routed.Source);
                    Assert.NotNull(routed.Rollup);
                    Assert.True(raw.Count > 10, "the seed should fill many cells");
                    Assert.True(raw.Select(r => r.BucketIndex).Distinct().Count() >= 3, "the seed should reach several magnitude buckets");
                    Assert.Equal(raw, routed.Rows);
                }
            }

            /* #13812: the most-executed query becomes a WAITFOR shell. Its cells are named by the next query, with the counts they had, on both routes. */
            var before = await RawAsync(pg, HeatmapMetric.Duration, start, end, 60, ct);
            Assert.Contains(before, r => r.TopQueryHash == "0xHM008" && r.QueryCount > 1);
            await Exec(connection, "UPDATE collect.query_stats SET query_text = 'WaitFor Delay ''00:00:01''' WHERE query_hash = '0xHM008'", ct);
            var after = await RawAsync(pg, HeatmapMetric.Duration, start, end, 60, ct);
            Assert.DoesNotContain(after, r => r.TopQueryHash == "0xHM008" && r.QueryCount > 1);
            Assert.Equal(before.Select(r => (r.TimeBucket, r.BucketIndex, r.QueryCount)), after.Select(r => (r.TimeBucket, r.BucketIndex, r.QueryCount)));
            var fromRollup = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
                pg, coverage, ServerId, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), 60, 5000, 80, ct);
            Assert.Equal(DarlingQueryHeatmapReader.SourceHourlyRollup, fromRollup.Source);
            Assert.Equal(after, fromRollup.Rows);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// #13812: a cell takes the name of its first query that is no WAITFOR shell, however many shells rank above it and also when a shell has no
    /// hash, from rollup hours and from the raw hour behind them. A cell of shells alone keeps the first one's name. The raw read is the oracle.
    /// </summary>
    [Fact]
    public async Task RollupRoute_NamesACellByItsFirstQueryBelowEveryShell()
    {
        var ct = TestContext.Current.CancellationToken;
        var t = NewTimeline();
        var store = await CreateStoreAsync(ct);
        await using var scratch = store.Scratch;
        await using var connection = store.Connection;
        var bodySucceeded = false;
        try
        {
            (int Hour, string[] Ranked, string Name)[] cells =
            [
                (-5, ["W1", "W2", "W3", "REAL", "LOW"], "REAL"),
                (-4, ["W7", "REAL"], "REAL"),
                (-3, ["W1", "W2", "W3", "W4", "W5", "W6", "REAL", "LOW"], "REAL"),
                (-2, ["W2", "W1"], "W2"),
                (-1, ["W1", "W2", "W3", "W4", "W5", "W6"], "W1"),
                (0, ["W3", "W2", "W1", "W7", "W4", "W5", "LOW", "REAL"], "LOW"),
            ];
            foreach (var (hour, ranked, _) in cells)
            {
                for (var i = 0; i < ranked.Length; i++)
                {
                    var executions = 100 - i;
                    await InsertAsync(connection, t.End.AddHours(hour).AddMinutes(10), ranked[i], executions, executions * 5_000, ct);
                }
            }

            await Exec(connection, "UPDATE collect.query_stats SET query_text = 'WAITFOR DELAY ' || length(query_hash) WHERE query_hash LIKE 'W%'", ct);
            await RefreshAsync(connection, t.End.AddHours(-7), t.End, ct);
            var (pg, coverage) = await OpenAsync(scratch, ct);
            await using var _ = pg;
            var start = t.End.AddHours(-6).AddMinutes(5);
            var end = t.End.AddMinutes(30);

            foreach (var bin in new[] { 60, 70, 240 })
            {
                var routed = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
                    pg, coverage, ServerId, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), bin, 5000, 80, ct);
                Assert.Equal(DarlingQueryHeatmapReader.SourceHourlyRollup, routed.Source);
                if (bin != 70) /* A 70-minute bin splits an hour's raw rows and not its rollup row. */
                {
                    Assert.Equal(await RawAsync(pg, HeatmapMetric.Duration, start, end, bin, ct), routed.Rows);
                }

                if (bin == 60)
                {
                    Assert.Equal(
                        cells.Select(c => (t.End.AddHours(c.Hour), c.Name, (long)c.Ranked.Length)),
                        routed.Rows.OrderBy(r => r.TimeBucket).Select(r => (r.TimeBucket, r.TopQueryHash, r.QueryCount)));
                }

                Assert.All(routed.Rows, r => Assert.Equal(r.TopQueryHash.StartsWith('W'), r.TopQueryText.StartsWith("WAITFOR", StringComparison.Ordinal)));
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>#13856: a zero or NULL hash is shared by statements that have nothing in common, so its rollup cell shows the text of none of them,
    /// and a WAITFOR that is the newest of them does not give the cell to another query.</summary>
    [Fact]
    public async Task RollupRoute_ShowsNoStatementOfAZeroHash()
    {
        const string Zero = "0x0000000000000000";
        var ct = TestContext.Current.CancellationToken;
        var t = NewTimeline();
        var store = await CreateStoreAsync(ct);
        await using var scratch = store.Scratch;
        await using var connection = store.Connection;
        var bodySucceeded = false;
        try
        {
            await InsertAsync(connection, t.End.AddHours(-4).AddMinutes(10), Zero, 100, 500_000, ct);
            await InsertAsync(connection, t.End.AddHours(-3).AddMinutes(10), "0xREAL", 100, 500_000, ct);
            await InsertAsync(connection, t.End.AddHours(-2).AddMinutes(10), Zero, 50, 250_000, ct);
            await Exec(connection, "UPDATE collect.query_stats SET query_text = 'SELECT newest' WHERE delta_execution_count = 50", ct);
            foreach (var (hour, ranked) in new (int, string[])[] { (-6, [Zero, "0xLOW"]), (-5, ["0xSHELL", "NONE", "0xLOW"]), (-1, [Zero, "NONE"]) })
            {
                for (var i = 0; i < ranked.Length; i++)
                {
                    await InsertAsync(connection, t.End.AddHours(hour).AddMinutes(20), ranked[i], 40 - i, (40 - i) * 5_000, ct);
                }
            }

            await Exec(connection, "UPDATE collect.query_stats SET query_text = 'WAITFOR DELAY' WHERE query_hash = '0xSHELL' OR collection_time = (SELECT MAX(collection_time) FROM collect.query_stats)", ct);
            await Exec(connection, "UPDATE collect.query_stats SET query_hash = NULL WHERE query_hash = 'NONE'", ct);
            await RefreshAsync(connection, t.End.AddHours(-7), t.End, ct);
            var (pg, coverage) = await OpenAsync(scratch, ct);
            await using var _ = pg;

            var routed = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
                pg, coverage, ServerId, HeatmapMetric.Duration, t.End.AddHours(-6), t.End, DatabaseFilter.One(null), 60, 5000, 80, ct);

            Assert.Equal(DarlingQueryHeatmapReader.SourceHourlyRollup, routed.Source);
            Assert.Equal([Zero, "", Zero, "0xREAL", Zero, Zero], routed.Rows.OrderBy(r => r.TimeBucket).Select(r => r.TopQueryHash));
            Assert.Equal("SELECT 0xREAL", routed.Rows.Single(r => r.TopQueryHash == "0xREAL").TopQueryText);
            Assert.All(routed.Rows.Where(r => r.TopQueryHash != "0xREAL"), r => Assert.StartsWith("-- no text", r.TopQueryText, StringComparison.Ordinal));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>A cell topped by a NULL hash keeps that name and its count, also when another hash ties it, and takes no text of the hash below.</summary>
    [Fact]
    public async Task RollupRoute_KeepsACellANullHashTops()
    {
        var ct = TestContext.Current.CancellationToken;
        var t = NewTimeline();
        var store = await CreateStoreAsync(ct);
        await using var scratch = store.Scratch;
        await using var connection = store.Connection;
        var bodySucceeded = false;
        try
        {
            foreach (var (hour, hash, executions) in new[] { (-3, "NONE", 40), (-3, "0xLOW", 30), (-2, "NONE", 40), (-2, "0xTIE", 40), (-1, "0xTOP", 40), (-1, "NONE", 30) })
            {
                await InsertAsync(connection, t.End.AddHours(hour).AddMinutes(10), hash, executions, executions * 5_000, ct);
            }

            await Exec(connection, "UPDATE collect.query_stats SET query_hash = NULL WHERE query_hash = 'NONE'", ct);
            await RefreshAsync(connection, t.End.AddHours(-5), t.End, ct);
            var (pg, coverage) = await OpenAsync(scratch, ct);
            await using var _ = pg;

            var routed = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
                pg, coverage, ServerId, HeatmapMetric.Duration, t.End.AddHours(-4), t.End, DatabaseFilter.One(null), 60, 5000, 80, ct);

            Assert.Equal(DarlingQueryHeatmapReader.SourceHourlyRollup, routed.Source);
            var rows = routed.Rows.OrderBy(r => r.TimeBucket).ToList();
            Assert.Equal([("", 2L), ("", 2L), ("0xTOP", 2L)], rows.Select(r => (r.TopQueryHash, r.QueryCount)));
            Assert.All(rows.Take(2), r => Assert.StartsWith("-- no text", r.TopQueryText, StringComparison.Ordinal));
            Assert.Equal("SELECT 0xTOP", rows[2].TopQueryText);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>#13896: the text of a hash that only a compressed chunk holds is looked up in the batches whose hash range can hold it, not in every
    /// batch of the chunk.</summary>
    [Fact]
    public async Task TextLookup_InACompressedChunk_ReadsOnlyTheBatchesThatCanHoldTheHash()
    {
        const int hashes = 5000;
        const int batchRows = 1000; /* The most rows TimescaleDB puts in one batch. */
        var ct = TestContext.Current.CancellationToken;
        var t = NewTimeline();
        var store = await CreateStoreAsync(ct);
        await using var scratch = store.Scratch;
        await using var connection = store.Connection;
        var bodySucceeded = false;
        try
        {
            /* The raw reads at the edges of the window remove no row of the seeded chunk: every batch holds only 12:10, outside both edges. */
            var hour = t.End.Date.AddDays(-3).AddHours(12);
            var start = hour.AddDays(-1).AddMinutes(5);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, query_text,
                      delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, total_logical_reads, sample_interval_seconds)
                  SELECT $1::bigint + k, $2::timestamp, $3, $4, 'Alpha', '0xHM' || lpad(k::text, 5, '0'), '0xSH' || k, 'SELECT ' || k, e.n, e.n * 5000, e.n * 5000, 100, 1000, 3600
                  FROM generate_series(1, $5::int) AS k
                  CROSS JOIN LATERAL (SELECT CASE WHEN k = $5::int / 2 THEN 100 ELSE 1 END AS n) AS e",
                CollectionIdGenerator.Next() + 1_000_000_000L, hour.AddMinutes(10), ServerId, ServerName, hashes);
            await RefreshAsync(connection, start.Date, t.End, ct);
            await Exec(connection, TimescaleSupport.EnableCompressionSql(QueryStatsCollector.Instance), ct);
            await Exec(connection, "SELECT compress_chunk(c, if_not_compressed => true) FROM show_chunks('collect.query_stats') AS c", ct);
            await Exec(connection, "ANALYZE collect.query_stats", ct);
            string chunk;
            await using (var command = new NpgsqlCommand("SELECT chunk_name FROM timescaledb_information.chunks WHERE hypertable_name = 'query_stats' AND is_compressed", connection))
            {
                chunk = (string)(await command.ExecuteScalarAsync(ct))!;
            }

            var (pg, coverage) = await OpenAsync(scratch, ct);
            await using var _ = pg;
            var plan = DarlingQueryHeatmapReader.PlanRollup(coverage, HeatmapMetric.Duration, 60, start, t.End);
            Assert.NotNull(plan);

            var root = await ExplainAsync(pg, DarlingQueryHeatmapReader.BuildQueryHeatmapRollupSql(HeatmapMetric.Duration, plan!.HourlyRelation), start, t.End, 60, plan, ct);
            var scans = ExecutedScans(root, chunk).ToList();
            Assert.Equal(1, scans.Sum(s => s.Returned));
            var removed = scans.Sum(s => s.Removed);
            Assert.True(removed < batchRows, $"the lookup of one hash read and threw away {removed} rows of a compressed chunk of {hashes}");

            var routed = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
                pg, coverage, ServerId, HeatmapMetric.Duration, start, t.End, DatabaseFilter.One(null), 60, 5000, 80, ct);
            var cell = Assert.Single(routed.Rows);
            Assert.Equal(("0xHM02500", "SELECT 2500", (long)hashes), (cell.TopQueryHash, cell.TopQueryText, cell.QueryCount));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>The rows each executed scan of <paramref name="chunk"/> returned and removed by its filter, over all its loops.</summary>
    private static IEnumerable<(double Returned, double Removed)> ExecutedScans(JsonElement node, string chunk)
    {
        if (node.TryGetProperty("Relation Name", out var relation) && relation.GetString() == chunk && node.GetProperty("Actual Loops").GetDouble() is > 0 and var loops)
        {
            yield return (node.GetProperty("Actual Rows").GetDouble() * loops, node.TryGetProperty("Rows Removed by Filter", out var removed) ? removed.GetDouble() * loops : 0);
        }

        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var scan in children.EnumerateArray().SelectMany(child => ExecutedScans(child, chunk)))
            {
                yield return scan;
            }
        }
    }

    /// <summary>The hour that starts at the rollup's ceiling is closed but not built, and the hour the window ends in is still open: both come from the raw rows, and
    /// the rollup serves no hour from its ceiling on.</summary>
    [Fact]
    public async Task HoursPastTheRollup_AndTheStillOpenHour_AreServedRaw()
    {
        var ct = TestContext.Current.CancellationToken;
        var t = NewTimeline();
        var store = await CreateStoreAsync(ct);
        await using var scratch = store.Scratch;
        await using var connection = store.Connection;
        var bodySucceeded = false;
        try
        {
            await SeedAsync(connection, t.End.AddHours(-6), t.End, hashes: 3, samplesPerHour: 1, ct);
            await RefreshAsync(connection, t.End.AddHours(-7), t.End, ct);

            /* Both of these arrive after the refresh: the rollup holds neither. PAST is in the hour that starts at the ceiling, OPEN in the hour the window ends in. */
            await InsertAsync(connection, t.End.AddMinutes(10), "PAST", 1, 5_000, ct);
            await InsertAsync(connection, t.End.AddHours(1).AddMinutes(10), "OPEN", 1, 5_000, ct);
            var (pg, coverage) = await OpenAsync(scratch, ct);
            await using var _ = pg;
            var start = t.End.AddHours(-5);
            var end = t.End.AddHours(1).AddMinutes(30);

            var routed = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
                pg, coverage, ServerId, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), 60, 5000, 80, ct);

            Assert.Equal(DarlingQueryHeatmapReader.SourceHourlyRollup, routed.Source);
            Assert.Equal(t.End, routed.Rollup!.ToUtc);
            Assert.Equal(start.AddHours(1), routed.Rollup.FromUtc); /* #10038: start is on the hour and exclusive, so the first whole hour is the next one. */
            var past = routed.Rows.Single(r => r.TopQueryHash == "PAST");
            Assert.Equal(t.End, past.TimeBucket);
            Assert.Equal("SELECT PAST", past.TopQueryText);
            var open = routed.Rows.Single(r => r.TopQueryHash == "OPEN");
            Assert.Equal(t.End.AddHours(1), open.TimeBucket);
            Assert.Equal(await RawAsync(pg, HeatmapMetric.Duration, start, end, 60, ct), routed.Rows);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>#10038: the window is (start, end], so a row stamped exactly at an on-the-hour start is not in it. The rollup route must leave it out
    /// as the raw read does, and a start one microsecond past the hour must agree too. A row at the hour and one a microsecond later are seeded, so a
    /// whole-hour read from the hour that starts at the window's start would count the first of them.</summary>
    [Fact]
    public async Task RollupRoute_LeavesOutTheRowAtAnOnTheHourStart_AsTheRawReadDoes()
    {
        var ct = TestContext.Current.CancellationToken;
        var t = NewTimeline();
        var store = await CreateStoreAsync(ct);
        await using var scratch = store.Scratch;
        await using var connection = store.Connection;
        var bodySucceeded = false;
        try
        {
            await SeedAsync(connection, t.End.AddHours(-8), t.End, hashes: 3, samplesPerHour: 1, ct);
            var edge = t.End.AddHours(-5);
            await InsertAsync(connection, edge, "ATHOUR", 100, 7_000_000, ct);
            await InsertAsync(connection, edge.AddTicks(10), "AFTER", 100, 7_000_000, ct);
            await RefreshAsync(connection, t.End.AddHours(-9), t.End, ct);
            var (pg, coverage) = await OpenAsync(scratch, ct);
            await using var _ = pg;
            var end = t.End.AddHours(1).AddMinutes(30);

            foreach (var start in new[] { edge, edge.AddTicks(10) })
            {
                var routed = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
                    pg, coverage, ServerId, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), 60, 5000, 80, ct);
                var raw = await RawAsync(pg, HeatmapMetric.Duration, start, end, 60, ct);

                Assert.Equal(DarlingQueryHeatmapReader.SourceHourlyRollup, routed.Source);
                Assert.Equal(edge.AddHours(1), routed.Rollup!.FromUtc);
                Assert.DoesNotContain(raw, r => r.TopQueryHash == "ATHOUR");
                Assert.Equal(raw, routed.Rows);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>A bin of 70 minutes is no multiple of an hour, so a bin edge falls inside some hours. Each rollup hour still counts once, in the bin that
    /// holds its start: one query per hour, so the cells' query counts add up to the hours, and each bin holds exactly the hours that start in it.</summary>
    [Fact]
    public async Task RollupRoute_AtA70MinuteBin_CountsEveryHourOnce_InTheBinHoldingItsStart()
    {
        var ct = TestContext.Current.CancellationToken;
        var t = NewTimeline();
        var store = await CreateStoreAsync(ct);
        await using var scratch = store.Scratch;
        await using var connection = store.Connection;
        var bodySucceeded = false;
        try
        {
            const int hours = 12;
            const int bin = 70;
            var first = t.End.AddHours(-hours);
            for (var i = 0; i < hours; i++)
            {
                await InsertAsync(connection, first.AddHours(i).AddMinutes(10), "H" + i.ToString("00"), 1, 5_000, ct);
            }

            await RefreshAsync(connection, first.AddHours(-1), t.End, ct);
            var (pg, coverage) = await OpenAsync(scratch, ct);
            await using var _ = pg;

            var routed = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
                pg, coverage, ServerId, HeatmapMetric.Duration, first.AddMinutes(-5), t.End.AddMinutes(30), DatabaseFilter.One(null), bin, 5000, 80, ct);

            Assert.Equal(DarlingQueryHeatmapReader.SourceHourlyRollup, routed.Source);
            Assert.Equal(first, routed.Rollup!.FromUtc);
            Assert.Equal(t.End, routed.Rollup.ToUtc);

            /* The bin an hour belongs to: the 70-minute step from 1970-01-01 00:00 that holds the hour's start. */
            var epoch = new DateTime(1970, 1, 1, 0, 0, 0, DateTimeKind.Unspecified);
            var expected = Enumerable.Range(0, hours)
                .Select(i => first.AddHours(i))
                .GroupBy(h => epoch.AddMinutes(Math.Floor((h - epoch).TotalMinutes / bin) * bin))
                .ToDictionary(g => g.Key, g => (long)g.Count());
            Assert.Contains(1L, expected.Values);
            Assert.Contains(2L, expected.Values);

            var actual = routed.Rows
                .GroupBy(r => r.TimeBucket)
                .ToDictionary(g => g.Key, g => g.Sum(r => r.QueryCount));
            Assert.Equal(expected.OrderBy(e => e.Key).ToArray(), actual.OrderBy(e => e.Key).ToArray());
            Assert.Equal(hours, routed.Rows.Sum(r => r.QueryCount));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>A bin under 60 minutes reads raw whatever the rollup holds, and so do the metrics the rollup cannot rebuild. Two samples in one hour land in two 30 minute bins.</summary>
    [Fact]
    public async Task NarrowBins_AndOtherMetrics_ReadRaw_AndTheReplyNamesTheSource()
    {
        var ct = TestContext.Current.CancellationToken;
        var t = NewTimeline();
        var store = await CreateStoreAsync(ct);
        await using var scratch = store.Scratch;
        await using var connection = store.Connection;
        var bodySucceeded = false;
        try
        {
            await SeedAsync(connection, t.End.AddHours(-6), t.End, hashes: 3, samplesPerHour: 1, ct);
            var hour = t.End.AddHours(-3);
            await InsertAsync(connection, hour.AddMinutes(40), "HALF", 1000, 500_000_000, ct);
            await InsertAsync(connection, hour.AddMinutes(20), "HALF", 1000, 5_000_000, ct);
            await RefreshAsync(connection, t.End.AddHours(-7), t.End, ct);
            var (pg, coverage) = await OpenAsync(scratch, ct);
            await using var _ = pg;
            var start = t.End.AddHours(-5);
            var end = t.End.AddMinutes(30);

            var narrow = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
                pg, coverage, ServerId, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), 30, 5000, 80, ct);
            Assert.Equal(DarlingQueryHeatmapReader.SourceRaw, narrow.Source);
            Assert.Null(narrow.Rollup);
            Assert.Equal(new[] { hour, hour.AddMinutes(30) }, narrow.Rows.Where(r => r.TopQueryHash == "HALF").Select(r => r.TimeBucket).OrderBy(x => x).ToArray());

            foreach (var metric in new[] { HeatmapMetric.LogicalReads, HeatmapMetric.LogicalWrites, HeatmapMetric.ExecutionCount })
            {
                var other = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
                    pg, coverage, ServerId, metric, start, end, DatabaseFilter.One(null), 60, 5000, 80, ct);
                Assert.Equal(DarlingQueryHeatmapReader.SourceRaw, other.Source);
            }

            /* The reply names the source: raw for 5 minute bins, the hourly rollup (with its span and the precision note) for 60. */
            var rawReply = Root(await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(pg, ServerName, 5, null, null, 30, 500, AsOf(end)));
            Assert.Equal("raw", rawReply.GetProperty("source").GetString());
            Assert.Equal(JsonValueKind.Null, rawReply.GetProperty("precision_note").ValueKind);
            Assert.Equal(JsonValueKind.Null, rawReply.GetProperty("rollup_from").ValueKind);

            var rollupReply = Root(await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(pg, ServerName, 5, null, null, 60, 500, AsOf(end)));
            Assert.Equal("hourly_rollup", rollupReply.GetProperty("source").GetString());
            Assert.Equal(t.Utc(t.End.AddHours(-4)).ToString("o"), rollupReply.GetProperty("rollup_from").GetString());
            Assert.Equal(t.Utc(t.End).ToString("o"), rollupReply.GetProperty("rollup_to").GetString());
            Assert.Equal(DarlingMcpQueryHeatmapTools.RollupPrecisionNote, rollupReply.GetProperty("precision_note").GetString());
            Assert.True(rollupReply.GetProperty("cell_count").GetInt32() > 0);

            var readsReply = Root(await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(pg, ServerName, 5, "logical_reads", null, 60, 500, AsOf(end)));
            Assert.Equal("raw", readsReply.GetProperty("source").GetString());
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>A store whose rollup holds nothing reads raw at every width.</summary>
    [Fact]
    public async Task UnbuiltRollup_ReadsRaw()
    {
        var ct = TestContext.Current.CancellationToken;
        var t = NewTimeline();
        var store = await CreateStoreAsync(ct);
        await using var scratch = store.Scratch;
        await using var connection = store.Connection;
        var bodySucceeded = false;
        try
        {
            await SeedAsync(connection, t.End.AddHours(-6), t.End, hashes: 3, samplesPerHour: 1, ct);
            var (pg, coverage) = await OpenAsync(scratch, ct);
            await using var _ = pg;
            var routed = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
                pg, coverage, ServerId, HeatmapMetric.Duration, t.End.AddHours(-5), t.End.AddMinutes(30), DatabaseFilter.One(null), 60, 5000, 80, ct);
            Assert.Equal(DarlingQueryHeatmapReader.SourceRaw, routed.Source);
            Assert.NotEmpty(routed.Rows);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>A seven day read at six hour bins touches fewer data pages than the raw read does. The seed is a 12-sample hour of 60 queries, so the raw read
    /// walks twelve times the rows the rollup holds. The pages the winners' text lookups read are counted too (the rollup statement carries them).</summary>
    [Fact]
    public async Task SevenDayRead_TouchesFewerPagesThanTheRawRead()
    {
        var ct = TestContext.Current.CancellationToken;
        var t = NewTimeline();
        var store = await CreateStoreAsync(ct);
        await using var scratch = store.Scratch;
        await using var connection = store.Connection;
        var bodySucceeded = false;
        try
        {
            await SeedAsync(connection, t.End.AddHours(-170), t.End, hashes: 60, samplesPerHour: 12, ct);
            await RefreshAsync(connection, t.End.AddHours(-171), t.End, ct);
            await Exec(connection, "ANALYZE collect.query_stats", ct);
            await Exec(connection, $"ANALYZE collect.{TimescaleSupport.QueryStatsIntervalHourlyView}", ct);
            var (pg, coverage) = await OpenAsync(scratch, ct);
            await using var _ = pg;
            var start = t.End.AddHours(-168);
            var end = t.End.AddMinutes(30);
            var plan = DarlingQueryHeatmapReader.PlanRollup(coverage, HeatmapMetric.Duration, 360, start, end);
            Assert.NotNull(plan);

            var rollupPages = await PagesAsync(pg, DarlingQueryHeatmapReader.BuildQueryHeatmapRollupSql(HeatmapMetric.Duration, plan!.HourlyRelation), start, end, 360, plan, ct);
            var rawPages = await PagesAsync(pg, DarlingQueryHeatmapReader.BuildQueryHeatmapSql(HeatmapMetric.Duration), start, end, 360, null, ct);

            /* The same cells come back, on top of fewer pages. */
            var routed = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
                pg, coverage, ServerId, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), 360, 5000, 80, ct);
            Assert.Equal(DarlingQueryHeatmapReader.SourceHourlyRollup, routed.Source);
            Assert.NotEmpty(routed.Rows);
            Assert.True(rollupPages * 3 < rawPages, $"rollup read {rollupPages} data pages, raw read {rawPages}");
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    private static async Task<long> PagesAsync(
        NpgsqlDataSource pg, string sql, DateTime start, DateTime end, int bin, DarlingQueryHeatmapReader.HeatmapRollupPlan? plan, CancellationToken ct)
        => ExplainBuffers.DataPages(await ExplainAsync(pg, sql, start, end, bin, plan, ct));

    private static async Task<JsonElement> ExplainAsync(
        NpgsqlDataSource pg, string sql, DateTime start, DateTime end, int bin, DarlingQueryHeatmapReader.HeatmapRollupPlan? plan, CancellationToken ct)
    {
        await using var command = pg.CreateCommand("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql);
        DarlingMcpReadParameters.AddWindow(command, ServerId, start, end);
        command.Parameters.Add(DatabaseFilter.One(null).Parameter());
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = bin });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 5000 });
        if (plan is not null)
        {
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = plan.FromUtc, NpgsqlDbType = NpgsqlDbType.Timestamp });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = plan.ToUtc, NpgsqlDbType = NpgsqlDbType.Timestamp });
        }

        var json = (string)(await command.ExecuteScalarAsync(ct))!;
        using var doc = JsonDocument.Parse(json);
        return doc.RootElement[0].GetProperty("Plan").Clone();
    }
}
