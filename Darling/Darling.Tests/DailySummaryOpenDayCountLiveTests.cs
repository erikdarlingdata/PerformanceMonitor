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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11784: the hourly tier's unique-query count with a held daily reads the open day once, each hour from one source (the io hourly for an hour it holds,
/// raw for the rest), and the days above the newest held daily day in one range read of the io hourly.
///
/// <para><b>The store.</b> T is a fixed day. Raw rows run every hour from T-4 to T 14:00, five hashes an hour. The io hourly holds T-4 to T 12:00 and the
/// io daily T-4 to T-2, so T-1 is a day above the newest held daily day and T is the open day. Each fact plants a hash where its case needs it.
/// <b>Own store</b> (<c>#1776 own-store</c>): each test mints its own scratch database.</para>
/// </summary>
public sealed class DailySummaryOpenDayCountLiveTests
{
    private const int ServerId = 11784;
    private const int Common = 5;
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #11784 tests.";

    private static readonly DateTime T = new(2026, 3, 10, 0, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime Start = T.AddDays(-3);
    private static readonly DateTime End = T.AddDays(1);

    /// <summary>A hash only past the newest io hourly bucket. With no hole and raw whole, every day equals the raw-only count.</summary>
    [Fact]
    public async Task TheCleanOpenDay_EqualsTheRawOnlyCount_OnEveryDay()
    {
        await using var store = await StoreAsync(plants: [(T.AddHours(13).AddMinutes(40), "LATE")], ioHourlyHoles: [], rawTrimTo: null);
        var counts = await CountsAsync(store, store.Sql);
        Assert.Equal(await CountsAsync(store, DailySummarySql.RangeSql), counts);
        Assert.Equal(Common + 1, counts[T]);
    }

    /// <summary>A hole in the open day's io hourly, with a hash only inside it: the hour reads raw, so the day equals the raw-only count.</summary>
    [Fact]
    public async Task AHoleInTheOpenDaysIoHourly_ReadsThatHourFromRaw_AndEqualsTheRawOnlyCount()
    {
        await using var store = await StoreAsync(
            plants: [(T.AddHours(13).AddMinutes(40), "LATE"), (T.AddHours(6).AddMinutes(30), "HOLE")], ioHourlyHoles: [T.AddHours(6)], rawTrimTo: null);
        var counts = await CountsAsync(store, store.Sql);
        Assert.Equal(await CountsAsync(store, DailySummarySql.RangeSql), counts);
        Assert.Equal(Common + 2, counts[T]);
    }

    /// <summary>
    /// Raw trimmed at the start of the open day while the io hourly still holds those hours, a hash only in the trimmed hours and one only past the newest
    /// bucket: the day counts both, the seeded count, which is more than either half alone.
    /// </summary>
    [Fact]
    public async Task RawTrimmedAtTheOpenDaysStart_CountsTheIoHourlysPairsForThoseHours()
    {
        await using var store = await StoreAsync(
            plants: [(T.AddHours(13).AddMinutes(40), "LATE"), (T.AddHours(1).AddMinutes(30), "TRIMMED")], ioHourlyHoles: [], rawTrimTo: T.AddHours(3));
        var counts = await CountsAsync(store, store.Sql);
        Assert.Equal(Common + 2, counts[T]);
        Assert.Equal(Common + 1, (await CountsAsync(store, DailySummarySql.RangeSql))[T]);
    }

    /// <summary>
    /// A day above the newest held daily day with an io hourly hole, a hash only inside it: the day counts the hours the io hourly holds, as the per-day read
    /// did, and is not NULL. Raw is read only from the open day on.
    /// </summary>
    [Fact]
    public async Task AnHourHoleOnADayAboveTheNewestHeldDailyDay_CountsTheHeldHours()
    {
        await using var store = await StoreAsync(
            plants: [(T.AddDays(-1).AddHours(5).AddMinutes(30), "YHOLE")], ioHourlyHoles: [T.AddDays(-1).AddHours(5)], rawTrimTo: null);
        var counts = await CountsAsync(store, store.Sql);
        Assert.Equal(Common, counts[T.AddDays(-1)]);
        Assert.Equal(Common + 1, (await CountsAsync(store, DailySummarySql.RangeSql))[T.AddDays(-1)]);
    }

    /// <summary>
    /// The work, from <c>EXPLAIN (ANALYZE, FORMAT JSON)</c>: the raw rows read are at most those of the hours the io hourly does not hold (the hole and the
    /// hours past the newest bucket), and no io hourly scan inside a loop returns more than one row a loop (a probe), so no day is read by a per-day scan.
    /// </summary>
    [Fact]
    public async Task TheOpenDayReadsRawOnlyForTheUnheldHours_AndTheRecentDaysInOneScan()
    {
        await using var store = await StoreAsync(
            plants: [(T.AddHours(13).AddMinutes(40), "LATE"), (T.AddHours(6).AddMinutes(30), "HOLE")], ioHourlyHoles: [T.AddHours(6)], rawTrimTo: null);
        var unheld = await ScalarAsync<long>(store.Connection,
            $"SELECT count(*) FROM collect.query_stats WHERE server_id = {ServerId} AND ((collection_time >= '{Ts(T.AddHours(6))}' AND collection_time < '{Ts(T.AddHours(7))}') OR (collection_time >= '{Ts(T.AddHours(13))}' AND collection_time < '{Ts(End)}'))", store.Ct);
        var openDay = await ScalarAsync<long>(store.Connection,
            $"SELECT count(*) FROM collect.query_stats WHERE server_id = {ServerId} AND collection_time >= '{Ts(T)}' AND collection_time < '{Ts(End)}'", store.Ct);
        Assert.True(unheld > 0 && openDay > unheld * 2, $"the seed gives the open day more held raw rows than unheld ones: {openDay} and {unheld}");

        var plan = await ExplainAsync(store, store.Sql);
        var rawChunks = await ChunksAsync(store.Connection, "collect", "query_stats", store.Ct);
        var rawRead = ExplainBuffers.RowsReadAtLeast(plan, rawChunks);
        Assert.True(rawRead <= unheld,
            $"the statement read at least {rawRead} raw rows, more than the {unheld} of the hours the io hourly does not hold. Scans: " + ScanNodes(plan, rawChunks));

        var materialization = await TimescaleSupport.ResolveMaterializationAsync(store.Connection, TimescaleSupport.QueryStatsIoHourlyView, store.Ct);
        Assert.NotNull(materialization);
        var hourly = await ChunksAsync(store.Connection, materialization!.Value.Schema, materialization.Value.Name, store.Ct);
        var looped = LoopedScans(plan, hourly);
        Assert.True(looped.All(s => s.RowsPerLoop <= 1.0),
            "an io hourly scan inside a loop returned more than one row a loop: " + string.Join(", ", looped.Select(s => $"{s.Name} rows {s.RowsPerLoop} loops {s.Loops}")));
    }

    private sealed class Store : IAsyncDisposable
    {
        public required ScratchPostgres Scratch { get; init; }

        public required NpgsqlConnection Connection { get; init; }

        public string Sql { get; set; } = string.Empty;

        public required CancellationToken Ct { get; init; }

        public async ValueTask DisposeAsync()
        {
            await Connection.DisposeAsync();
            await Scratch.DisposeAsync();
        }
    }

    /// <summary>
    /// The store of the class summary with <paramref name="plants"/> added, the rollups refreshed, then <paramref name="ioHourlyHoles"/> deleted from the io
    /// hourly and raw deleted from T up to <paramref name="rawTrimTo"/>.
    /// </summary>
    private static async Task<Store> StoreAsync((DateTime At, string Hash)[] plants, DateTime[] ioHourlyHoles, DateTime? rawTrimTo)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        var store = new Store { Scratch = scratch, Connection = new NpgsqlConnection(scratch.ConnectionString), Ct = ct };
        try
        {
            store.Sql = await SeedAsync(scratch, store.Connection, plants, ioHourlyHoles, rawTrimTo, ct);
            return store;
        }
        catch
        {
            await store.DisposeAsync();
            throw;
        }
    }

    private static async Task<string> SeedAsync(
        ScratchPostgres scratch, NpgsqlConnection connection, (DateTime At, string Hash)[] plants, DateTime[] ioHourlyHoles, DateTime? rawTrimTo, CancellationToken ct)
    {
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.SkipWhen(!await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct), "The live #11784 tests need TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        await ExecuteAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        await ExecuteAsync(connection, $"""
            INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
                                             delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
            SELECT 1178400000 + row_number() OVER (ORDER BY h.t, k.k), h.t + k.k * interval '7 minutes', {ServerId}, 'open-day-server', 'Sales',
                   'C' || k.k, '0x01', 10, 10, 1, 120
            FROM generate_series('{Ts(T.AddDays(-4))}'::timestamp, '{Ts(T.AddHours(14))}'::timestamp, interval '1 hour') AS h(t)
            CROSS JOIN generate_series(1, {Common}) AS k(k)
            """, ct);
        var id = 1178490000L;
        foreach (var (at, hash) in plants)
        {
            await ExecuteAsync(connection, $"""
                INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
                                                 delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
                VALUES ({id++}, '{Ts(at)}', {ServerId}, 'open-day-server', 'Sales', '{hash}', '0x01', 10, 10, 1, 120)
                """, ct);
        }

        await ExecuteAsync(connection, "ANALYZE collect.query_stats", ct);

        /* The hourlies hold T-4 to T 12:00 (the newest bucket ends at T 13:00), the dailies T-4 to T-2. */
        await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, T.AddDays(-5), T.AddHours(13), ct);
        await RefreshAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, T.AddDays(-5), T.AddHours(13), ct);
        await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalDailyView, T.AddDays(-5), T.AddDays(-1), ct);
        await RefreshAsync(connection, TimescaleSupport.QueryStatsIoDailyView, T.AddDays(-5), T.AddDays(-1), ct);

        var ioHourly = await TimescaleSupport.ResolveMaterializationAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, ct);
        Assert.NotNull(ioHourly);
        foreach (var hole in ioHourlyHoles)
        {
            await ExecuteAsync(connection, $"DELETE FROM \"{ioHourly!.Value.Schema}\".\"{ioHourly.Value.Name}\" WHERE server_id = {ServerId} AND bucket = '{Ts(hole)}'", ct);
        }

        if (rawTrimTo is DateTime trim)
        {
            await ExecuteAsync(connection, $"DELETE FROM collect.query_stats WHERE server_id = {ServerId} AND collection_time >= '{Ts(T)}' AND collection_time < '{Ts(trim)}'", ct);
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var coverage = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, await TimescaleSupport.DetectRollupsAsync(dataSource, ct), ct);
        var sql = DailySummarySql.RangeSqlFor(RetentionTier.Hourly, coverage, Start);
        Assert.True(sql.Contains("queries_daily_cnt AS (", StringComparison.Ordinal),
            "the hourly tier over the io hourly must count its held days from the plain io daily. The statement read:\n" + sql);
        return sql;
    }

    /// <summary>Each returned day's unique-query count over [Start, End), NULL as -1.</summary>
    private static async Task<Dictionary<DateTime, long>> CountsAsync(Store store, string sql)
    {
        await ExecuteAsync(store.Connection, "DEALLOCATE ALL", store.Ct);
        await ExecuteAsync(store.Connection, $"PREPARE open_day_q({DailySummaryRunBinder.PrepareTypes}) AS {sql}", store.Ct);
        var args = await DailySummaryRunBinder.ExecuteArgsAsync(store.Connection, ServerId, Start, End, store.Ct);
        await using var command = new NpgsqlCommand($"EXECUTE open_day_q({args})", store.Connection) { CommandTimeout = 300 };
        var counts = new Dictionary<DateTime, long>();
        await using var reader = await command.ExecuteReaderAsync(store.Ct);
        while (await reader.ReadAsync(store.Ct))
        {
            counts[reader.GetDateTime(0)] = reader.IsDBNull(3) ? -1L : Convert.ToInt64(reader.GetValue(3), CultureInfo.InvariantCulture);
        }

        return counts;
    }

    private static async Task<string> ExplainAsync(Store store, string sql)
    {
        await ExecuteAsync(store.Connection, "SET max_parallel_workers_per_gather = 0", store.Ct);
        await ExecuteAsync(store.Connection, "DEALLOCATE ALL", store.Ct);
        await ExecuteAsync(store.Connection, $"PREPARE open_day_x({DailySummaryRunBinder.PrepareTypes}) AS {sql}", store.Ct);
        var args = await DailySummaryRunBinder.ExecuteArgsAsync(store.Connection, ServerId, Start, End, store.Ct);
        return Convert.ToString(await ScalarAsync<object>(store.Connection, $"EXPLAIN (ANALYZE, FORMAT JSON) EXECUTE open_day_x({args})", store.Ct), CultureInfo.InvariantCulture)!;
    }

    /// <summary>The scans over <paramref name="relations"/> that ran more than one loop, with their rows a loop.</summary>
    private static List<(string Name, double RowsPerLoop, double Loops)> LoopedScans(string plan, ISet<string> relations)
    {
        using var document = JsonDocument.Parse(plan, new JsonDocumentOptions { MaxDepth = 512 });
        var found = new List<(string Name, double RowsPerLoop, double Loops)>();
        Walk(document.RootElement[0].GetProperty("Plan"));
        return found;

        void Walk(JsonElement node)
        {
            if (node.TryGetProperty("Relation Name", out var name) && relations.Contains(name.GetString() ?? string.Empty)
                && node.TryGetProperty("Actual Loops", out var loops) && loops.GetDouble() > 1)
            {
                found.Add((name.GetString()!, node.GetProperty("Actual Rows").GetDouble(), loops.GetDouble()));
            }

            if (node.TryGetProperty("Plans", out var children))
            {
                foreach (var child in children.EnumerateArray())
                {
                    Walk(child);
                }
            }
        }
    }

    /// <summary>Each node over <paramref name="relations"/>: relation, node type, rows, loops and the nearest subplan above it.</summary>
    private static string ScanNodes(string plan, ISet<string> relations)
    {
        using var document = JsonDocument.Parse(plan, new JsonDocumentOptions { MaxDepth = 512 });
        var lines = new List<string>();
        Walk(document.RootElement[0].GetProperty("Plan"), "main");
        return string.Join(" | ", lines);

        void Walk(JsonElement node, string scope)
        {
            if (node.TryGetProperty("Subplan Name", out var sub))
            {
                scope = sub.GetString() ?? scope;
            }

            if (node.TryGetProperty("Relation Name", out var name) && relations.Contains(name.GetString() ?? string.Empty))
            {
                var rows = node.TryGetProperty("Actual Rows", out var r) ? r.GetRawText() : "?";
                var loops = node.TryGetProperty("Actual Loops", out var l) ? l.GetRawText() : "?";
                var type = node.TryGetProperty("Custom Plan Provider", out var p) ? p.GetString() : node.GetProperty("Node Type").GetString();
                lines.Add($"{name.GetString()} {type} rows {rows} loops {loops} in {scope}");
            }

            if (node.TryGetProperty("Plans", out var children))
            {
                foreach (var child in children.EnumerateArray())
                {
                    Walk(child, scope);
                }
            }
        }
    }

    /// <summary>
    /// The chunk names of the hypertable <paramref name="schema"/>.<paramref name="table"/>, which the plan's scan nodes carry. Not the hypertable's own
    /// name: the ChunkAppend above the chunk scans carries it with their rows, so it would count them twice.
    /// </summary>
    private static async Task<HashSet<string>> ChunksAsync(NpgsqlConnection connection, string schema, string table, CancellationToken ct)
    {
        var names = new HashSet<string>(StringComparer.Ordinal);
        await using var chunks = new NpgsqlCommand("SELECT chunk_name FROM timescaledb_information.chunks WHERE hypertable_schema = $1 AND hypertable_name = $2", connection);
        chunks.Parameters.AddWithValue(schema);
        chunks.Parameters.AddWithValue(table);
        await using var reader = await chunks.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            names.Add(reader.GetString(0));
        }

        Assert.True(names.Count > 0, $"{schema}.{table} has no chunk");
        return names;
    }

    private static Task RefreshAsync(NpgsqlConnection connection, string view, DateTime from, DateTime to, CancellationToken ct)
        => ExecuteAsync(connection, $"CALL refresh_continuous_aggregate('collect.{view}'::regclass, '{Ts(from)}'::timestamp, '{Ts(to)}'::timestamp)", ct);

    private static string Ts(DateTime value) => value.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture);

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<TValue> ScalarAsync<TValue>(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        return (TValue)(await command.ExecuteScalarAsync(ct))!;
    }
}
