/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using Line = (string Database, string Schema, string Object, string Type, long Executions, long CpuUs, long ElapsedUs);

namespace Darling.Tests;

/// <summary>
/// #11878: the top-procedures mid route's per-winner seek reads a winner with a NULL database or object NULL-safely, so a NULL-key winner's rows
/// are summed on their own key and ranked at the winner's own place. The store has the interval hourly rollup (the mid), the name index (the seek)
/// and rows on both sides of the seek boundary (a day before now): the rows after it are read per winner, the rows before it by the join.
///
/// <para><b>The seed.</b> A window of 48 whole hours ending at the current hour. An anchor row in the first mid hour gives the rollup a floor at the
/// mid's start. One keyed procedure has a row 36 hours back (before the boundary) and a row 6 hours back (after it). Each test adds its own
/// procedures. Every row is an honest sample (interval 300). Each test pins the page as literals.</para>
///
/// <para><b>#1776 own-store</b>: each test mints a scratch database, because it builds continuous aggregates the shared fixture must never inherit.</para>
/// </summary>
public sealed class TopProceduresMidSeekNullKeyLiveTests
{
    private const int ServerId = -1187801;
    private const string ServerName = "a11878-mid-seek-null-key";
    private const int Top = 10;

    /// <summary>One sample: <c>HoursBack</c> hours and <c>Minute</c> minutes after the hour that many hours before the window's end.</summary>
    private sealed record Seed(int HoursBack, int Minute, string? Database, string? Schema, string? Object, string Type, long Executions, long Cpu, long Elapsed);

    private static readonly Seed[] Common =
    [
        new(47, 5, "Sales", "dbo", "usp_Anchor", "P", 1, 10, 20),
        new(36, 5, "Sales", "dbo", "usp_Keyed", "P", 2, 500, 900),
        new(6, 0, "Sales", "dbo", "usp_Keyed", "P", 3, 700, 1100),
    ];

    private static readonly Line Anchor = ("Sales", "dbo", "usp_Anchor", "P", 1, 10, 20);

    private static readonly Line Keyed = ("Sales", "dbo", "usp_Keyed", "P", 5, 1200, 2000);

    private static DateTime FloorToHour(DateTime t) => new(t.Year, t.Month, t.Day, t.Hour, 0, 0, DateTimeKind.Unspecified);

    /// <summary>A NULL-database winner with two samples after the seek boundary: its sums and its place (first by CPU) come back.</summary>
    [Fact]
    public Task ANullDatabaseWinner_ComesBackWithItsSums_AndItsRankPlace() =>
        WithMidStoreAsync(
            [
                new(6, 0, null, "dbo", "usp_NullDb", "P", 4, 900, 1500),
                new(5, 0, null, "dbo", "usp_NullDb", "P", 6, 1100, 1800),
            ],
            async (source, start, end, ct) =>
            {
                var page = await ReadPageAsync(source, start, end, servedByMid: true, ct);

                Line[] expected =
                [
                    ("", "dbo", "usp_NullDb", "P", 10, 2000, 3300),
                    Keyed,
                    Anchor,
                ];
                Assert.Equal(expected, page);
            });

    /// <summary>A winner with a database and a NULL object, two samples after the seek boundary: its sums and its place (first by CPU) come back.</summary>
    [Fact]
    public Task ANullObjectWinner_ComesBackWithItsSums_AndItsRankPlace() =>
        WithMidStoreAsync(
            [
                new(4, 0, "Sales", "dbo", null, "P", 7, 1500, 2500),
                new(3, 0, "Sales", "dbo", null, "P", 2, 300, 500),
            ],
            async (source, start, end, ct) =>
            {
                var page = await ReadPageAsync(source, start, end, servedByMid: true, ct);

                Line[] expected =
                [
                    ("Sales", "dbo", "", "P", 9, 1800, 3000),
                    Keyed,
                    Anchor,
                ];
                Assert.Equal(expected, page);
            });

    /// <summary>
    /// One NULL-database name holds two object types. The seek statement returns one row per type, each with its own sums, both at the winner's
    /// place (ordered by type). The routed read sees a repeated name in that page and reads the raw statement instead, whose page ranks each type on
    /// its own CPU. Both pages are pinned.
    /// </summary>
    [Fact]
    public Task TwoObjectTypesUnderOneNullKeyName_EachKeepsItsOwnSums() =>
        WithMidStoreAsync(
            [
                new(6, 0, null, "dbo", "usp_TwoTypes", "P", 3, 600, 1000),
                new(5, 0, null, "dbo", "usp_TwoTypes", "P", 2, 400, 700),
                new(4, 0, null, "dbo", "usp_TwoTypes", "FN", 4, 300, 400),
            ],
            async (source, start, end, ct) =>
            {
                var seek = await RunSeekStatementAsync(source, start, end, ct);

                Line[] expectedSeek =
                [
                    ("", "dbo", "usp_TwoTypes", "FN", 4, 300, 400),
                    ("", "dbo", "usp_TwoTypes", "P", 5, 1000, 1700),
                    Keyed,
                    Anchor,
                ];
                Assert.Equal(expectedSeek, seek);

                var page = await ReadPageAsync(source, start, end, servedByMid: false, ct);

                Line[] expectedRaw =
                [
                    Keyed,
                    ("", "dbo", "usp_TwoTypes", "P", 5, 1000, 1700),
                    ("", "dbo", "usp_TwoTypes", "FN", 4, 300, 400),
                    Anchor,
                ];
                Assert.Equal(expectedRaw, page);
            });

    /// <summary>No winner has a NULL key: the page is the keyed winners alone.</summary>
    [Fact]
    public Task WithNoNullKeyWinner_ThePageIsTheKeyedWinnersAlone() =>
        WithMidStoreAsync(
            [
                new(5, 0, "Sales", "dbo", "usp_Other", "P", 3, 800, 1200),
            ],
            async (source, start, end, ct) =>
            {
                var page = await ReadPageAsync(source, start, end, servedByMid: true, ct);

                Line[] expected =
                [
                    Keyed,
                    ("Sales", "dbo", "usp_Other", "P", 3, 800, 1200),
                    Anchor,
                ];
                Assert.Equal(expected, page);
            });

    /// <summary>A NULL-database winner with a sample before the seek boundary and two after it: the one row adds the part the join reads and the parts the seek reads.</summary>
    [Fact]
    public Task ANullKeyWinnerOnBothSidesOfTheSeekBoundary_AddsTheTwoParts() =>
        WithMidStoreAsync(
            [
                new(36, 10, null, "dbo", "usp_NullBoth", "P", 5, 700, 1300),
                new(6, 0, null, "dbo", "usp_NullBoth", "P", 3, 900, 1700),
                new(5, 0, null, "dbo", "usp_NullBoth", "P", 2, 400, 600),
            ],
            async (source, start, end, ct) =>
            {
                var page = await ReadPageAsync(source, start, end, servedByMid: true, ct);

                Line[] expected =
                [
                    ("", "dbo", "usp_NullBoth", "P", 10, 2000, 3600),
                    Keyed,
                    Anchor,
                ];
                Assert.Equal(expected, page);
            });

    /// <summary>
    /// Three NULL-key winners on one page: a NULL database, a NULL object under a known database, and both NULL (all in schema dbo), plus a NULL
    /// object under a second database. Each winner is read through its own arm of the seek statement, so each comes back with its own sums at its own
    /// place, and the second database's NULL-object rows are not added to the first database's winner.
    /// </summary>
    [Fact]
    public Task MixedNullKeyWinnersOnOnePage_EachKeepsItsOwnSumsAndRankPlace() =>
        WithMidStoreAsync(
            [
                new(6, 0, null, "dbo", "usp_NullDb", "P", 2, 1300, 2100),
                new(5, 0, null, "dbo", "usp_NullDb", "P", 3, 1500, 2400),
                new(4, 0, "Sales", "dbo", null, "P", 7, 1000, 1700),
                new(3, 0, "Sales", "dbo", null, "P", 2, 600, 900),
                new(4, 0, null, "dbo", null, "P", 4, 2200, 3100),
                new(3, 0, null, "dbo", null, "P", 1, 500, 800),
                new(5, 0, "Other", "dbo", null, "P", 3, 400, 700),
                new(4, 0, "Other", "dbo", null, "P", 1, 300, 500),
            ],
            async (source, start, end, ct) =>
            {
                var page = await ReadPageAsync(source, start, end, servedByMid: true, ct);

                Line[] expected =
                [
                    ("", "dbo", "usp_NullDb", "P", 5, 2800, 4500),
                    ("", "dbo", "", "P", 5, 2700, 3900),
                    ("Sales", "dbo", "", "P", 9, 1600, 2600),
                    Keyed,
                    ("Other", "dbo", "", "P", 4, 700, 1200),
                    Anchor,
                ];
                Assert.Equal(expected, page);
            });

    /// <summary>#14007: the seek statement reads raw rows with plain index scans off, and the setting ends with the read. A view over the table counts
    /// the reads under each setting, in sequences because the read's transaction is rolled back.</summary>
    [Fact]
    public Task TheSeekRead_TurnsPlainIndexScansOff_ForItselfOnly() =>
        WithMidStoreAsync(
            [],
            async (source, start, end, ct) =>
            {
                await using (var connection = await source.OpenConnectionAsync(ct))
                {
                    await RunAsync(connection, """
                        CREATE SCHEMA spy;
                        CREATE SEQUENCE spy.prefetched;
                        CREATE SEQUENCE spy.indexed;
                        CREATE VIEW spy.procedure_stats AS
                        SELECT *
                        FROM collect.procedure_stats
                        WHERE nextval(CASE current_setting('enable_indexscan') WHEN 'off' THEN 'spy.prefetched' ELSE 'spy.indexed' END::regclass) > 0;
                        """, ct);
                }

                Assert.Contains(Keyed, await ReadPageAsync(source, start, end, servedByMid: true, ct));

                await using var after = await source.OpenConnectionAsync(ct);
                await using var seen = new NpgsqlCommand(
                    "SELECT (SELECT is_called FROM spy.prefetched), (SELECT is_called FROM spy.indexed), current_setting('enable_indexscan')", after);
                await using var reader = await seen.ExecuteReaderAsync(ct);
                Assert.True(await reader.ReadAsync(ct));
                Assert.True(reader.GetBoolean(0), "the read must run with plain index scans off");
                Assert.False(reader.GetBoolean(1), "no part of the read may keep plain index scans");
                Assert.Equal("on", reader.GetString(2));
            },
            searchPath: "spy," + PgSchemaGenerator.SearchPath);

    /// <summary>
    /// #14024: 70 hours (inside the raw tier's reach of 72, counted from now) give the same page with every row uncompressed and with the first day compressed in time order and the second in name order. One
    /// winner has no name and rows in both days, one has rows in the older hours only, and a loser shares the keyed winner's name in another database.
    /// </summary>
    [Fact]
    public Task TheOlderHours_GiveTheSamePage_FromAChunkInTimeOrder_AndFromOneInNameOrder() =>
        WithMidStoreAsync(
            [
                new(69, 5, "Sales", "dbo", "usp_OlderOnly", "P", 2, 3000, 4000),
                new(69, 6, "Sales", "dbo", null, "P", 3, 1000, 1500),
                new(69, 7, "Other", "dbo", "usp_Keyed", "P", 1, 5, 6),
                new(45, 6, "Sales", "dbo", "usp_OlderOnly", "P", 4, 2000, 2500),
                new(45, 7, "Sales", "dbo", null, "P", 5, 1100, 1600),
                new(6, 0, "Sales", "dbo", null, "P", 1, 400, 500),
            ],
            async (source, start, end, ct) =>
            {
                Line[] expected =
                [
                    ("Sales", "dbo", "usp_OlderOnly", "P", 6, 5000, 6500),
                    ("Sales", "dbo", "", "P", 9, 2500, 3600),
                    Keyed,
                    Anchor,
                    ("Other", "dbo", "usp_Keyed", "P", 1, 5, 6),
                ];
                Assert.Equal(expected, await ReadPageAsync(source, start, end, servedByMid: true, ct));

                await using (var connection = await source.OpenConnectionAsync(ct))
                {
                    /* A chunk is a day, so the rows 69 hours back are in the first and those 45 hours back in the second. */
                    await RunAsync(connection, "ALTER TABLE collect.procedure_stats SET (timescaledb.compress, timescaledb.compress_segmentby = 'server_id', timescaledb.compress_orderby = 'collection_time DESC')", ct);
                    await CompressChunkAsync(connection, end.AddHours(-69), ct);
                    await RunAsync(connection, TimescaleSupport.EnableCompressionSql("collect.procedure_stats"), ct);
                    await TimescaleSupport.ConvergeRestartRowSparseIndexAsync(connection, null, ct);
                    await CompressChunkAsync(connection, end.AddHours(-45), ct);
                }

                Assert.Equal(expected, await ReadPageAsync(source, start, end, servedByMid: true, ct));
            },
            hours: 70);

    /// <summary>#14024: over a compressed chunk of 300 procedures the wide pass hands on the winners' rows alone, and opens only the batches that can hold them.</summary>
    [Fact]
    public Task TheOlderHours_ReadTheWinnersRows_NotEveryProcedures() =>
        WithMidStoreAsync(
            [],
            async (source, start, end, ct) =>
            {
                await using (var connection = await source.OpenConnectionAsync(ct))
                {
                    await RunAsync(connection, $"""
                        INSERT INTO collect.procedure_stats
                            (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type,
                             delta_execution_count, delta_worker_time, delta_elapsed_time, sample_interval_seconds)
                        SELECT 1000 + s * 1000 + p, timestamp '{end.AddHours(-47):yyyy-MM-dd HH:mm:ss}' + make_interval(mins => 10, secs => s * 10), {ServerId}, '{ServerName}',
                               'Sales', 'dbo', 'usp_' || lpad(p::text, 4, '0'), 'P', 1, 1, 1, 10
                        FROM generate_series(1, 20) AS s
                        CROSS JOIN generate_series(1, 300) AS p
                        """, ct);
                    await TimescaleSupport.ApplyCompressionPolicyAsync(connection, null, ct);
                    await CompressChunkAsync(connection, end.AddHours(-47), ct);
                    await RunAsync(connection, "ANALYZE collect.procedure_stats", ct);
                }

                foreach (var count in new[] { 1, 3 })
                {
                    var winners = Enumerable.Range(100, count).Select(p => ((string?)"Sales", (string?)"dbo", (string?)$"usp_{p:0000}")).ToList();
                    await using var command = source.CreateCommand("EXPLAIN (ANALYZE, FORMAT JSON) " + DarlingDataReader.BuildProceduresMidSeekWideSql(hasUnnamedWinner: false));
                    /* The boundary is the window's end, so every row of the compressed day is an older one at any hour of the day. */
                    DarlingDataReader.BindProceduresMidSeek(command, ServerId, start, end, DatabaseFilter.All, end, winners);
                    using var plan = JsonDocument.Parse((string)(await command.ExecuteScalarAsync(ct))!);
                    var scans = ColumnarScans(plan.RootElement[0].GetProperty("Plan")).ToList();

                    Assert.NotEmpty(scans);
                    Assert.Equal(count * 20, scans.Sum(s => s.Rows));
                    Assert.InRange(scans.Sum(s => s.Batches), 1, 2);
                }
            });

    /// <summary>#14244: a page of 120 procedures reads the raw rows once, not once per procedure, with the same sums and order. A procedure with a
    /// winner's name in another winner's database stays out.</summary>
    [Fact]
    public async Task ALongPage_ReadsTheRowsOnce()
    {
        using var plans = new PlanLog();
        const int named = 117;
        await WithMidStoreAsync(
            [
                .. Enumerable.Range(1, named).SelectMany(p => new Seed[]
                {
                    new(36, 10, "Sales", "dbo", $"usp_{p:0000}", "P", 1, 1000 + p, 1500),
                    new(6, 0, "Sales", "dbo", $"usp_{p:0000}", "P", 2, 2000, 2500),
                }),
                new(6, 0, "Other", "dbo", "usp_Big", "P", 1, 9000, 9500),
                new(5, 0, null, "dbo", "usp_NullDb", "P", 1, 8000, 8500),
                new(5, 0, "Other", "dbo", "usp_0050", "P", 1, 5, 6),
            ],
            async (source, start, end, ct) =>
            {
                await PlanMidAsync(source, start, end, ct);
                var result = await DarlingDataReader.GetTopProceduresByCpuRoutedAsync(
                    source, ServerId, start, end, named + 3, DatabaseFilter.All, TopRanking.Cpu, ct);

                Assert.True(result.ServedByHourlyMid);
                (string, string, long, long)[] expected =
                [
                    ("Other", "usp_Big", 1, 9000),
                    ("", "usp_NullDb", 1, 8000),
                    .. Enumerable.Range(1, named).Reverse().Select(p => ("Sales", $"usp_{p:0000}", 3L, 3000L + p)),
                    ("Sales", "usp_Keyed", 5, 1200),
                ];
                Assert.Equal(expected, result.Rows.Select(r => (r.DatabaseName, r.ObjectName, r.TotalExecutions, r.TotalCpuUs)));

                var wide = Assert.Single(plans.Messages, m => m.Contains("the winners' wide rows", StringComparison.Ordinal));
                var loops = Regex.Matches(wide, @"Scan[^\n]* on (?:_hyper_\w+|procedure_stats)[^\n]*loops=(\d+)").Select(m => int.Parse(m.Groups[1].Value, CultureInfo.InvariantCulture)).ToList();
                Assert.NotEmpty(loops);
                Assert.InRange(loops.Max(), 1, 5);
            },
            loggerFactory: plans,
            options: "-c session_preload_libraries=auto_explain -c auto_explain.log_min_duration=0 -c auto_explain.log_analyze=on -c auto_explain.log_level=notice");
    }

    /// <summary>Keeps every message the driver logs, a statement's plan among them.</summary>
    private sealed class PlanLog : ILoggerFactory, ILogger
    {
        public ConcurrentQueue<string> Messages { get; } = new();

        public ILogger CreateLogger(string categoryName) => this;

        public void AddProvider(ILoggerProvider provider)
        {
        }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (formatter(state, exception) is var message && message.Contains("Query Text:", StringComparison.Ordinal))
            {
                Messages.Enqueue(message);
            }
        }

        public void Dispose()
        {
        }
    }

    /// <summary>#14024: a batch stored after the winners are ranked and before their rows are read changes neither the page's order nor its sums.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ABatchStoredBetweenTheTwoStatements_IsNotInThePage(bool tagFilter)
    {
        using var log = new BeforeWideStatement();
        await WithMidStoreAsync(
            [],
            async (source, start, end, ct) =>
            {
                await PlanMidAsync(source, start, end, ct);
                log.Run = () =>
                {
                    using var late = source.CreateCommand($"""
                        INSERT INTO collect.procedure_stats
                            (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type,
                             delta_execution_count, delta_worker_time, delta_elapsed_time, sample_interval_seconds)
                        VALUES (9000, timestamp '{end.AddHours(-6):yyyy-MM-dd HH:mm:ss}', {ServerId}, '{ServerName}', 'Sales', 'dbo', 'usp_Anchor', 'P', 1, 5000, 5000, 300)
                        """);
                    late.ExecuteNonQuery();
                };

                var tags = tagFilter ? new QueryTagFilter([], Untagged: true, Unknown: false, Requested: null) : null;
                var result = await DarlingDataReader.GetTopProceduresByCpuRoutedAsync(
                    source, ServerId, start, end, Top, DatabaseFilter.All, TopRanking.Cpu, ct, tags: tags);

                Assert.True(result.ServedByHourlyMid);
                Assert.Null(log.Run);
                Assert.Equal([("usp_Keyed", 1200L), ("usp_Anchor", 10L)], result.Rows.Select(r => (r.ObjectName, r.TotalCpuUs)));
            },
            loggerFactory: log);
    }

    /// <summary>#14024: a read that has used its deadline up ends as a timeout and starts no further statement.</summary>
    [Fact]
    public void AReadWithNoSecondsLeft_TimesOut()
    {
        Assert.Equal(1, DarlingDataReader.ReadSecondsLeft(TimeSpan.FromSeconds(McpCommandDeadlines.ReadSeconds - 1)));
        Assert.Throws<TimeoutException>(() => DarlingDataReader.ReadSecondsLeft(TimeSpan.FromSeconds(McpCommandDeadlines.ReadSeconds)));
    }

    /// <summary>Runs <see cref="Run"/> once, right before the driver sends the wide statement.</summary>
    private sealed class BeforeWideStatement : ILoggerFactory, ILogger
    {
        private static readonly string s_wide = DarlingDataReader.BuildProceduresMidSeekWideSql(hasUnnamedWinner: false);

        public Action? Run { get; set; }

        public ILogger CreateLogger(string categoryName) => this;

        public void AddProvider(ILoggerProvider provider)
        {
        }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Debug;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (Run is { } run && formatter(state, exception) is var message
                && message.StartsWith("Executing command:", StringComparison.Ordinal) && message.Contains(s_wide, StringComparison.Ordinal))
            {
                Run = null;
                run();
            }
        }

        public void Dispose()
        {
        }
    }

    /// <summary>Compresses the chunk that holds <paramref name="at"/>.</summary>
    private static async Task CompressChunkAsync(NpgsqlConnection connection, DateTime at, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("""
            SELECT count(compress_chunk(format('%I.%I', chunk_schema, chunk_name)::regclass))
            FROM timescaledb_information.chunks
            WHERE hypertable_schema = 'collect' AND hypertable_name = 'procedure_stats'
            AND   range_start <= $1::timestamp AT TIME ZONE 'UTC' AND range_end > $1::timestamp AT TIME ZONE 'UTC'
            """, connection);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, at);
        Assert.Equal(1L, await command.ExecuteScalarAsync(ct));
    }

    /// <summary>Each columnar scan's rows handed on and compressed batches opened.</summary>
    internal static IEnumerable<(double Rows, double Batches)> ColumnarScans(JsonElement node)
    {
        static double Rows(JsonElement n) => n.GetProperty("Actual Rows").GetDouble() * n.GetProperty("Actual Loops").GetDouble();
        var children = node.TryGetProperty("Plans", out var plans) ? plans.EnumerateArray().ToList() : [];
        if (node.TryGetProperty("Custom Plan Provider", out var provider) && provider.GetString() is "ColumnarScan" or "DecompressChunk")
        {
            return [(Rows(node), children.Sum(Rows))];
        }

        return children.SelectMany(ColumnarScans);
    }

    /// <summary>
    /// The routed read over the window, after proving the route can seek: the name index is there and the mid is planned from the rollup.
    /// <paramref name="servedByMid"/> says whether the mid's page is the one returned.
    /// </summary>
    private static async Task<List<Line>> ReadPageAsync(
        NpgsqlDataSource source, DateTime start, DateTime end, bool servedByMid, CancellationToken ct)
    {
        await PlanMidAsync(source, start, end, ct);

        var result = await DarlingDataReader.GetTopProceduresByCpuRoutedAsync(source, ServerId, start, end, Top, DatabaseFilter.All, TopRanking.Cpu, ct);

        Assert.Equal(RetentionTier.Raw, result.Tier);
        Assert.Equal(servedByMid, result.ServedByHourlyMid);
        return result.Rows
            .Select(r => (r.DatabaseName, r.SchemaName, r.ObjectName, r.ObjectType.Trim(), r.TotalExecutions, r.TotalCpuUs, r.TotalElapsedUs))
            .ToList();
    }

    /// <summary>The mid the routed read plans for the window: the whole hours after the start, up to the rollup's ceiling.</summary>
    private static async Task<DarlingDataReader.HourlyMid> PlanMidAsync(NpgsqlDataSource source, DateTime start, DateTime end, CancellationToken ct)
    {
        Assert.True(await ProcedureStatsNameIndex.IsPresentAsync(source, ct), "the store has the name index, so the mid route seeks");
        var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(source, ct);
        var mid = DarlingDataReader.PlanProceduresHourlyMid(rollups, coverage, TopRanking.Cpu, start, end);
        Assert.True(mid is not null, "the rollup settles the window's whole hours, so the mid is planned");
        return mid!;
    }

    /// <summary>The seek statement itself, bound the way the routed read binds it, read as the page its own order gives.</summary>
    private static async Task<List<Line>> RunSeekStatementAsync(
        NpgsqlDataSource source, DateTime start, DateTime end, CancellationToken ct)
    {
        var winners = await WinnersAsync(source, start, end, ct);
        await using var command = source.CreateCommand(DarlingDataReader.BuildProceduresMidSeekWideSql(winners.Any(w => w.Object is null)));
        DarlingDataReader.BindProceduresMidSeek(command, ServerId, start, end, DatabaseFilter.All, DarlingDataReader.SeekBoundary(DateTime.UtcNow), winners);

        var rows = new List<Line>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add((
                reader.IsDBNull(0) ? "" : reader.GetString(0),
                reader.IsDBNull(1) ? "" : reader.GetString(1),
                reader.IsDBNull(2) ? "" : reader.GetString(2),
                reader.IsDBNull(3) ? "" : reader.GetString(3).Trim(),
                reader.GetInt64(6),
                reader.GetInt64(7),
                reader.GetInt64(8)));
        }

        return rows;
    }

    /// <summary>The winners' names, from the statement the routed read runs first.</summary>
    private static async Task<List<(string? Database, string? Schema, string? Object)>> WinnersAsync(
        NpgsqlDataSource source, DateTime start, DateTime end, CancellationToken ct)
    {
        var mid = await PlanMidAsync(source, start, end, ct);
        var sql = QueryTagReadJoin.Apply(DarlingDataReader.BuildProceduresMidSql(TopRanking.Cpu, mid, seek: true), ServerId, null);
        await using var command = source.CreateCommand(sql);
        DarlingMcpReadParameters.AddWindow(command, ServerId, start, end);
        DarlingMcpReadParameters.AddInt(command, Top);
        command.Parameters.Add(DatabaseFilter.All.Parameter());
        command.Parameters.Add(DatabaseFilter.All.ExcludeParameter());
        DarlingMcpReadParameters.AddTimestamp(command, mid.MidStart);
        DarlingMcpReadParameters.AddTimestamp(command, mid.MidEnd);
        return await DarlingDataReader.ReadMidWinnersAsync(command, ct);
    }

    /// <summary>
    /// Mints a scratch TimescaleDB store with the rollups, the name index and the common seed plus <paramref name="extra"/>, refreshes the rollups over the
    /// seeded hours, and runs the body with a fresh data source (coverage is cached per data source) and the window.
    /// </summary>
    private static async Task WithMidStoreAsync(
        Seed[] extra, Func<NpgsqlDataSource, DateTime, DateTime, CancellationToken, Task> body, string? searchPath = null, int hours = 48,
        ILoggerFactory? loggerFactory = null, string? options = null)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live top procedures mid seek tests.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.SkipWhen(!await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct), "The mid route reads a TimescaleDB continuous aggregate.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await ScratchPostgres.StopSchedulerAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        await RunAsync(connection, ProcedureStatsNameIndex.CreateSql, ct);

        var end = FloorToHour(DateTime.UtcNow);
        var start = end.AddHours(-hours);
        var bodySucceeded = false;
        try
        {
            var rows = Common.Concat(extra).ToArray();
            for (var i = 0; i < rows.Length; i++)
            {
                await PlantAsync(connection, i, end.AddHours(-rows[i].HoursBack).AddMinutes(rows[i].Minute), rows[i], ct);
            }

            foreach (var view in new[] { TimescaleSupport.ProcedureStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView })
            {
                await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
                refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, start.AddHours(-1));
                refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, end);
                await refresh.ExecuteNonQueryAsync(ct);
            }

            var connectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString);
            if (searchPath is not null)
            {
                connectionString.SearchPath = searchPath;
            }

            connectionString.Options = options;

            await using var source = new NpgsqlDataSourceBuilder(connectionString.ConnectionString).UseLoggerFactory(loggerFactory).Build();
            await body(source, start, end, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    private static async Task PlantAsync(NpgsqlConnection connection, int index, DateTime at, Seed row, CancellationToken ct)
    {
        await using var insert = new NpgsqlCommand($"""
            INSERT INTO collect.procedure_stats
                (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type, sql_handle,
                 delta_execution_count, delta_worker_time, delta_elapsed_time, last_execution_time, sample_interval_seconds)
            VALUES ({ServerId}::bigint * 1000 + $1, $2, {ServerId}, '{ServerName}', $3, $4, $5, $6, $7, $8, $9, $10, $2, 300)
            """, connection);
        insert.Parameters.AddWithValue(NpgsqlDbType.Bigint, (long)index);
        insert.Parameters.AddWithValue(NpgsqlDbType.Timestamp, at);
        insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)row.Database ?? DBNull.Value });
        insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)row.Schema ?? DBNull.Value });
        insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)row.Object ?? DBNull.Value });
        insert.Parameters.AddWithValue(NpgsqlDbType.Text, row.Type);
        insert.Parameters.AddWithValue(NpgsqlDbType.Text, "0x" + (row.Object ?? "null"));
        insert.Parameters.AddWithValue(NpgsqlDbType.Bigint, row.Executions);
        insert.Parameters.AddWithValue(NpgsqlDbType.Bigint, row.Cpu);
        insert.Parameters.AddWithValue(NpgsqlDbType.Bigint, row.Elapsed);
        await insert.ExecuteNonQueryAsync(ct);
    }

    private static async Task RunAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 600 };
        await command.ExecuteNonQueryAsync(ct);
    }
}
