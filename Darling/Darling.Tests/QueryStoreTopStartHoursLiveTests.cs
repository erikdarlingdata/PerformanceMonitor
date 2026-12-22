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
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10929: <c>get_query_store_top</c> over a window with no whole built UTC day reads its whole interval-start hours from the hourly summary
/// (<c>start_hour</c>, V345) for each collection hour the ledger says holds them exactly, and the rest from the wide table. The summary and the
/// ledger here are built by the compose tick itself, so these tests cover the build, the ledger and the read together. Every answer is checked
/// against the split statement (<see cref="DarlingDataReader.QueryStoreTopTableSplitSql"/>) run on the same store with the same parameters.
/// </summary>
/* #1776 own-store: reaches DARLING_TEST_PG only to CREATE and DROP its own database through ScratchPostgres and then works entirely inside it. */
public sealed class QueryStoreTopStartHoursLiveTests
{
    private const string SkipText = "Set DARLING_TEST_PG to a Postgres connection string to run the interval-start-hour read's live tests (each mints its own scratch database).";
    private const int Top = 30;
    private const int ServerId = 1;

    /// <summary>The builder's clock: every seeded hour is past its build lag.</summary>
    private static readonly DateTime BuildNow = new(2026, 1, 15, 0, 30, 0, DateTimeKind.Unspecified);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static DateTime H(int day, int hour) => new(2026, 1, day, hour, 0, 0, DateTimeKind.Unspecified);

    /// <summary>
    /// Two servers' rows interleaved in every hour from 2026-01-11 00:00 to 2026-01-14 23:00, 14 queries each (the table floor more than a day before every read's start, as the gate needs,
    /// and both servers in every hour the builder reaches at <see cref="BuildNow"/>, so no built hour of a read's needed range lacks a pair). Queries divisible by 4 have no
    /// interval start (placed by <c>collection_time</c>), queries divisible by 3 are collected again in the hour after their interval began
    /// (the row's collection sits one hour after its start), the rest are collected inside their own hour. Two databases, two outcomes
    /// (divisible by 5 is Aborted), two modules and NULL, a replica role on queries divisible by 6.
    /// </summary>
    private const string SeedSql = @"
INSERT INTO collect.query_store_interval_wide
(collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
 module_name, query_hash, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads, avg_logical_io_writes,
 avg_physical_io_reads, avg_rowcount, query_plan_hash, replica_role, runtime_stats_interval_id, interval_start_time_utc)
SELECT
    CASE WHEN q % 3 = 0 THEN st + interval '1 hour 5 minutes' ELSE st + interval '40 minutes' END,
    sv, 'db' || (q % 2), q, q, CASE WHEN q % 5 = 0 THEN 'Aborted' ELSE 'Regular' END,
    CASE WHEN q % 4 = 0 THEN st + interval '30 minutes' ELSE st + interval '5 minutes' END,
    st + make_interval(mins => 10 + h % 7),
    CASE WHEN q % 4 = 1 THEN 'dbo.m1' WHEN q % 4 = 2 THEN 'dbo.m2' ELSE NULL END,
    'h' || q, 1 + (q * 13 + h * 7 + sv) % 23,
    1000 + (q * 7919 + h * 104729 + sv * 31) % 90001,
    10 + (q * 31 + h * 17) % 5003,
    100 + (q * 101 + h * 13) % 500009,
    (q * 3 + h) % 97,
    (q + h * 5) % 211,
    1 + (q * 29 + h * 3) % 1009,
    'ph' || (h % 5), CASE WHEN q % 6 = 0 THEN 'PRIMARY' ELSE NULL END,
    q * 100000 + h, CASE WHEN q % 4 = 0 THEN NULL ELSE st END
FROM
(
    SELECT sv, q, h, TIMESTAMP '2026-01-11 00:00:00' + make_interval(hours => h) AS st
    FROM generate_series(1, 2) AS sv
    CROSS JOIN generate_series(1, 14) AS q
    CROSS JOIN generate_series(0, 95) AS h
    WHERE (q * 7 + h + sv) % 6 <> 0
) AS s;";

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static string At(DateTime value) => value.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);

    /// <summary>Every due hour built, tick by tick at <see cref="BuildNow"/>: the coverage floor sits more than a week back, so the first build takes more
    /// ticks than the shared helper's guard allows.</summary>
    private static async Task<int> BuildAllAsync(NpgsqlDataSource source, CancellationToken ct)
    {
        var total = 0;
        for (var guard = 0; guard < 80; guard++)
        {
            var result = await ComposeStampLiveSupport.TickAtAsync(source, BuildNow, ct);
            Assert.Equal(0, result.Failed);
            if (result.Built == 0)
            {
                return total;
            }

            total += result.Built;
        }

        throw new InvalidOperationException("the builder never ran out of hours");
    }

    /// <summary>The running test's scratch database, for a body that opens a <see cref="ViewerDataService"/> on it.</summary>
    private static readonly AsyncLocal<string?> ScratchConnectionString = new();

    private static async Task RunLiveAsync(Func<NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task> body, string? extraSeedSql = null)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        ScratchConnectionString.Value = scratch.ConnectionString;
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var bodySucceeded = false;
        try
        {
            await ExecAsync(connection, SeedSql, ct);
            if (extraSeedSql is not null)
            {
                await ExecAsync(connection, extraSeedSql, ct);
            }

            await ExecAsync(connection, "INSERT INTO collect.servers (server_id, server_name, is_enabled) VALUES (1, 'srv1', TRUE), (2, 'srv2', TRUE)" + (extraSeedSql is null ? "" : ", (3, 'srv3', TRUE)"), ct);
            /* filled_since before every read's start less its edge reach, applied_through at or before the read's end, or the gate refuses the table. */
            await ExecAsync(connection,
                "INSERT INTO collect.query_store_interval_wide_coverage (server_id, filled_since, applied_through) VALUES "
                + "(1, TIMESTAMP '2026-01-01 00:00:00', TIMESTAMP '2026-01-01 00:00:00'), (2, TIMESTAMP '2026-01-01 00:00:00', TIMESTAMP '2026-01-01 00:00:00')"
                + (extraSeedSql is null ? "" : ", (3, TIMESTAMP '2026-01-01 00:00:00', TIMESTAMP '2026-01-01 00:00:00')"), ct);
            foreach (var spec in QueryStoreBackgroundIndexes.All)
            {
                await QueryStoreBackgroundIndexes.EnsureAsync(connection, spec, Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance, ct);
            }

            await ExecAsync(connection, "ANALYZE collect.query_store_interval_wide", ct);
            Assert.True(await BuildAllAsync(source, ct) > 40, "the tick built the seeded hours");
            await body(connection, source, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
        }
    }

    /// <summary>The split statement on the same store and parameters: the read's own gate start, end, filters and candidate limit.</summary>
    private static async Task<List<string>> SplitAsync(
        NpgsqlConnection connection, DateTime readStart, DateTime end, string? db, string? outcome, string? module, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(DarlingDataReader.QueryStoreTopTableSplitSql, connection);
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = readStart });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = end });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = Top });
        command.Parameters.Add(DatabaseFilter.One(db).Parameter());
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)outcome ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)module ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = TopFill.FinalCandidates(Top) });
        var rows = new List<object?[]>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var values = new object[reader.FieldCount];
            reader.GetValues(values);
            rows.Add(values);
        }

        return Format(rows.Select(ToRow));
    }

    private static DarlingDataReader.QueryStoreRow ToRow(object?[] v)
    {
        static T? Get<T>(object? value) => value is null or DBNull ? default : (T)value;
        return new DarlingDataReader.QueryStoreRow(
            Get<string>(v[0]) ?? "", Get<long?>(v[1]) ?? 0, Get<long?>(v[2]) ?? 0, Get<string>(v[3]) ?? "", Get<string>(v[4]) ?? "",
            Get<string>(v[5]) ?? "", Get<string>(v[6]), Get<long?>(v[7]) ?? 0, Get<double?>(v[8]) ?? 0, Get<double?>(v[9]) ?? 0,
            Get<double?>(v[10]) ?? 0, Get<double?>(v[11]) ?? 0, Get<double?>(v[12]) ?? 0, Get<double?>(v[13]) ?? 0,
            Get<DateTime?>(v[14]), Get<string>(v[15]) ?? "", Get<string>(v[16]));
    }

    /// <summary>A row as text with every double as its bit pattern, so equal means bit-equal.</summary>
    private static List<string> Format(IEnumerable<DarlingDataReader.QueryStoreRow> rows)
    {
        static string B(double d) => BitConverter.DoubleToInt64Bits(d).ToString("x", CultureInfo.InvariantCulture);
        return rows.Select(r => string.Join('|', r.DatabaseName, r.QueryId, r.PlanId, r.QueryHash, r.QueryPlanHash, r.ExecutionTypeDesc, r.ModuleName ?? "<null>",
            r.TotalExecutions, B(r.AvgDurationMs), B(r.AvgCpuTimeMs), B(r.AvgLogicalReads), B(r.AvgLogicalWrites), B(r.AvgPhysicalReads),
            B(r.AvgRowcount), r.LastExecutionTime is { } t ? At(t) : "<null>", r.QueryText, r.ReplicaRole ?? "<null>")).ToList();
    }

    private sealed record Answer(List<string> Rows, List<string> Split, string? Source, string? Reason);

    private static async Task<Answer> ReadAsync(NpgsqlConnection connection, NpgsqlDataSource source, DateTime start, DateTime end, string? db, string? outcome, string? module, CancellationToken ct)
    {
        using var scope = ReadScope.Open(null);
        var read = await DarlingDataReader.GetQueryStoreTopWithReachAsync(source, ServerId, start, end, Top, db, outcome, module, ct);
        Assert.NotNull(read.Table);
        Assert.Null(read.DailySpan);
        Assert.Null(scope.Scope.Fallback);
        var split = await SplitAsync(connection, read.Table!.Value.ReadStart, end, db, outcome, module, ct);
        return new Answer(Format(read.Rows), split, scope.Scope.Source, scope.Scope.SourceReason);
    }

    public static IEnumerable<object?[]> Windows()
    {
        /* A whole-hour day off midnight, a day with partial edges, and a 27.5 hour window with different partial edges that holds no whole UTC
           day. Each is at least QueryStoreTopMinWindow, so the gate serves it over every database too. */
        foreach (var (start, end) in new[] { (H(13, 12), H(14, 12)), (H(13, 10).AddMinutes(17), H(14, 10).AddMinutes(17)), (H(13, 3).AddMinutes(20), H(14, 6).AddMinutes(50)) })
        {
            yield return new object?[] { start, end, null, null, null };
            yield return new object?[] { start, end, "db1", null, null };
            yield return new object?[] { start, end, null, "Aborted", null };
            yield return new object?[] { start, end, null, null, "dbo.m1" };
        }
    }

    [Fact]
    public async Task TheSummaryAnswer_EqualsTheSplitStatement_ForEveryWindowAndFilter()
    {
        await RunLiveAsync(async (connection, source, ct) =>
        {
            foreach (var cell in Windows())
            {
                var (start, end) = ((DateTime)cell[0]!, (DateTime)cell[1]!);
                var (db, outcome, module) = ((string?)cell[2], (string?)cell[3], (string?)cell[4]);
                var answer = await ReadAsync(connection, source, start, end, db, outcome, module, ct);
                var label = $"{At(start)} to {At(end)} db={db} outcome={outcome} module={module}";

                Assert.True(ReadScope.SourceHourlySummary == answer.Source, $"{label}: source {answer.Source} ({answer.Reason})");
                Assert.NotEmpty(answer.Split);
                Assert.True(answer.Split.SequenceEqual(answer.Rows), $"{label}: the rows differ from the split statement's");
            }

            /* Under QueryStoreTopMinWindow a read over every database never asks the gate (UseTable's clause 5) and reads the raw tier, so the
               tier is never tried for it. The same window naming its database has no minimum and takes the summary, with the split statement's rows. */
            var shortStart = H(14, 2).AddMinutes(40);
            var shortEnd = H(14, 5).AddMinutes(40);
            using (var rawScope = ReadScope.Open(null))
            {
                var refused = await DarlingDataReader.GetQueryStoreTopWithReachAsync(source, ServerId, shortStart, shortEnd, Top, (string?)null, null, null, ct);
                Assert.Null(refused.Table);
                Assert.Equal(ReadScope.SourceRaw, rawScope.Scope.Source);
                Assert.Null(rawScope.Scope.Fallback);
            }

            var named = await ReadAsync(connection, source, shortStart, shortEnd, "db1", null, null, ct);
            Assert.True(ReadScope.SourceHourlySummary == named.Source, $"{At(shortStart)} to {At(shortEnd)} db=db1: source {named.Source} ({named.Reason})");
            Assert.NotEmpty(named.Split);
            Assert.Equal(named.Split, named.Rows);
        });
    }

    /// <summary>The valid summary hours a read of the whole-hour window used, from its reason.</summary>
    private static int SummaryHours(Answer answer) =>
        int.Parse(answer.Reason!.Split(' ')[0], CultureInfo.InvariantCulture);

    [Fact]
    public async Task ALateRowInABuiltHour_MakesThatHourWide_UntilTheTickRebuildsIt()
    {
        await RunLiveAsync(async (connection, source, ct) =>
        {
            var start = H(13, 12);
            var end = H(14, 12);
            var before = await ReadAsync(connection, source, start, end, null, null, null, ct);
            Assert.Equal(ReadScope.SourceHourlySummary, before.Source);
            Assert.Equal(before.Split, before.Rows);

            /* A re-collection of an interval that started at 14:00 on the 13th: its row moves out of the built 14:00 collection hour into the built
               18:00 one (both marked by the triggers), and a new row lands in the built 20:00 hour. */
            await ExecAsync(connection, @"
UPDATE collect.query_store_interval_wide
SET collection_time = TIMESTAMP '2026-01-13 18:10:00', execution_count = execution_count + 500, avg_duration_us = 8000000
WHERE server_id = 1 AND query_id = 7 AND interval_start_time_utc = TIMESTAMP '2026-01-13 14:00:00'", ct);
            await ExecAsync(connection, @"
INSERT INTO collect.query_store_interval_wide
(collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
 query_hash, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads, avg_logical_io_writes, avg_physical_io_reads,
 avg_rowcount, query_plan_hash, runtime_stats_interval_id, interval_start_time_utc)
VALUES (TIMESTAMP '2026-01-13 20:50:00', 1, 'db0', 9901, 9901, 'Regular', TIMESTAMP '2026-01-13 20:05:00', TIMESTAMP '2026-01-13 20:40:00',
        'h9901', 1000, 90000000, 5, 5, 5, 5, 5, 'late', 9901, TIMESTAMP '2026-01-13 20:00:00')", ct);

            var late = await ReadAsync(connection, source, start, end, null, null, null, ct);
            Assert.Equal(ReadScope.SourceHourlySummary, late.Source);
            Assert.Equal(SummaryHours(before) - 3, SummaryHours(late));
            Assert.Equal(late.Split, late.Rows);
            Assert.Contains(late.Rows, r => r.StartsWith("db0|9901|", StringComparison.Ordinal));
            Assert.NotEqual(before.Rows, late.Rows);

            Assert.True(await BuildAllAsync(source, ct) >= 3, "the tick rebuilt the stale hours");
            var rebuilt = await ReadAsync(connection, source, start, end, null, null, null, ct);
            Assert.Equal(SummaryHours(before), SummaryHours(rebuilt));
            Assert.Equal(rebuilt.Split, rebuilt.Rows);
            Assert.Equal(late.Rows, rebuilt.Rows);
        });
    }

    /// <summary>
    /// #11203: the interval-start arm of a partial edge bounds <c>collection_time</c> on both sides, and neither bound drops a row the split statement
    /// keeps. A row whose interval started inside the leading partial hour and was collected near the far end of the reach (just under the window's
    /// first whole hour plus the edge margin) is still counted, and so is one collected a whole <c>CollectionFloorSlack</c> before its start.
    /// </summary>
    [Fact]
    public async Task TheEdgeArmsCollectionBounds_KeepARowCollectedAtTheFarEndOfTheReach_AndOneCollectedAnHourBeforeItsStart()
    {
        await RunLiveAsync(async (connection, source, ct) =>
        {
            var start = H(13, 10).AddMinutes(17);
            var end = H(14, 10).AddMinutes(17);
            var lateCollected = H(13, 11) + QueryStoreIntervalWide.PurgeEdgeMargin - TimeSpan.FromMinutes(30);
            await ExecAsync(connection, $@"
INSERT INTO collect.query_store_interval_wide
(collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
 query_hash, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads, avg_logical_io_writes, avg_physical_io_reads,
 avg_rowcount, query_plan_hash, runtime_stats_interval_id, interval_start_time_utc)
VALUES
('{At(lateCollected)}', 1, 'db0', 9911, 9911, 'Regular', TIMESTAMP '2026-01-13 10:35:00', TIMESTAMP '2026-01-13 10:50:00',
 'h9911', 1000, 90000000, 5, 5, 5, 5, 5, 'edge', 9911, TIMESTAMP '2026-01-13 10:30:00'),
(TIMESTAMP '2026-01-13 09:30:00', 1, 'db0', 9912, 9912, 'Regular', TIMESTAMP '2026-01-13 10:35:00', TIMESTAMP '2026-01-13 10:50:00',
 'h9912', 1000, 80000000, 5, 5, 5, 5, 5, 'edge', 9912, TIMESTAMP '2026-01-13 10:30:00')", ct);

            var answer = await ReadAsync(connection, source, start, end, null, null, null, ct);
            Assert.Equal(ReadScope.SourceHourlySummary, answer.Source);
            Assert.Contains(answer.Split, r => r.StartsWith("db0|9911|", StringComparison.Ordinal));
            Assert.Contains(answer.Split, r => r.StartsWith("db0|9912|", StringComparison.Ordinal));
            Assert.Equal(answer.Split, answer.Rows);
        });
    }

    /// <summary>
    /// #11207: on the narrowed path (the store's captures give the longest interval, so the route's margin is that span plus the catch-up cap, the
    /// replica look-back and the slack), the margin carries the look-back, so the hourly route keeps a row the margin's old form dropped. With a
    /// one-hour flush and a capturing secondary the look-back is 70 minutes, and an interval of 60 minutes that started just before the window's last
    /// whole hour <c>e</c> is collected up to 190 minutes after its start, which is past <c>e</c> plus the old 180-minute margin and inside the new one.
    /// The route's collection hours stopped at the old margin, so it lost the row, and the split statement (a 27-hour ceiling) kept it. A second row
    /// starts in the trailing partial edge and is stamped one minute short of the same bound: the edge arm's ceiling is the margin alone and keeps it.
    /// </summary>
    [Fact]
    public async Task TheNarrowedMargin_CarriesTheReplicaLookBack_SoTheHourlyRouteKeepsARowCollectedPastTheOldMargin()
    {
        await RunLiveAsync(async (connection, source, ct) =>
        {
            var start = H(13, 10).AddMinutes(17);
            var end = H(14, 10).AddMinutes(17);
            /* One 60-minute capture per database of the server, the oldest more than a day before the read: the trust test then gives a 60-minute
               span and the route narrows its margin to it. */
            await ExecAsync(connection, @"
INSERT INTO collect.query_store_health (config_id, capture_time, server_id, server_name, database_name, interval_length_minutes)
SELECT 11207 + row_number() OVER (), c, 1, 'srv1', d, 60
FROM (VALUES ('db0'), ('db1')) AS dbs(d)
CROSS JOIN (VALUES (TIMESTAMP '2026-01-11 12:00:00'), (TIMESTAMP '2026-01-13 12:00:00')) AS caps(c)", ct);

            var (margin, span) = await QueryStoreIntervalWide.ResolveEdgeMarginAndLongestSpanAsync(connection, ServerId, start, end, 60, ct);
            Assert.Equal(TimeSpan.FromMinutes(60), span);
            Assert.Equal(span + PerformanceMonitor.Collectors.WatermarkPolicy.MaxCatchup + PerformanceMonitor.Collectors.QueryStoreReplicaRouting.MaxLookBack
                + QueryStoreIntervalWide.MaxBelowFloorCadence, margin);
            var oldMargin = span + PerformanceMonitor.Collectors.WatermarkPolicy.MaxCatchup + QueryStoreIntervalWide.MaxBelowFloorCadence;
            Assert.True(margin > oldMargin, "the narrowed margin is wider than the one that left out the look-back");

            /* The collector's bound on a row's collection_time is its interval's start plus the span, the catch-up cap and the look-back. */
            var collectedWithin = span + PerformanceMonitor.Collectors.WatermarkPolicy.MaxCatchup + PerformanceMonitor.Collectors.QueryStoreReplicaRouting.MaxLookBack;

            /* Row 1: the interval starts at 09:58 on the 14th, two minutes before e (10:00), and is stamped five minutes past e plus the old margin,
               which the bound allows (13:05 against 13:08). Row 2: starts at 10:05 in the trailing partial edge, stamped a minute short of its bound. */
            var e = H(14, 10);
            var late = e + oldMargin + TimeSpan.FromMinutes(5);
            var intervalStart = H(14, 9).AddMinutes(58);
            Assert.True(late - intervalStart < collectedWithin, "row 1 is a row the collector can write");
            var edgeStart = H(14, 10).AddMinutes(5);
            var edgeCollected = edgeStart + collectedWithin - TimeSpan.FromMinutes(1);
            await ExecAsync(connection, $@"
INSERT INTO collect.query_store_interval_wide
(collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
 query_hash, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads, avg_logical_io_writes, avg_physical_io_reads,
 avg_rowcount, query_plan_hash, runtime_stats_interval_id, interval_start_time_utc)
VALUES
('{At(late)}', 1, 'db0', 9931, 9931, 'Regular', '{At(intervalStart.AddMinutes(1))}', '{At(intervalStart.AddMinutes(40))}',
 'h9931', 1000, 90000000, 5, 5, 5, 5, 5, 'edge', 9931, '{At(intervalStart)}'),
('{At(edgeCollected)}', 1, 'db0', 9932, 9932, 'Regular', '{At(edgeStart.AddMinutes(1))}', '{At(edgeStart.AddMinutes(40))}',
 'h9932', 1000, 80000000, 5, 5, 5, 5, 5, 'edge', 9932, '{At(edgeStart)}')", ct);

            var answer = await ReadAsync(connection, source, start, end, null, null, null, ct);
            Assert.Equal(ReadScope.SourceHourlySummary, answer.Source);
            Assert.Contains(answer.Split, r => r.StartsWith("db0|9931|", StringComparison.Ordinal));
            Assert.Contains(answer.Split, r => r.StartsWith("db0|9932|", StringComparison.Ordinal));
            Assert.Equal(answer.Split, answer.Rows);
        });
    }

    /// <summary>The top rows of the given hours as a build that does not know <c>start_hour</c> writes them: one row per (hour, key) with
    /// <c>start_hour</c> NULL, <c>top_built_seq</c> level with <c>late_seq</c> and <c>top_start_built_seq</c> NULL, the state the rung leaves every
    /// hour in and the state an older build leaves an hour it rebuilds after a roll back.</summary>
    private const string OlderBuildSql = @"
DELETE FROM collect.query_store_top_hourly WHERE hour = ANY(@hours);
INSERT INTO collect.query_store_top_hourly
(hour, server_id, database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role, module_name, wide_rows,
 execution_count_sum, avg_duration_us_wsum, avg_cpu_time_us_wsum, avg_logical_io_reads_wsum, avg_logical_io_writes_wsum,
 avg_physical_io_reads_wsum, avg_rowcount_wsum, last_execution_time_max, query_plan_hash_max)
SELECT date_trunc('hour', collection_time), server_id, database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role, module_name,
       count(*), sum(execution_count),
       sum(avg_duration_us::numeric * execution_count), sum(avg_cpu_time_us::numeric * execution_count),
       sum(avg_logical_io_reads::numeric * execution_count), sum(avg_logical_io_writes::numeric * execution_count),
       sum(avg_physical_io_reads::numeric * execution_count), sum(avg_rowcount::numeric * execution_count),
       max(last_execution_time), max(query_plan_hash)
FROM collect.query_store_interval_wide
WHERE date_trunc('hour', collection_time) = ANY(@hours)
GROUP BY date_trunc('hour', collection_time), server_id, database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role, module_name;
UPDATE collect.query_store_compose_stamp_built
SET top_built_seq = late_seq, top_start_built_seq = NULL
WHERE hour = ANY(@hours);";

    [Fact]
    public async Task HoursWhoseRowsCarryNoStartHour_AreNeverTrusted_AndTheTickRebuildsThemTopOnly()
    {
        await RunLiveAsync(async (connection, source, ct) =>
        {
            var start = H(13, 12);
            var end = H(14, 12);
            var built = await ReadAsync(connection, source, start, end, null, null, null, ct);

            /* A mixed store: five hours, both servers, as the rung or an older build leaves them, the rest built with start_hour. */
            var older = new[] { H(13, 14), H(13, 15), H(13, 16), H(13, 22), H(14, 3) };
            await using (var command = new NpgsqlCommand(OlderBuildSql, connection))
            {
                command.Parameters.Add(new NpgsqlParameter("hours", NpgsqlDbType.Array | NpgsqlDbType.Timestamp) { Value = older });
                await command.ExecuteNonQueryAsync(ct);
            }

            Assert.True(await ScalarAsync(connection, "SELECT count(*) FROM collect.query_store_top_hourly WHERE start_hour IS NULL", ct) > 0, "the older build's rows are there");
            var mixed = await ReadAsync(connection, source, start, end, null, null, null, ct);
            Assert.Equal(ReadScope.SourceHourlySummary, mixed.Source);
            Assert.Equal(SummaryHours(built) - older.Length, SummaryHours(mixed));
            Assert.Equal(mixed.Split, mixed.Rows);
            Assert.Equal(built.Rows, mixed.Rows);

            /* The planner takes every one of them as a top-only rebuild: their stamp, hash and fleet rows are right. */
            var plan = await QueryStoreComposeStamp.PlanAsync(connection, BuildNow, ComposeStampLiveSupport.RetentionDays, ct, BuildNow);
            var planned = plan.Builds.Concat(plan.ExtraBacklog ?? Array.Empty<QueryStoreComposeStamp.Build>()).ToList();
            Assert.Equal(older.OrderByDescending(h => h), planned.Select(b => b.Hour).OrderByDescending(h => h));
            Assert.All(planned, b => Assert.True(b.TopOnly, $"{b.Hour} is not top-only"));

            Assert.Equal(older.Length, await BuildAllAsync(source, ct));
            Assert.Equal(0, await ScalarAsync(connection, "SELECT count(*) FROM collect.query_store_top_hourly WHERE start_hour IS NULL", ct));
            var rebuilt = await ReadAsync(connection, source, start, end, null, null, null, ct);
            Assert.Equal(SummaryHours(built), SummaryHours(rebuilt));
            Assert.Equal(rebuilt.Split, rebuilt.Rows);
        });
    }

    [Fact]
    public async Task WithNoHourBuiltWithStartHour_TheReadIsTheSplitStatement()
    {
        await RunLiveAsync(async (connection, source, ct) =>
        {
            /* A built hour with no pair for the server is valid with no rows (ValidHoursSql), so the seed fills every hour the builder reached
               from the needed range's first hour on: with every pair's top_start_built_seq NULL, no needed hour is valid. */
            Assert.Equal(0, await ScalarAsync(connection, @"
SELECT count(*)
FROM collect.query_store_compose_stamp_hours AS h
WHERE h.hour >= TIMESTAMP '2026-01-13 11:00:00'
AND   NOT EXISTS (SELECT 1 FROM collect.query_store_compose_stamp_built AS b WHERE b.server_id = 1 AND b.hour = h.hour)", ct));
            await ExecAsync(connection, "UPDATE collect.query_store_compose_stamp_built SET top_start_built_seq = NULL", ct);
            var answer = await ReadAsync(connection, source, H(13, 12), H(14, 12), null, null, null, ct);

            Assert.Equal(ReadScope.SourceIntervalTable, answer.Source);
            Assert.Equal("split arms", answer.Reason);
            Assert.Equal(answer.Split, answer.Rows);
        });
    }

    private static NpgsqlParameter Int(int value) => new NpgsqlParameter<int> { TypedValue = value };

    private static NpgsqlParameter Stamp(DateTime value) =>
        new() { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(value, DateTimeKind.Unspecified) };

    private static IEnumerable<JsonElement> PlanNodes(JsonElement node)
    {
        yield return node;
        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                foreach (var inner in PlanNodes(child))
                {
                    yield return inner;
                }
            }
        }
    }

    /// <summary>
    /// #10941: the tail of the statement reads <c>parts</c> twice, once to pick the limit's keys and once to read their rows, and an arm of a
    /// <c>NOT MATERIALIZED</c> CTE runs once per read. The summary arm and the wide runs read their tables by index, but a partial edge is a
    /// wide-table read that drops most of what it reads, so its two arms (rows with an interval start, rows without) run once for the whole
    /// statement. With both edges (four arms) and the wide runs (inline, so two scans each) the plan holds at most 4 + 2 per run scans of the
    /// wide table. With the edge arms inline too it held two per edge arm. The rows of the same read are checked against the split statement above.
    /// </summary>
    [Fact]
    public async Task TheEdgeArmsOfAPartialEdgeWindow_AreScannedOnceInThePlan_NotOncePerStepOfTheRank()
    {
        await RunLiveAsync(async (connection, source, ct) =>
        {
            var start = H(13, 10).AddMinutes(17);
            var end = H(14, 10).AddMinutes(17);
            using var scope = ReadScope.Open(null);
            /* The window's own filters (a database and an outcome), the parameters the read sends, so the plan is the one the read runs. */
            var read = await DarlingDataReader.GetQueryStoreTopWithReachAsync(source, ServerId, start, end, Top, "db1", "Regular", null, ct);
            var readStart = read.Table!.Value.ReadStart;
            var now = BuildNow.AddDays(30);
            var (margin, span) = await QueryStoreIntervalWide.ResolveEdgeMarginAndLongestSpanAsync(connection, ServerId, readStart, end, 60, ct);
            var (_, _, neededStart, neededEnd, _) = QueryStoreTopStartHours.Needed(readStart, end, now, margin)!.Value;
            var valid = new List<DateTime>();
            await using (var hours = new NpgsqlCommand(QueryStoreTopStartHours.ValidHoursSql, connection))
            {
                hours.Parameters.Add(Int(ServerId));
                hours.Parameters.Add(Stamp(neededStart));
                hours.Parameters.Add(Stamp(neededEnd));
                await using var reader = await hours.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    valid.Add(reader.GetDateTime(0));
                }
            }

            var plan = QueryStoreTopStartHours.Segment(readStart, end, now, margin, span, valid)!;
            Assert.True(plan.LeadingEdge && plan.TrailingEdge, "the window has both partial edges");

            var sql = QueryStoreTopStartHours.BuildSql(plan);
            if (margin < QueryStoreIntervalWide.PurgeEdgeMargin)
            {
                sql = QueryStoreIntervalWide.WithEdgeMargin(sql, QueryStoreIntervalWide.EdgeMarginSqlFor(margin));
            }

            await using var explain = new NpgsqlCommand("EXPLAIN (ANALYZE, FORMAT JSON) " + sql, connection);
            explain.Parameters.Add(Int(ServerId));
            explain.Parameters.Add(Stamp(readStart));
            explain.Parameters.Add(Stamp(end));
            explain.Parameters.Add(Int(Top));
            explain.Parameters.Add(DatabaseFilter.One("db1").Parameter());
            explain.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = "Regular" });
            explain.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = DBNull.Value });
            explain.Parameters.Add(Stamp(plan.S));
            explain.Parameters.Add(Stamp(plan.E));
            explain.Parameters.Add(Int(TopFill.FinalCandidates(Top)));
            explain.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = QueryStoreTopStartHours.HourValues(plan) });
            foreach (var bound in QueryStoreTopStartHours.RangeValues(plan))
            {
                explain.Parameters.Add(Stamp(bound));
            }

            var json = Convert.ToString(await explain.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture)!;
            using var document = JsonDocument.Parse(json);
            var scans = PlanNodes(document.RootElement[0].GetProperty("Plan"))
                .Count(n => n.GetProperty("Node Type").GetString()!.Contains("Scan", StringComparison.Ordinal)
                    && ((n.TryGetProperty("Relation Name", out var relation) && relation.GetString()!.Contains("query_store_interval_wide", StringComparison.Ordinal))
                        || (n.TryGetProperty("Alias", out var alias) && alias.GetString()!.Contains("query_store_interval_wide", StringComparison.Ordinal))));

            Assert.True(scans >= 1, "the plan scans the wide table for the edges");
            /* The four edge arms once, and each wide run twice (it stays inline in parts, one read per step of the rank). */
            var allowed = 4 + (2 * plan.WideRuns.Count);
            Assert.True(scans <= allowed, $"the plan holds {scans} scans of the wide table for {allowed} allowed: an edge arm runs once per step of the rank");
        });
    }

    /// <summary>
    /// #10941: a window whose needed hours reach the current hour leaves the last wide run open (no ceiling), the arm no other test reaches because the
    /// seeded rows are in the past and the read's clock is the real one. The read's clock is injected so "now" falls inside the seeded days. A row
    /// of the window's own interval-start hour is collected after that injected "now" (a late collection, ten hours after its start), so only the open run
    /// can read it, and it ranks first: the answer is the split statement's only when the open run ran.
    /// </summary>
    [Fact]
    public async Task AWindowThatReachesNow_ReadsItsLastWideRunOpen_AndEqualsTheSplitStatement()
    {
        await RunLiveAsync(async (connection, source, ct) =>
        {
            /* Query 900 is a key of its own, so no existing key's rows split between hour buckets. */
            await ExecAsync(connection, @"
INSERT INTO collect.query_store_interval_wide
(collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
 module_name, query_hash, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads, avg_logical_io_writes,
 avg_physical_io_reads, avg_rowcount, query_plan_hash, replica_role, runtime_stats_interval_id, interval_start_time_utc)
VALUES (TIMESTAMP '2026-01-14 15:20:00', 1, 'db1', 900, 900, 'Regular', TIMESTAMP '2026-01-14 05:10:00', TIMESTAMP '2026-01-14 05:20:00',
        NULL, 'h900', 50, 5000000, 10, 100, 1, 1, 1, 'ph0', NULL, 900100000, TIMESTAMP '2026-01-14 05:00:00')", ct);

            var start = H(13, 3).AddMinutes(20);
            var end = H(14, 6).AddMinutes(50);
            DarlingDataReader.TestOnlyStartHoursNow.Value = () => H(14, 7).AddMinutes(10);
            try
            {
                var answer = await ReadAsync(connection, source, start, end, null, null, null, ct);
                Assert.True(ReadScope.SourceHourlySummary == answer.Source, $"source {answer.Source} ({answer.Reason})");
                Assert.Contains(answer.Split, row => row.StartsWith("db1|900|", StringComparison.Ordinal));
                Assert.True(answer.Split.SequenceEqual(answer.Rows), "the answer differs from the split statement's: the open last run did not read the late collection");
            }
            finally
            {
                DarlingDataReader.TestOnlyStartHoursNow.Value = null;
            }
        });
    }

    /// <summary>
    /// #10941: a build that does not know <c>top_start_built_seq</c> (the build before V345, after a rollback) rewrites a pair's top rows with a NULL
    /// <c>start_hour</c> and leaves the column as it was. It rebuilds a pair only when <c>built_seq</c> or another sequence it knows trails <c>late_seq</c>.
    /// The state under test is the one the top-only pass can leave: a late write between its plan and its read of <c>late_seq</c>, so the pair has
    /// <c>built_seq</c> behind and the pass marks <c>top_built_seq</c> at the new value. The pass must not mark <c>top_start_built_seq</c> then, or the
    /// older build's rebuild would leave the pair level for it with rows that carry no <c>start_hour</c>, and the summary arm would drop them.
    /// </summary>
    [Fact]
    public async Task AnOlderBuildsRebuildOfAPairTheTopOnlyPassMarked_ReadsTheHourWide_NotAsAnUndercount()
    {
        await RunLiveAsync(async (connection, source, ct) =>
        {
            var hour = H(13, 12);
            await ExecAsync(connection, @"
UPDATE collect.query_store_compose_stamp_built
SET late_seq = 5, built_seq = 4, hash_built_seq = 4, fleet_built_seq = 4, top_built_seq = NULL, top_start_built_seq = NULL
WHERE hour = TIMESTAMP '2026-01-13 12:00:00' AND server_id = 1", ct);
            Assert.NotNull(await QueryStoreComposeStamp.BuildTopHourAsync(connection, hour, ct));

            Assert.Equal(1L, await ScalarAsync(connection, @"
SELECT count(*) FROM collect.query_store_compose_stamp_built
WHERE hour = TIMESTAMP '2026-01-13 12:00:00' AND server_id = 1 AND top_built_seq = 5 AND top_start_built_seq IS NULL", ct));

            /* The older build's rebuild of that pair: the top rows rewritten with no start_hour, and the effect of its upsert (the build before V345,
               QueryStoreComposeStamp.UpsertBuiltSql as of the #10597 merge): its ON CONFLICT list names the four sequences it knows, set to the
               late_seq it read, and never top_start_built_seq. */
            await ExecAsync(connection, @"
UPDATE collect.query_store_top_hourly SET start_hour = NULL WHERE hour = TIMESTAMP '2026-01-13 12:00:00' AND server_id = 1;
UPDATE collect.query_store_compose_stamp_built
SET built_seq = 5, hash_built_seq = 5, fleet_built_seq = 5, top_built_seq = 5
WHERE hour = TIMESTAMP '2026-01-13 12:00:00' AND server_id = 1", ct);

            var valid = new List<DateTime>();
            await using (var hours = new NpgsqlCommand(QueryStoreTopStartHours.ValidHoursSql, connection))
            {
                hours.Parameters.Add(Int(ServerId));
                hours.Parameters.Add(Stamp(H(13, 0)));
                hours.Parameters.Add(Stamp(H(14, 0)));
                await using var reader = await hours.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    valid.Add(reader.GetDateTime(0));
                }
            }

            Assert.DoesNotContain(hour, valid);
            Assert.Contains(H(13, 11), valid);

            var answer = await ReadAsync(connection, source, H(13, 10).AddMinutes(17), H(14, 10).AddMinutes(17), null, null, null, ct);
            Assert.True(ReadScope.SourceHourlySummary == answer.Source, $"source {answer.Source} ({answer.Reason})");
            Assert.True(answer.Split.SequenceEqual(answer.Rows), "the hour whose rows an older build rewrote was read from the summary and under-counted");
        });
    }

    /// <summary>
    /// #10959: a server whose clock runs two hours ahead of the store's (srv3: every row's interval starts two hours after it was collected). Query
    /// 777 is collected once, at 10:20 on the 13th, so its interval starts at 12:20, inside the window that begins at 12:00. The summary route reads the
    /// collection hours from 11:00, so neither of its arms reaches that collection. Every other row of the server is skewed the same way, so the newest hour
    /// shows it.
    /// </summary>
    private const string SkewedServerSql = @"
INSERT INTO collect.query_store_interval_wide
(collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
 module_name, query_hash, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads, avg_logical_io_writes,
 avg_physical_io_reads, avg_rowcount, query_plan_hash, replica_role, runtime_stats_interval_id, interval_start_time_utc)
SELECT
    st + interval '20 minutes', 3, 'db1', q, q, 'Regular',
    st + interval '2 hours 5 minutes', st + interval '2 hours 10 minutes',
    NULL, 'h' || q, 5, 1000 + q * 10 + h % 7, 10, 100, 1, 1, 1, 'ph0', NULL, q * 100000 + h, st + interval '2 hours'
FROM
(
    SELECT q, h, TIMESTAMP '2026-01-11 00:00:00' + make_interval(hours => h) AS st
    FROM generate_series(1, 6) AS q
    CROSS JOIN generate_series(0, 95) AS h
) AS s;
INSERT INTO collect.query_store_interval_wide
(collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
 module_name, query_hash, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads, avg_logical_io_writes,
 avg_physical_io_reads, avg_rowcount, query_plan_hash, replica_role, runtime_stats_interval_id, interval_start_time_utc)
VALUES (TIMESTAMP '2026-01-13 10:20:00', 3, 'db1', 777, 777, 'Regular', TIMESTAMP '2026-01-13 12:25:00', TIMESTAMP '2026-01-13 12:30:00',
        NULL, 'h777', 50, 90000000, 10, 100, 1, 1, 1, 'ph0', NULL, 777100000, TIMESTAMP '2026-01-13 12:20:00');";

    private static async Task<JsonDocument> ToolAsync(NpgsqlDataSource source, string server, CancellationToken ct) =>
        JsonDocument.Parse(await DarlingMcpDataTools.GetQueryStoreTop(source, server, hours_back: 24, top: Top, database_name: null, as_of: "2026-01-14T12:00:00Z",
            execution_type: null, module_name: null, full_text: false, previewLength: 100, cancellationToken: ct));

    private static List<long> QueryIds(JsonElement root) =>
        root.GetProperty("queries").EnumerateArray().Select(q => q.GetProperty("query_id").GetInt64()).ToList();

    /// <summary>
    /// #10959: the server whose clock runs ahead keeps its row (query 777, collected before the summary route's first collection hour) and the answer
    /// names the server and the slower route. On the summary route alone the row is missing.
    /// </summary>
    [Fact]
    public async Task AServerWhoseClockRunsTwoHoursAhead_KeepsItsRow_AndTheAnswerSaysItTookTheSlowerRoute()
    {
        await RunLiveAsync(async (connection, source, ct) =>
        {
            using var scope = ReadScope.Open(null);
            using var document = await ToolAsync(source, "srv3", ct);
            var root = document.RootElement;
            Assert.Contains(777L, QueryIds(root));
            Assert.True(root.TryGetProperty("clock_ahead_note", out var note), "the answer names the server whose clock runs ahead");
            Assert.Contains("srv3", note.GetString(), StringComparison.Ordinal);
            Assert.Equal(ReadScope.SourceIntervalTable, scope.Scope.Source);
        }, SkewedServerSql);
    }

    /// <summary>#10959: a server with no skew still reads from the hourly summary, and its answer carries no clock note.</summary>
    [Fact]
    public async Task AServerWithNoSkew_StillTakesTheSummaryRoute_AndCarriesNoClockNote()
    {
        await RunLiveAsync(async (connection, source, ct) =>
        {
            using var scope = ReadScope.Open(null);
            using var document = await ToolAsync(source, "srv1", ct);
            var root = document.RootElement;
            Assert.NotEmpty(QueryIds(root));
            Assert.False(root.TryGetProperty("clock_ahead_note", out _));
            Assert.Equal(ReadScope.SourceHourlySummary, scope.Scope.Source);
        }, SkewedServerSql);
    }

    /// <summary>
    /// #10959: the raw table's rows of the skewed server, the same intervals the wide table holds. A window under the grid's and the MCP read's
    /// minimum reads this table, and its collection-time floor is an hour below the window.
    /// </summary>
    private const string SkewedServerRawSql = @"
INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, runtime_stats_interval_id,
     first_execution_time, last_execution_time, query_hash, query_plan_hash, execution_count, avg_cpu_time_us, avg_duration_us, is_forced_plan,
     force_failure_count, interval_start_time_utc)
SELECT 5000000 + row_number() OVER (ORDER BY collection_time, query_id), collection_time, server_id, 'srv3', database_name, query_id, plan_id,
       execution_type_desc, runtime_stats_interval_id, first_execution_time, last_execution_time, query_hash, query_plan_hash, execution_count,
       avg_cpu_time_us, avg_duration_us, false, 0, interval_start_time_utc
FROM collect.query_store_interval_wide
WHERE server_id = 3;";

    private static async Task<JsonDocument> RawToolAsync(NpgsqlDataSource source, string server, string asOf, CancellationToken ct) =>
        JsonDocument.Parse(await DarlingMcpDataTools.GetQueryStoreTop(source, server, hours_back: 1, top: Top, database_name: null, as_of: asOf,
            execution_type: null, module_name: null, full_text: false, previewLength: 100, cancellationToken: ct));

    /// <summary>
    /// #10959: a one-hour window over every database reads the raw table, whose collection-time floor sat an hour below the window's start. Query 777
    /// of the server whose clock runs two hours ahead was collected at 10:20 and starts at 12:20, inside [12:00, 13:00), and the floor at 11:00 dropped
    /// it. The floor moves down by the measured skew, so the row is kept and the answer names the server.
    /// </summary>
    [Fact]
    public async Task ARawRouteReadOfAServerWhoseClockRunsTwoHoursAhead_KeepsItsRow_AndTheAnswerCarriesTheNote()
    {
        await RunLiveAsync(async (connection, source, ct) =>
        {
            await ExecAsync(connection, SkewedServerRawSql, ct);
            using var scope = ReadScope.Open(null);
            using var document = await RawToolAsync(source, "srv3", "2026-01-13T13:00:00Z", ct);
            var root = document.RootElement;
            Assert.Equal(ReadScope.SourceRaw, scope.Scope.Source);
            Assert.Contains(777L, QueryIds(root));
            Assert.True(root.TryGetProperty("clock_ahead_note", out var note), "the answer names the server whose clock runs ahead");
            Assert.Contains("srv3", note.GetString(), StringComparison.Ordinal);
        }, SkewedServerSql);
    }

    /// <summary>
    /// #10959: the raw route measures the skew from the raw table it reads, so a server the wide table holds nothing of (no rows, no coverage row, as a
    /// store whose table read is refused or faulted) still gets its skew, and the read keeps the row and carries the note.
    /// </summary>
    [Fact]
    public async Task ARawRouteReadOfAServerWhoseClockRunsTwoHoursAhead_StillMeasuresIt_WhenTheWideTableHoldsNothingOfTheServer()
    {
        await RunLiveAsync(async (connection, source, ct) =>
        {
            await ExecAsync(connection, SkewedServerRawSql, ct);
            await ExecAsync(connection, "DELETE FROM collect.query_store_interval_wide WHERE server_id = 3; DELETE FROM collect.query_store_interval_wide_coverage WHERE server_id = 3", ct);
            using var document = await RawToolAsync(source, "srv3", "2026-01-13T13:00:00Z", ct);
            var root = document.RootElement;
            Assert.Contains(777L, QueryIds(root));
            Assert.True(root.TryGetProperty("clock_ahead_note", out var note), "the answer names the server whose clock runs ahead");
            Assert.Contains("srv3", note.GetString(), StringComparison.Ordinal);
        }, SkewedServerSql);
    }

    /// <summary>#10959: a raw route read of a server with no skew carries no note, and keeps the rows it always kept.</summary>
    [Fact]
    public async Task ARawRouteReadOfAServerWithNoSkew_CarriesNoClockNote()
    {
        await RunLiveAsync(async (connection, source, ct) =>
        {
            await ExecAsync(connection, SkewedServerRawSql.Replace("'srv3'", "'srv1'", StringComparison.Ordinal).Replace("server_id = 3", "server_id = 1", StringComparison.Ordinal)
                .Replace("5000000", "6000000", StringComparison.Ordinal), ct);
            using var document = await RawToolAsync(source, "srv1", "2026-01-13T13:00:00Z", ct);
            Assert.NotEmpty(QueryIds(document.RootElement));
            Assert.False(document.RootElement.TryGetProperty("clock_ahead_note", out _));
        }, SkewedServerSql);
    }

    /// <summary>#10959: a skewed server's empty answer keeps the note. The window is past every row, so the answer is empty, and the probe still measured the skew.</summary>
    [Fact]
    public async Task ASkewedServersEmptyAnswer_StillCarriesTheNote()
    {
        await RunLiveAsync(async (connection, source, ct) =>
        {
            await ExecAsync(connection, SkewedServerRawSql, ct);
            using var document = await RawToolAsync(source, "srv3", "2026-01-20T13:00:00Z", ct);
            var root = document.RootElement;
            Assert.False(root.TryGetProperty("queries", out var queries) && queries.GetArrayLength() > 0);
            Assert.True(root.TryGetProperty("clock_ahead_note", out var note), "the empty answer names the server whose clock runs ahead");
            Assert.Contains("srv3", note.GetString(), StringComparison.Ordinal);
        }, SkewedServerSql);
    }

    /// <summary>
    /// #10959: the raw probe's statement is an aggregate over one bound, so a server with no raw row gets one row of NULLs and not no row. That is no
    /// skew, and a server with rows still gets its skew from the same statement.
    /// </summary>
    [Fact]
    public async Task TheRawProbe_OfAServerWithNoRawRow_IsNoSkew_AndOfASkewedServerIsItsSkew()
    {
        await RunLiveAsync(async (connection, source, ct) =>
        {
            Assert.Null(await QueryStoreClockAhead.ReadRawAsync(connection, null!, 3, 30, ct));
            await ExecAsync(connection, SkewedServerRawSql, ct);
            Assert.Equal(TimeSpan.FromMinutes(110), await QueryStoreClockAhead.ReadRawAsync(connection, null!, 3, 30, ct));
        }, SkewedServerSql);
    }

    /// <summary>
    /// #12690: a clock 90 minutes ahead with 60 minute intervals. Query 778 is in the interval starting 14:00 and was collected 50 minutes into
    /// it (13:20 on the store's clock), so its interval starts only 40 minutes after its collection, though it last ran 89 minutes after it.
    /// </summary>
    private const string LateInIntervalSkewSql = @"
INSERT INTO collect.query_store_interval_wide
(collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
 module_name, query_hash, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads, avg_logical_io_writes,
 avg_physical_io_reads, avg_rowcount, query_plan_hash, replica_role, runtime_stats_interval_id, interval_start_time_utc)
VALUES
(TIMESTAMP '2026-01-13 10:35:00', 3, 'db1', 777, 777, 'Regular', TIMESTAMP '2026-01-13 12:01:00', TIMESTAMP '2026-01-13 12:04:00',
 NULL, 'h777', 50, 90000000, 10, 100, 1, 1, 1, 'ph0', NULL, 777100000, TIMESTAMP '2026-01-13 12:00:00'),
(TIMESTAMP '2026-01-13 13:20:00', 3, 'db1', 778, 778, 'Regular', TIMESTAMP '2026-01-13 14:01:00', TIMESTAMP '2026-01-13 14:49:00',
 NULL, 'h778', 50, 90000000, 10, 100, 1, 1, 1, 'ph0', NULL, 778100000, TIMESTAMP '2026-01-13 14:00:00');";

    [Fact]
    public async Task AClock90MinutesAhead_ProbedLateInA60MinuteInterval_KeepsTheWindowsFirstRows()
    {
        await RunLiveAsync(async (connection, source, ct) =>
        {
            await ExecAsync(connection, SkewedServerRawSql, ct);
            using var document = await RawToolAsync(source, "srv3", "2026-01-13T13:00:00Z", ct);
            var root = document.RootElement;
            Assert.Contains(777L, QueryIds(root));
            Assert.True(root.TryGetProperty("clock_ahead_note", out _), "the answer names the server whose clock runs ahead");
            Assert.Equal(TimeSpan.FromMinutes(89), await QueryStoreClockAhead.ReadRawAsync(connection, null!, 3, 30, ct));
            Assert.Equal(TimeSpan.FromMinutes(89), await QueryStoreClockAhead.ReadAsync(connection, null!, 3, QueryStoreIntervalWide.PurgeEdgeMargin, 30, ct));
        }, LateInIntervalSkewSql);
    }

    /// <summary>#10959: the Viewer's grid read of the same window takes the raw table too, and moves its floor by the same skew.</summary>
    [Fact]
    public async Task TheViewersRawRead_OfAServerWhoseClockRunsTwoHoursAhead_KeepsItsRow()
    {
        await RunLiveAsync(async (connection, source, ct) =>
        {
            await ExecAsync(connection, SkewedServerRawSql, ct);
            await using var viewer = new ViewerDataService(ScratchConnectionString.Value!);
            var rows = await viewer.GetQueryStoreTopQueriesAsync(3, H(13, 12), H(13, 13), Top, cancellationToken: ct);
            Assert.Contains(777L, rows.Select(r => r.QueryId));
        }, SkewedServerSql);
    }
}
