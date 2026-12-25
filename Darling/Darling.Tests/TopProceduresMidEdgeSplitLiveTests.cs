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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using Line = (string Database, string Schema, string Object, string Type, long Executions, long CpuUs, long ElapsedUs, long MinCpu, long MaxCpu, long MinElapsed, long MaxElapsed);

namespace Darling.Tests;

/// <summary>
/// #11966: the top-procedures mid route reads the two raw edges of its window (the partial hours either side of the rollup's whole hours) as
/// two arms, one per edge. The page, and the sums the ranking step orders by, are those of a plain raw read of the window, whatever the window:
/// partial hours at both ends, a window that starts or ends on an hour, the shortest mid, a window with no whole hour to roll up and a window
/// under an hour.
///
/// <para><b>The seed.</b> Four procedures, one row at each of a set of offsets around every hour of 48 hours: one second before the hour, on
/// the hour, one second after it, and at 15, 20, 30, 40 and 45 minutes. A window that starts or ends on an hour, at :20 or at :40 therefore has
/// a row exactly on its own bound, and the mid's start and end have a row exactly on them and one second either side. Every row is an honest
/// sample, each with its own extremes.</para>
///
/// <para>The split changes the plan only: the old statement returned these same rows, so this test passes on it too. It pins that the split
/// drops no row and counts none twice at the places the two edges meet the mid.</para>
///
/// <para><b>#1776 own-store</b>: the test mints a scratch database, because it builds continuous aggregates the shared fixture must never inherit.</para>
/// </summary>
public sealed class TopProceduresMidEdgeSplitLiveTests
{
    private const int ServerId = -1196601;
    private const string ServerName = "a11966-mid-edge-split";
    private const int Top = 10;

    private static DateTime FloorToHour(DateTime t) => new(t.Year, t.Month, t.Day, t.Hour, 0, 0, DateTimeKind.Unspecified);

    /// <summary>A window (hours back from the seed's end hour, plus minutes) and whether the mid route serves it.</summary>
    private sealed record Window(string Name, int StartHoursBack, int StartMinute, int EndHoursBack, int EndMinute, bool ServedByMid);

    private static readonly Window[] Windows =
    [
        new("partial hours at both ends", 46, 20, 2, 40, true),
        new("starts and ends on an hour", 30, 0, 6, 0, true),
        new("starts on an hour, ends partway", 20, 0, 8, 15, true),
        new("starts partway, ends on an hour", 20, 45, 5, 0, true),
        new("the shortest mid, two whole hours", 12, 30, 9, 30, true),
        new("one whole hour, too few for the mid", 12, 30, 10, 20, false),
        new("under an hour", 9, 10, 9, 50, false),
    ];

    [Fact]
    public async Task TheMidPage_IsThePlainRawPage_ForEveryWindowShape()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live top procedures edge split tests.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.SkipWhen(!await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct), "The mid route reads a TimescaleDB continuous aggregate.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await RunAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        await RunAsync(connection, ProcedureStatsNameIndex.CreateSql, ct);

        var end = FloorToHour(DateTime.UtcNow);
        var seedStart = end.AddHours(-48);
        var bodySucceeded = false;
        try
        {
            await SeedAsync(connection, seedStart, end, ct);

            async Task RefreshAsync()
            {
                foreach (var view in new[] { TimescaleSupport.ProcedureStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView })
                {
                    await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
                    refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, seedStart.AddHours(-1));
                    refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, end);
                    await refresh.ExecuteNonQueryAsync(ct);
                }
            }

            await RefreshAsync();
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            foreach (var window in Windows)
            {
                var start = end.AddHours(-window.StartHoursBack).AddMinutes(window.StartMinute);
                var windowEnd = end.AddHours(-window.EndHoursBack).AddMinutes(window.EndMinute);
                await AssertWindowAsync(source, window, start, windowEnd, ct);
            }

            /* #13236: the web Compare grid's read of named procedures, one of them with no database, on the mid route and on raw alone. */
            await RunAsync(connection, """
                INSERT INTO collect.procedure_stats
                    (collection_id, collection_time, server_id, server_name, schema_name, object_name, object_type, delta_execution_count,
                     delta_worker_time, delta_elapsed_time, last_execution_time, sample_interval_seconds)
                SELECT collection_id + 50000, collection_time, server_id, server_name, schema_name, object_name, object_type, delta_execution_count,
                       delta_worker_time, delta_elapsed_time, last_execution_time, sample_interval_seconds
                FROM collect.procedure_stats
                WHERE object_name = 'usp_A'
                """, ct);
            await RefreshAsync();
            var keyedEnd = end.AddHours(-2).AddMinutes(-20);
            foreach (var (hours, byMid) in new[] { (24, true), (1, false) })
            {
                var routed = await DarlingDataReader.GetTopProceduresByCpuRoutedAsync(source, ServerId, keyedEnd.AddHours(-hours), keyedEnd, Top, DatabaseFilter.All, TopRanking.Cpu, ct);
                Assert.Equal(byMid, routed.ServedByHourlyMid);
                await WebTopCompareByQueryLiveTests.AssertKeyedAsync(
                    scratch, "get_top_procedures_by_cpu", $"?server={ServerName}&hours={hours}&as_of={keyedEnd:yyyy-MM-ddTHH:mm:ssZ}", $"{hours} hours");
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    private static async Task AssertWindowAsync(NpgsqlDataSource source, Window window, DateTime start, DateTime end, CancellationToken ct)
    {
        var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(source, ct);
        var mid = DarlingDataReader.PlanProceduresHourlyMid(rollups, coverage, TopRanking.Cpu, start, end);
        Assert.True(window.ServedByMid == (mid is not null), $"{window.Name}: the mid is planned exactly when the window has two whole hours to roll up");

        var raw = await ReadRawPageAsync(source, start, end, ct);
        Assert.NotEmpty(raw);

        var result = await DarlingDataReader.GetTopProceduresByCpuRoutedAsync(source, ServerId, start, end, Top, DatabaseFilter.All, TopRanking.Cpu, ct);
        Assert.Equal(RetentionTier.Raw, result.Tier);
        Assert.True(window.ServedByMid == result.ServedByHourlyMid, $"{window.Name}: the mid route serves the page exactly when the mid is planned");
        var page = result.Rows
            .Select(r => (r.DatabaseName, r.SchemaName, r.ObjectName, r.ObjectType.Trim(), r.TotalExecutions, r.TotalCpuUs, r.TotalElapsedUs,
                r.MinCpuUs, r.MaxCpuUs, r.MinElapsedUs, r.MaxElapsedUs))
            .ToList();
        Assert.True(raw.SequenceEqual(page), $"{window.Name}: the page is the plain raw page");

        if (mid is null)
        {
            return;
        }

        /* The page above only orders by the ranking sums, and the totals it shows come from raw either way, so a row the edges drop or count twice
           would show only as a changed order. The sums themselves are compared here, for every procedure, against a plain sum of the window. */
        var ranked = await ReadRankingSumsAsync(source, mid, start, end, ct);
        var plain = await ReadPlainSumsAsync(source, start, end, ct);
        Assert.Equal(plain.Count, ranked.Count);
        Assert.True(plain.SequenceEqual(ranked), $"{window.Name}: the ranking step sums each procedure's CPU over the window exactly once");
    }

    /// <summary>The plain raw statement over the window, bound as the routed read binds it, the page's columns by name.</summary>
    private static async Task<List<Line>> ReadRawPageAsync(NpgsqlDataSource source, DateTime start, DateTime end, CancellationToken ct)
    {
        var sql = QueryTagReadJoin.Apply(TopRankings.Apply(DarlingDataReader.TopProceduresSql, TopRanking.Cpu, hourly: false), ServerId, null);
        await using var command = source.CreateCommand(sql);
        DarlingMcpReadParameters.AddWindow(command, ServerId, start, end);
        DarlingMcpReadParameters.AddInt(command, Top);
        command.Parameters.Add(DatabaseFilter.All.Parameter());
        command.Parameters.Add(DatabaseFilter.All.ExcludeParameter());

        var rows = new List<Line>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            long Value(string name) => reader.IsDBNull(reader.GetOrdinal(name)) ? 0 : reader.GetInt64(reader.GetOrdinal(name));
            rows.Add((
                reader.GetString(0),
                reader.GetString(1),
                reader.GetString(2),
                reader.GetString(3).Trim(),
                Value("total_executions"),
                Value("total_cpu_us"),
                Value("total_elapsed_us"),
                Value("min_worker_time"),
                Value("max_worker_time"),
                Value("min_elapsed_time"),
                Value("max_elapsed_time")));
        }

        return rows;
    }

    /// <summary>The mid route's ranking step (its winners, every procedure kept), read as each procedure's CPU sum.</summary>
    private static async Task<List<(string Key, long Cpu)>> ReadRankingSumsAsync(
        NpgsqlDataSource source, DarlingDataReader.HourlyMid mid, DateTime start, DateTime end, CancellationToken ct)
    {
        var sql = TopRankings.Apply(DarlingDataReader.TopProceduresMidWinnersSql, TopRanking.Cpu, hourly: true)
                      .Replace(DarlingDataReader.HourlyMidRelationPlaceholder, mid.Relation, StringComparison.Ordinal)
                  + "\nSELECT win_database_name, win_schema_name, win_object_name, rank_cpu FROM winners ORDER BY 1, 2, 3";
        await using var command = source.CreateCommand(QueryTagReadJoin.Apply(sql, ServerId, null));
        DarlingMcpReadParameters.AddWindow(command, ServerId, start, end);
        DarlingMcpReadParameters.AddInt(command, 1000);
        command.Parameters.Add(DatabaseFilter.All.Parameter());
        command.Parameters.Add(DatabaseFilter.All.ExcludeParameter());
        DarlingMcpReadParameters.AddTimestamp(command, mid.MidStart);
        DarlingMcpReadParameters.AddTimestamp(command, mid.MidEnd);
        return await ReadSumsAsync(command, ct);
    }

    private static async Task<List<(string Key, long Cpu)>> ReadPlainSumsAsync(NpgsqlDataSource source, DateTime start, DateTime end, CancellationToken ct)
    {
        await using var command = source.CreateCommand("""
            SELECT database_name, schema_name, object_name, SUM(delta_worker_time)
            FROM procedure_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            GROUP BY database_name, schema_name, object_name
            ORDER BY 1, 2, 3
            """);
        DarlingMcpReadParameters.AddWindow(command, ServerId, start, end);
        return await ReadSumsAsync(command, ct);
    }

    private static async Task<List<(string Key, long Cpu)>> ReadSumsAsync(NpgsqlCommand command, CancellationToken ct)
    {
        var rows = new List<(string, long)>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(($"{reader.GetString(0)}.{reader.GetString(1)}.{reader.GetString(2)}", Convert.ToInt64(reader.GetValue(3))));
        }

        return rows;
    }

    /// <summary>
    /// Four procedures (two databases) with a row at each offset around every hour of the seed. Executions, CPU and elapsed differ by procedure
    /// and by hour so a row counted twice or lost changes a sum, and each row carries extremes of its own.
    /// </summary>
    private static async Task SeedAsync(NpgsqlConnection connection, DateTime seedStart, DateTime end, CancellationToken ct)
    {
        await using var insert = new NpgsqlCommand($"""
            INSERT INTO collect.procedure_stats
                (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type, sql_handle,
                 delta_execution_count, delta_worker_time, delta_elapsed_time, min_worker_time, max_worker_time, min_elapsed_time, max_elapsed_time,
                 last_execution_time, sample_interval_seconds)
            SELECT {ServerId}::bigint * 100000 + row_number() OVER (ORDER BY h, o.s, p.n),
                   h + o.s * interval '1 second', {ServerId}, '{ServerName}', p.db, 'dbo', p.name, 'P', '0x' || p.name,
                   1 + ((e + p.n) % 4),
                   100 * p.n + (e % 23) * 3 + (o.s % 7),
                   200 * p.n + (e % 17) * 5 + (o.s % 11),
                   5 + (e % 11) * 3 + p.n,
                   60 + (e % 13) * 7 + p.n * 10 + (o.s % 5),
                   9 + (e % 7) * 2 + p.n,
                   120 + (e % 19) * 6 + p.n * 15 + (o.s % 3),
                   h + o.s * interval '1 second', 300
            FROM generate_series($1::timestamp, $2::timestamp - interval '1 hour', interval '1 hour') AS h,
                 LATERAL (SELECT (extract(epoch FROM h) / 3600)::bigint AS e) AS ev,
                 (VALUES (-1), (0), (1), (900), (1200), (1800), (2400), (2700)) AS o(s),
                 (VALUES (1, 'Sales', 'usp_A'), (2, 'Sales', 'usp_B'), (3, 'Ops', 'usp_C'), (4, 'Ops', 'usp_D')) AS p(n, db, name)
            """, connection);
        insert.Parameters.AddWithValue(NpgsqlDbType.Timestamp, seedStart);
        insert.Parameters.AddWithValue(NpgsqlDbType.Timestamp, end);
        await insert.ExecuteNonQueryAsync(ct);
    }

    private static async Task RunAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 600 };
        await command.ExecuteNonQueryAsync(ct);
    }
}
