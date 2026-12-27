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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11918: the window fields of get_finops database_resources describe the tiers that answered. The CPU half reads the hourly rollup past raw
/// retention and the I/O half is always raw file_io_stats, so a 168 hour read says which half starts late and names the CPU route.
/// <b>#1776 own-store</b>: each test mints a scratch store (the continuous aggregates must never be inherited), so the class is not in the <c>live-postgres</c> collection.
/// </summary>
public sealed class FinOpsDatabaseResourcesWindowLiveTests
{
    private const int ServerId = -1191801;
    private const string ServerName = "a11918-resources";
    private const string DbA = "SalesDb";
    private const string DbB = "ReportDb";
    private const int Hours = 168;

    /// <summary>Seeds statement rows every 20 minutes from <paramref name="statementsFrom"/> to three hours ago and one I/O row per database at <paramref name="ioFrom"/>, then refreshes the hourly rollups.</summary>
    private static async Task<(JsonDocument Finops, JsonDocument CpuByDatabase, DateTime StatementsFrom, DateTime IoFrom)> ReadAsync(
        double statementsFromHoursBack, double ioFromHoursBack, CancellationToken ct, RollupFill fill = RollupFill.Legacy, string view = "database_resources", int hours = Hours, double? ioRollupFromHoursBack = null,
        bool toNow = false, Func<NpgsqlConnection, string, Task>? inspect = null)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live database_resources window tests.");

        await using var scratch = await PreparedStore.Aggregates.CloneAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        var now = DarlingMcpTestData.Naive(DateTime.UtcNow);
        var top = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified);
        var statementsFrom = now.AddHours(-statementsFromHoursBack);
        var ioFrom = now.AddHours(-ioFromHoursBack);
        var rows = (int)(((toNow ? now : top.AddHours(-3)) - statementsFrom).TotalMinutes / 20);
        var databases = new[] { DbA, DbB };
        for (var i = 0; i < databases.Length; i++)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, sql_handle, plan_handle,
                                                   query_text, delta_execution_count, delta_worker_time, delta_elapsed_time, sample_interval_seconds)
                  SELECT $1 + g, $2 + g * INTERVAL '20 minutes', $3, $4, $5, $6, '0xPLAN', $7, '0xP', 'SELECT 1', 3, $8, $8 * 2, 300
                  FROM generate_series(0, $9) AS g",
                CollectionIdGenerator.Next() + (i + 1) * 10_000_000L, statementsFrom, ServerId, ServerName, databases[i], "0xQ" + i, "0xH" + i, (long)(i + 1) * 1_000_000L, rows - 1);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collect.file_io_stats (collection_id, collection_time, server_id, server_name, database_name, file_name,
                    file_type, physical_name, size_mb, delta_reads, delta_writes, delta_read_bytes, delta_write_bytes,
                    delta_stall_read_ms, delta_stall_write_ms)
                  VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)",
                CollectionIdGenerator.Next(), ioFrom, ServerId, ServerName, databases[i], "f" + i + ".mdf", "ROWS", "D:\\data\\f" + i + ".mdf",
                100m, 10L, 10L, 1_054_000L * (i + 1), 3_333_333L, 120L, 30L);
        }

        if (fill == RollupFill.Legacy)
        {
            await RefreshAsync(connection, [TimescaleSupport.QueryStatsDbHourlyView, TimescaleSupport.QueryStatsHourlyView],
                statementsFrom.AddHours(-2), top.AddHours(-2), ct);
            /* #12399: a young io hourly rollup holds only the hours from its own floor, so raw still holds the hours before it. */
            await RefreshAsync(connection, [TimescaleSupport.QueryStatsIoHourlyView],
                ioRollupFromHoursBack is double young ? now.AddHours(-young) : statementsFrom.AddHours(-2), top.AddHours(-2), ct);
        }
        else
        {
            /* The successors hold the whole history, or only the part above the split hour while the frozen legacy views hold the part below it. */
            var split = fill == RollupFill.Split ? top.AddHours(-50) : statementsFrom.AddHours(-2);
            if (fill == RollupFill.Split)
            {
                await RefreshAsync(connection, [TimescaleSupport.QueryStatsDbHourlyView, TimescaleSupport.QueryStatsHourlyView], statementsFrom.AddHours(-2), split, ct);
            }

            await RefreshAsync(connection,
                [TimescaleSupport.QueryStatsDbIntervalHourlyView, TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView],
                split, top.AddHours(-2), ct);
        }

        if (inspect is not null)
        {
            await inspect(connection, scratch.ConnectionString);
        }

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var finops = JsonDocument.Parse(await DarlingMcpFinOpsTools.GetFinOps(postgres, view, ServerName, hours, 10, cancellationToken: ct));
        var cpu = JsonDocument.Parse(await DarlingMcpWhoDroveItTools.GetCpuByDatabaseCore(postgres, ServerName, hours, 20, null, ct));
        return (finops, cpu, statementsFrom, ioFrom);
    }

    /// <summary>Which rollups hold the seeded history: the frozen legacy views (and the io hourly), only their successors, or the legacy views below a split hour and the successors above it.</summary>
    private enum RollupFill
    {
        Legacy,
        SuccessorOnly,
        Split,
    }

    private static async Task RefreshAsync(NpgsqlConnection connection, string[] views, DateTime from, DateTime to, CancellationToken ct)
    {
        foreach (var view in views)
        {
            await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
            refresh.Parameters.AddWithValue(from);
            refresh.Parameters.AddWithValue(to);
            await refresh.ExecuteNonQueryAsync(ct);
        }
    }

    private static DateTime Start(JsonElement root) =>
        DateTimeOffset.Parse(root.GetProperty("effective_start").GetString()!, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal).UtcDateTime;

    /// <summary>
    /// #13381: at 168 hours every seeded row counts, the ones after the rollup's last built hour too, in the rows, the top lists and the Viewer's
    /// grid. Nothing is left out, so no edge is named.
    /// </summary>
    [Fact]
    public async Task AtAHundredSixtyEightHours_TheHoursTheRollupHasNotBuilt_AreCountedFromRaw()
    {
        var ct = TestContext.Current.CancellationToken;
        List<DatabaseResourceUsageRow>? grid = null;
        DatabaseResourcesNote? note = null;
        long samples = 0;
        var (finops, cpu, _, _) = await ReadAsync(statementsFromHoursBack: Hours - 1, ioFromHoursBack: Hours - 1, ct, toNow: true, inspect: async (connection, connectionString) =>
        {
            await using var count = new NpgsqlCommand("SELECT COUNT(*) FROM collect.query_stats WHERE server_id = $1 AND database_name = $2", connection);
            count.Parameters.AddWithValue(ServerId);
            count.Parameters.AddWithValue(DbA);
            samples = (long)(await count.ExecuteScalarAsync(ct))!;
            await using var viewer = new ViewerDataService(connectionString);
            (grid, note) = await viewer.GetDatabaseResourceUsageWithNoteAsync(ServerId, Hours, ct);
        });
        using (finops)
        using (cpu)
        {
            var root = finops.RootElement;
            var expected = samples * 1000L;
            Assert.Equal(expected, CpuOf(root, "rows", DbA, "cpu_time_ms"));
            Assert.Equal(expected, CpuOf(root, "top_by_total", DbA, "cpu_time_ms"));
            Assert.Equal(expected, grid!.Single(r => r.DatabaseName == DbA).CpuTimeMs);
            Assert.Null(note);
            Assert.False(root.TryGetProperty("materialized_to", out _));
            Assert.False(root.TryGetProperty("start_dropped_from", out _));
        }
    }

    /// <summary>#13381: the rollup holds the hour the window starts in and raw no longer does, so the reply and the Viewer name the dropped part.</summary>
    [Fact]
    public async Task AFirstHourRawNoLongerHolds_IsNamedAsDropped()
    {
        var ct = TestContext.Current.CancellationToken;
        DatabaseResourcesNote? note = null;
        var (finops, _, _, _) = await ReadAsync(statementsFromHoursBack: Hours + 3, ioFromHoursBack: Hours - 1, ct, toNow: true, inspect: async (connection, connectionString) =>
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.query_stats WHERE collection_time < $1", DarlingMcpTestData.Naive(DateTime.UtcNow.AddHours(-100)));
            await using var viewer = new ViewerDataService(connectionString);
            (_, note) = await viewer.GetDatabaseResourceUsageWithNoteAsync(ServerId, Hours, ct);
        });
        using (finops)
        {
            var root = finops.RootElement;
            Assert.NotEmpty(root.GetProperty("start_dropped_from").GetString()!);
            Assert.Equal(root.GetProperty("served_start").GetString(), root.GetProperty("effective_start").GetString());
            Assert.Equal(0, Start(root).Minute);
            Assert.False(root.TryGetProperty("materialized_to", out _));
            Assert.NotNull(note);
        }
    }

    /// <summary>#13381: a store with the per-query hourly rollup and not the per-database one still answers, and names the dropped first hour of its top lists.</summary>
    [Fact]
    public async Task AFirstHourRawNoLongerHolds_IsNamed_WhenOnlyTheTopListsHaveARollup()
    {
        var ct = TestContext.Current.CancellationToken;
        var (finops, cpu, _, _) = await ReadAsync(statementsFromHoursBack: Hours + 3, ioFromHoursBack: Hours - 1, ct, toNow: true, inspect: async (connection, _) =>
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.query_stats WHERE collection_time < $1", DarlingMcpTestData.Naive(DateTime.UtcNow.AddHours(-100)));
            foreach (var view in new[] { TimescaleSupport.QueryStatsDbHourlyView, TimescaleSupport.QueryStatsDbIntervalHourlyView })
            {
                await using var drop = new NpgsqlCommand($"DROP MATERIALIZED VIEW collect.{view} CASCADE", connection);
                await drop.ExecuteNonQueryAsync(ct);
            }
        });
        using (finops)
        using (cpu)
        {
            var root = finops.RootElement;
            Assert.True(root.TryGetProperty("top_by_total", out _), root.GetRawText());
            Assert.NotEmpty(root.GetProperty("start_dropped_from").GetString()!);
        }
    }

    /// <summary>#13381: the daily rollup gets no raw rows, so the Viewer and the tool's edge fields name the day its figures end. The tool takes at
    /// most 168 hours and reaches the daily rollup only when the hourly one lacks the window, so its fields are built here from the shared edges.</summary>
    [Fact]
    public async Task ADailyWindow_NamesWhereTheCpuFiguresEnd()
    {
        var ct = TestContext.Current.CancellationToken;
        const int hours = 95 * 24;
        DatabaseResourcesNote? note = null;
        Dictionary<string, object?>? fields = null;
        var tier = RetentionTier.Raw;
        var built = DateTime.UtcNow.Date.AddDays(-1);
        var (finops, cpu, _, _) = await ReadAsync(statementsFromHoursBack: hours + 48, ioFromHoursBack: 100, ct, toNow: true, inspect: async (connection, connectionString) =>
        {
            await RefreshAsync(connection, [TimescaleSupport.QueryStatsDbDailyView, TimescaleSupport.QueryStatsDailyView],
                DarlingMcpTestData.Naive(built.AddDays(-110)), DarlingMcpTestData.Naive(built), ct);
            await using var viewer = new ViewerDataService(connectionString);
            (_, note) = await viewer.GetDatabaseResourceUsageWithNoteAsync(ServerId, hours, ct);

            await using var source = NpgsqlDataSource.Create(connectionString);
            var now = DateTime.UtcNow;
            var cutoff = now.AddHours(-hours);
            var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(source, ct);
            var route = await DarlingFinOpsDatabaseResourcesReader.ResolveCpuReadRouteAsync(
                rollups, coverage, cutoff, DarlingFinOpsDatabaseResourcesReader.SharedRoute(source, ServerId, rollups, coverage, cutoff, ct));
            tier = route.RowsTier;
            fields = DarlingMcpFinOpsTools.CpuEdgeFields(await DarlingFinOpsDatabaseResourcesReader.ReadCpuEdgesAsync(
                source, ServerId, coverage, route, includeTop: true, cutoff, now, 30, ct));
        });
        using (finops)
        using (cpu)
        {
            Assert.Equal(RetentionTier.Daily, tier);
            var end = DateTimeOffset.Parse((string)fields!["materialized_to"]!, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal).UtcDateTime;
            Assert.Equal(built, end);
            Assert.False(string.IsNullOrEmpty(note?.Text));
        }
    }

    private static long CpuOf(JsonElement root, string list, string database, string field) =>
        root.GetProperty(list).EnumerateArray().Single(r => r.GetProperty("database_name").GetString() == database).GetProperty(field).GetInt64();

    /// <summary>
    /// #12399 review: high_impact's hourly reader sums the rollup for the whole hours and raw rows for the partial first hour, the hours before a
    /// rollup younger than the window, and the hours after its ceiling. The figures hold every seeded row, so the reply must not say the start
    /// was dropped: no <c>served_start</c> or <c>start_dropped_from</c>, and <c>effective_start</c> is not later than the first raw row.
    /// </summary>
    [Theory]
    [InlineData(null)]
    [InlineData(100.0)]
    public async Task HighImpact_CountsTheRawRowsAtItsStart_AndDoesNotSayThemDropped(double? ioRollupFromHoursBack)
    {
        var ct = TestContext.Current.CancellationToken;
        /* The first raw row is one minute before the window's first whole hour, so it sits in the partial first hour. */
        var probe = DateTime.UtcNow.AddHours(-Hours).AddMinutes(3);
        var firstWholeHour = probe.Minute == 0 && probe.Second == 0 ? probe : new DateTime(probe.Year, probe.Month, probe.Day, probe.Hour, 0, 0, DateTimeKind.Utc).AddHours(1);
        var statementsFromHoursBack = (DateTime.UtcNow - firstWholeHour.AddMinutes(-1)).TotalHours;
        var (finops, _, statementsFrom, _) = await ReadAsync(statementsFromHoursBack, ioFromHoursBack: Hours - 1, ct, view: "high_impact", ioRollupFromHoursBack: ioRollupFromHoursBack);
        using (finops)
        {
            var root = finops.RootElement;
            Assert.Equal("high_impact", root.GetProperty("view").GetString());
            Assert.Contains("hourly", root.GetProperty("limit_note").GetString(), StringComparison.OrdinalIgnoreCase);
            /* Every seeded row of each hash is in the total: the rows of the partial first hour and of the hours before a young floor are raw. */
            var nowUtc = DateTime.UtcNow;
            var top = new DateTime(nowUtc.Year, nowUtc.Month, nowUtc.Day, nowUtc.Hour, 0, 0, DateTimeKind.Unspecified);
            var seeded = (long)((top.AddHours(-3) - statementsFrom).TotalMinutes / 20);
            var rowsPerHash = root.GetProperty("rows").EnumerateArray().ToDictionary(r => r.GetProperty("query_hash").GetString()!, r => r.GetProperty("total_executions").GetInt64());
            Assert.Equal(2, rowsPerHash.Count);
            Assert.All(rowsPerHash.Values, executions => Assert.Equal(0, executions % 3));
            Assert.All(rowsPerHash.Values, executions => Assert.InRange(executions / 3, seeded - 3, seeded + 3));
            Assert.False(root.TryGetProperty("served_start", out _));
            Assert.False(root.TryGetProperty("start_dropped_from", out _));
            Assert.False(root.TryGetProperty("materialized_to", out _));
            Assert.False(root.TryGetProperty("end_hour_counted_whole", out _));
            Assert.False(root.TryGetProperty("window_edges_note", out _));
            Assert.True(Start(root) <= statementsFrom.AddMinutes(1), $"effective_start {Start(root):O} is past the first raw row {statementsFrom:O}");
        }
    }

    /// <summary>#12399: inside raw retention the raw rows answer, so there are no hourly edge fields and effective_start stays the request instant.</summary>
    [Theory]
    [InlineData("database_resources")]
    [InlineData("high_impact")]
    public async Task AtTwentyFourHours_NoHourlyEdgesAreNamed_AndTheStartIsTheRequestInstant(string view)
    {
        var ct = TestContext.Current.CancellationToken;
        var (finops, _, _, _) = await ReadAsync(statementsFromHoursBack: Hours - 1, ioFromHoursBack: Hours - 1, ct, view: view, hours: 24);
        using (finops)
        {
            var root = finops.RootElement;
            Assert.False(root.TryGetProperty("served_start", out _));
            Assert.False(root.TryGetProperty("materialized_to", out _));
            Assert.True(Math.Abs((Start(root) - DateTime.UtcNow.AddHours(-24)).TotalMinutes) < 5);
        }
    }

    /// <summary>The rollup and the raw I/O both cover the whole window: the reply says so, names the route, and its per-database CPU is get_cpu_by_database's.</summary>
    [Fact]
    public async Task ARollupCoveredWindow_IsWhole_NamesItsRoute_AndMatchesGetCpuByDatabase()
    {
        var ct = TestContext.Current.CancellationToken;
        var (finops, cpu, _, _) = await ReadAsync(statementsFromHoursBack: Hours - 1, ioFromHoursBack: Hours - 1, ct);
        using (finops)
        using (cpu)
        {
            var root = finops.RootElement;
            Assert.False(root.GetProperty("window_truncated").GetBoolean());
            Assert.Equal(JsonValueKind.Null, root.GetProperty("truncation_note").ValueKind);
            Assert.Contains("hourly rollup", root.GetProperty("cpu_source").GetString(), StringComparison.Ordinal);
            Assert.Equal("collect.file_io_stats", root.GetProperty("io_source").GetString());
            Assert.True(Math.Abs((Start(root) - DateTime.UtcNow.AddHours(-Hours)).TotalMinutes) < 90);

            foreach (var db in new[] { DbA, DbB })
            {
                var finopsCpu = root.GetProperty("rows").EnumerateArray().Single(r => r.GetProperty("database_name").GetString() == db).GetProperty("cpu_time_ms").GetDouble();
                var byDatabase = cpu.RootElement.GetProperty("databases").EnumerateArray().Single(r => r.GetProperty("database_name").GetString() == db).GetProperty("cpu_ms").GetDouble();
                Assert.Equal(byDatabase, finopsCpu, 1.0);
            }
        }
    }

    /// <summary>The rollup is short too: the reply is truncated, starts where the CPU figures start, and names the CPU half and not the I/O half.</summary>
    [Fact]
    public async Task AShortRollup_Truncates_AtTheFirstHourTheCpuFiguresInclude_AndNamesTheCpuHalf()
    {
        var ct = TestContext.Current.CancellationToken;
        var (finops, _, statementsFrom, _) = await ReadAsync(statementsFromHoursBack: 100, ioFromHoursBack: Hours - 1, ct);
        using (finops)
        {
            var root = finops.RootElement;
            Assert.True(root.GetProperty("window_truncated").GetBoolean());
            var start = Start(root);
            Assert.InRange((statementsFrom - start).TotalMinutes, -1, 60);
            var note = root.GetProperty("truncation_note").GetString()!;
            Assert.Contains("rollup of query_stats", note, StringComparison.Ordinal);
            Assert.DoesNotContain("file_io_stats", note, StringComparison.Ordinal);
        }
    }

    /// <summary>The rollup covers the window and only the raw I/O is short: the reply starts where the I/O starts and names the I/O half, not the CPU half.</summary>
    [Fact]
    public async Task OnlyShortIo_Truncates_AtTheFirstIoRow_AndNamesTheIoHalf()
    {
        var ct = TestContext.Current.CancellationToken;
        var (finops, _, _, ioFrom) = await ReadAsync(statementsFromHoursBack: Hours - 1, ioFromHoursBack: 40, ct);
        using (finops)
        {
            var root = finops.RootElement;
            Assert.True(root.GetProperty("window_truncated").GetBoolean());
            Assert.InRange(Math.Abs((Start(root) - ioFrom).TotalMinutes), 0, 2);
            var note = root.GetProperty("truncation_note").GetString()!;
            Assert.Contains("file_io_stats", note, StringComparison.Ordinal);
            Assert.DoesNotContain("rollup of query_stats", note, StringComparison.Ordinal);
            Assert.Contains("hourly rollup", root.GetProperty("cpu_source").GetString(), StringComparison.Ordinal);
        }
    }

    /// <summary>
    /// #11944: a server added after the legacy rollups were frozen has history only in their successors. The reads answer from the successors, so the
    /// notice probes them (the legacy view holds nothing and would call the window whole) and both source fields name them.
    /// </summary>
    [Fact]
    public async Task AServerHeldOnlyBySuccessorRollups_Truncates_AndNamesTheSuccessors()
    {
        var ct = TestContext.Current.CancellationToken;
        var (finops, _, statementsFrom, _) = await ReadAsync(statementsFromHoursBack: 100, ioFromHoursBack: Hours - 1, ct, RollupFill.SuccessorOnly);
        using (finops)
        {
            var root = finops.RootElement;
            Assert.True(root.GetProperty("window_truncated").GetBoolean());
            Assert.InRange((statementsFrom - Start(root)).TotalMinutes, -1, 60);
            var note = root.GetProperty("truncation_note").GetString()!;
            Assert.Contains("rollup of query_stats", note, StringComparison.Ordinal);
            Assert.DoesNotContain("cover the whole window", note, StringComparison.Ordinal);
            var cpuSource = root.GetProperty("cpu_source").GetString()!;
            Assert.StartsWith($"collect.{TimescaleSupport.QueryStatsDbIntervalHourlyView} (hourly rollup)", cpuSource, StringComparison.Ordinal);
            Assert.Contains($"collect.{TimescaleSupport.QueryStatsIoHourlyView}", root.GetProperty("top_cpu_source").GetString(), StringComparison.Ordinal);
            Assert.DoesNotContain($"collect.{TimescaleSupport.QueryStatsHourlyView}", root.GetProperty("top_cpu_source").GetString(), StringComparison.Ordinal);
        }
    }

    /// <summary>
    /// #11944: the legacy rollups hold the older part and the successors the newer part. The read is a split, so the notice starts where the legacy
    /// view starts (the oldest relation read) and the source names both relations with the hour each is read from.
    /// </summary>
    [Fact]
    public async Task ASplitRead_NamesBothRelations_AndStartsAtTheOlderOne()
    {
        var ct = TestContext.Current.CancellationToken;
        var (finops, _, statementsFrom, _) = await ReadAsync(statementsFromHoursBack: 100, ioFromHoursBack: Hours - 1, ct, RollupFill.Split);
        using (finops)
        {
            var root = finops.RootElement;
            Assert.True(root.GetProperty("window_truncated").GetBoolean());
            Assert.InRange((statementsFrom - Start(root)).TotalMinutes, -1, 60);
            var cpuSource = root.GetProperty("cpu_source").GetString()!;
            Assert.StartsWith($"collect.{TimescaleSupport.QueryStatsDbHourlyView} (hourly rollup) before ", cpuSource, StringComparison.Ordinal);
            Assert.Contains($"collect.{TimescaleSupport.QueryStatsDbIntervalHourlyView} from ", cpuSource, StringComparison.Ordinal);
        }
    }
}
