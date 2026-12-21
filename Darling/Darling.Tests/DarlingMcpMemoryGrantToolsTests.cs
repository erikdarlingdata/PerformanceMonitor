/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Globalization;
using System.Linq;
using System.Reflection;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Pins the memory-grant MCP slice — get_resource_semaphore (Dashboard semaphore/ceiling shape) and
/// get_memory_grants (Lite per-pool shape) over the Postgres store. Ungated: tool surface, the param contracts,
/// the latest-snapshot read SQL pins (v_memory_grant_stats, the ceiling columns, per-pool SUM), and the
/// Gemini-clean advertised schema.
/// </summary>
[Trait("Stage", "Guard")]
public sealed class DarlingMcpMemoryGrantToolsSurfaceAndSqlTests
{
    private static readonly string[] MemoryGrantToolSurface =
    {
        "get_memory_grants",
        "get_memory_pressure_events",
        "get_resource_semaphore",
    };

    private static MethodInfo[] ToolMethods() => typeof(DarlingMcpMemoryGrantTools)
        .GetMethods(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Static | BindingFlags.Instance)
        .Where(m => m.GetCustomAttribute<McpServerToolAttribute>() is not null)
        .ToArray();

    [Fact]
    public void ToolSurface_ExactlyTheThreeMemoryGrantTools()
    {
        var names = ToolMethods()
            .Select(m => m.GetCustomAttribute<McpServerToolAttribute>()!.Name)
            .OrderBy(n => n, StringComparer.Ordinal)
            .ToArray();

        Assert.Equal(MemoryGrantToolSurface, names);
        Assert.NotNull(typeof(DarlingMcpMemoryGrantTools).GetCustomAttribute<McpServerToolTypeAttribute>());
        Assert.All(ToolMethods(), m => Assert.True(m.IsStatic, $"{m.Name} must be static"));
        Assert.All(ToolMethods(), m => Assert.True(m.ReturnType == typeof(Task<string>), $"{m.Name} must return Task<string>"));
    }

    private static (string Name, bool Optional)[] McpParams(string toolName)
    {
        var method = ToolMethods().Single(m => m.GetCustomAttribute<McpServerToolAttribute>()!.Name == toolName);
        return method.GetParameters()
            .Where(p => p.GetCustomAttribute<DescriptionAttribute>() is not null)
            .Select(p => (p.Name!, p.HasDefaultValue))
            .ToArray();
    }

    [Theory]
    [InlineData("get_resource_semaphore")]
    [InlineData("get_memory_grants")]
    [InlineData("get_memory_pressure_events")]
    public void ParamContract_ServerHours_AllOptional(string toolName)
    {
        var p = McpParams(toolName);
        /* #6299: get_memory_grants also takes chart + bucket_minutes, the whole-window series the web's two grant charts draw. */
        var expected = toolName == "get_memory_grants"
            ? new[] { "server_name", "hours_back", "as_of", "chart", "bucket_minutes" }
            : toolName == "get_memory_pressure_events"
                /* #7516: the page cap. */
                ? new[] { "server_name", "hours_back", "limit", "as_of" }
                : new[] { "server_name", "hours_back", "as_of" };
        Assert.Equal(expected, p.Select(x => x.Name).ToArray());
        Assert.All(p, x => Assert.True(x.Optional, $"{toolName}.{x.Name} must be optional"));
    }

    /// <summary>
    /// #3653 A15/A16: <c>get_resource_semaphore</c> returned the same rows in a DIFFERENT order on the two SKUs —
    /// Darling's latest-snapshot and window reads ordered <c>resource_semaphore_id, pool_id</c>, Lite's ordered
    /// <c>pool_id, resource_semaphore_id</c>. Both take the newest snapshot in the window through the same
    /// <c>MAX(collection_time)</c> probe (that part never drifted); the drift was the ORDER BY alone. The parity
    /// pin reads Lite's SQL from source (this project does not reference the desktop app — the arrangement
    /// <see cref="McpPageContractTests"/> uses) and holds both reads on both SKUs to ONE clause, pool first.
    /// </summary>
    [Fact]
    public void TheSameToolName_OrdersTheSemaphoreRowsTheSameWay_OnBothSkus()
    {
        const string latestOrder = "ORDER BY pool_id, resource_semaphore_id";
        const string windowOrder = "ORDER BY a.pool_id, a.resource_semaphore_id";

        /* The drifted spelling, as a FINAL clause only: the peak subquery's DISTINCT ON legitimately leads with
           `resource_semaphore_id, pool_id, waiter_count DESC, ...` on both SKUs (DISTINCT ON must sort by its own
           keys first) and is not the row order the payload carries, so the lookahead excludes a trailing comma. */
        var drifted = new System.Text.RegularExpressions.Regex(@"ORDER BY (?:a\.)?resource_semaphore_id, (?:a\.)?pool_id(?!,)");
        /* The discriminator against literals written for it, so a matcher that quietly stopped matching cannot
           report a clean bill of health. */
        Assert.Matches(drifted, "ORDER BY resource_semaphore_id, pool_id\n");
        Assert.Matches(drifted, "ORDER BY a.resource_semaphore_id, a.pool_id\"");
        Assert.DoesNotMatch(drifted, "ORDER BY resource_semaphore_id, pool_id, waiter_count DESC");

        var darlingLatest = DarlingMemoryGrantReader.ResourceSemaphoreLatestSql;
        var darlingWindow = DarlingMemoryGrantReader.ResourceSemaphoreWindowSql;
        Assert.Contains(latestOrder, darlingLatest, StringComparison.Ordinal);
        Assert.Contains(windowOrder, darlingWindow, StringComparison.Ordinal);
        Assert.DoesNotMatch(drifted, darlingLatest);
        Assert.DoesNotMatch(drifted, darlingWindow);

        var lite = RepoFile.ReadRepoFile("Lite", "Services", "LocalDataService.MemoryGrants.cs");
        /* Positive control first: the two Lite reads this pin speaks for are where it thinks they are. */
        Assert.Contains("GetResourceSemaphoreSnapshotAsync(", lite, StringComparison.Ordinal);
        Assert.Contains("GetResourceSemaphoreWindowAsync(", lite, StringComparison.Ordinal);
        Assert.Contains(latestOrder, lite, StringComparison.Ordinal);
        Assert.Contains(windowOrder, lite, StringComparison.Ordinal);
        Assert.DoesNotMatch(drifted, lite);
    }

    [Fact]
    public void ResourceSemaphoreLatestSql_LatestSnapshot_CarriesCeilingColumns()
    {
        var sql = DarlingMemoryGrantReader.ResourceSemaphoreLatestSql;
        Assert.Contains("FROM v_memory_grant_stats", sql, StringComparison.Ordinal);
        Assert.Contains("MAX(collection_time)", sql, StringComparison.Ordinal);
        Assert.Contains("target_memory_mb", sql, StringComparison.Ordinal);
        Assert.Contains("max_target_memory_mb", sql, StringComparison.Ordinal);
        Assert.Contains("resource_semaphore_id", sql, StringComparison.Ordinal);
        Assert.Contains("timeout_error_count_delta", sql, StringComparison.Ordinal);
        Assert.Contains("forced_grant_count_delta", sql, StringComparison.Ordinal);
        /* #3540 (V128): the Dashboard's sample_interval_seconds is back — the collector stores it now — and
           it rides LAST so every ordinal the reader indexes is unchanged. */
        var interval = sql.IndexOf("sample_interval_seconds", StringComparison.Ordinal);
        Assert.True(interval > sql.IndexOf("forced_grant_count_delta,", StringComparison.Ordinal), "the interval must be selected after the last pre-V128 column");
        /* LastIndexOf: the CTE's MAX(collection_time) probe reads the view first; the select list sits ahead
           of the SECOND FROM. */
        Assert.True(interval < sql.LastIndexOf("FROM v_memory_grant_stats", StringComparison.Ordinal), "the interval must be in the SELECT list");
        Assert.Equal(1, sql.Split("sample_interval_seconds").Length - 1);
    }

    /// <summary>
    /// #3540 (V128): the resource-semaphore row carries the stored interval and reports it the way the file-I/O
    /// row does — <c>IsUnknowable</c> is true ONLY for a stored 0 (the calculator's marker), never for a
    /// pre-V128 NULL, which is "never recorded" rather than "unknowable". The tool then hands the caller a
    /// null interval for both, with <c>interval_known</c> saying so.
    /// </summary>
    [Fact]
    public void ResourceSemaphoreRow_IsUnknowable_OnlyForAStoredZeroInterval()
    {
        static ResourceSemaphoreRow Row(int? interval) => new(
            DateTime.UnixEpoch, 0, 2, 100, 200, 90, 80, 10, 8, 3, 1, 5, 2, 0, 0, interval);

        Assert.True(Row(0).IsUnknowable);
        Assert.False(Row(120).IsUnknowable);
        Assert.False(Row(null).IsUnknowable);
    }

    [Fact]
    public void MemoryGrantsLatestSql_LatestSnapshot_SumsPerPool()
    {
        var sql = DarlingMemoryGrantReader.MemoryGrantsLatestSql;
        Assert.Contains("FROM v_memory_grant_stats", sql, StringComparison.Ordinal);
        Assert.Contains("MAX(collection_time)", sql, StringComparison.Ordinal);
        Assert.Contains("SUM(granted_memory_mb)", sql, StringComparison.Ordinal);
        Assert.Contains("GROUP BY collection_time, pool_id", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void MemoryPressureEventsSql_WindowsOnSampleTime_PostgresDialect()
    {
        var sql = DarlingMemoryGrantReader.MemoryPressureEventsSql;
        Assert.Contains("FROM v_memory_pressure_events", sql, StringComparison.Ordinal);
        Assert.Contains("memory_notification", sql, StringComparison.Ordinal);
        Assert.Contains("memory_indicators_process", sql, StringComparison.Ordinal);
        Assert.Contains("ORDER BY sample_time", sql, StringComparison.Ordinal);
        var lower = sql.ToLowerInvariant();
        Assert.DoesNotContain("getdate", lower);
        Assert.DoesNotContain("isnull(", lower);
        Assert.DoesNotContain("@", sql, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(nameof(DarlingMemoryGrantReader.ResourceSemaphoreLatestSql))]
    [InlineData(nameof(DarlingMemoryGrantReader.MemoryGrantsLatestSql))]
    public void Reads_ArePostgresDialect_NoTsqlIsms(string sqlName)
    {
        var sql = sqlName == nameof(DarlingMemoryGrantReader.ResourceSemaphoreLatestSql)
            ? DarlingMemoryGrantReader.ResourceSemaphoreLatestSql
            : DarlingMemoryGrantReader.MemoryGrantsLatestSql;
        var lower = sql.ToLowerInvariant();
        Assert.DoesNotContain("getdate", lower);
        Assert.DoesNotContain("convert(", lower);
        Assert.DoesNotContain("top (", lower);
        Assert.DoesNotContain("isnull(", lower);
        Assert.DoesNotContain("N'", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("@", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void ReadColumns_ExistInTheGeneratedCollectorTable()
    {
        var mg = PgSchemaGenerator.CreateTable(MemoryGrantsCollector.Instance);
        Assert.Equal("memory_grant_stats", MemoryGrantsCollector.Instance.TargetTable);
        Assert.Contains("target_memory_mb", mg, StringComparison.Ordinal);
        Assert.Contains("max_target_memory_mb", mg, StringComparison.Ordinal);
        Assert.Contains("total_memory_mb", mg, StringComparison.Ordinal);
        Assert.Contains("available_memory_mb", mg, StringComparison.Ordinal);
        Assert.Contains("granted_memory_mb", mg, StringComparison.Ordinal);
        Assert.Contains("used_memory_mb", mg, StringComparison.Ordinal);
        Assert.Contains("resource_semaphore_id", mg, StringComparison.Ordinal);
        Assert.Contains("pool_id", mg, StringComparison.Ordinal);
        Assert.Contains("timeout_error_count_delta", mg, StringComparison.Ordinal);
        Assert.Contains("forced_grant_count_delta", mg, StringComparison.Ordinal);

        Assert.Contains("v_memory_grant_stats", PgSchemaGenerator.AllPassthroughViews);
    }

    private static List<ModelContextProtocol.Protocol.Tool> BuildToolSchemas()
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(NpgsqlDataSource), _ => null!);
        services.AddMcpServer().WithGeminiCompatibleTools<DarlingMcpMemoryGrantTools>();
        using var provider = services.BuildServiceProvider();
        return provider.GetServices<McpServerTool>().Select(t => t.ProtocolTool).ToList();
    }

    [Fact]
    public void AdvertisedSchema_IsGeminiClean_NoRequiredParams()
    {
        var tools = BuildToolSchemas();
        Assert.Equal(3, tools.Count);
        var violations = tools.SelectMany(t => DarlingMcpSchemaAssert.Violations(t.Name, t.InputSchema)).ToList();
        Assert.True(violations.Count == 0, "Gemini-incompatible schema keywords leaked:\n" + string.Join("\n", violations));
        foreach (var t in tools)
            Assert.Empty(DarlingMcpSchemaAssert.RequiredOf(t.InputSchema));
    }
}

/// <summary>
/// Gated (DARLING_TEST_PG) live round-trips for the memory-grant tools. Plants two resource pools at one
/// snapshot, then asserts get_resource_semaphore surfaces the ceiling columns and get_memory_grants surfaces
/// the per-pool detail; an empty store returns the miss.
/// </summary>
[Collection("live-postgres")]
public sealed class DarlingMcpMemoryGrantToolsLivePostgresTests
{
    private const string ServerName = "darling-mcp-grants-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task MemoryGrantTools_ReadPlantedRows_AgainstDevPostgres()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live memory-grant-tools test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var t = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-2);

            /* #3540 (V128): three semaphores at one collection — pool 1 a restart marker (stored interval 0),
               pool 2 measured (120 s), pool 3 a pre-V128 row (NULL). The tool reports the interval only for
               the measured one and says interval_known for exactly that one. */
            foreach (var (semaphore, pool, interval) in new[] { ((short)0, 1, (object)0), ((short)0, 2, 120), ((short)0, 3, DBNull.Value) })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO memory_grant_stats (collection_id, collection_time, server_id, server_name, resource_semaphore_id, pool_id, target_memory_mb, max_target_memory_mb, total_memory_mb, available_memory_mb, granted_memory_mb, used_memory_mb, grantee_count, waiter_count, timeout_error_count, forced_grant_count, timeout_error_count_delta, forced_grant_count_delta, sample_interval_seconds)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19)",
                    CollectionIdGenerator.Next(), t, ServerId, ServerName, semaphore, pool, 8000m, 12000m, 8000m, 6000m, 2000m, 1500m, 3, 1, 4L, 2L, 1L, 0L, interval);
            }

            var semaphoreJson = await DarlingMcpMemoryGrantTools.GetResourceSemaphore(postgres, ServerName);
            DarlingMcpTestData.AssertEnvelope(semaphoreJson, ServerName, "grants");
            Assert.Contains("max_target_memory_mb", semaphoreJson, StringComparison.Ordinal);

            using (var doc = JsonDocument.Parse(semaphoreJson))
            {
                var byPool = doc.RootElement.GetProperty("grants").EnumerateArray()
                    .ToDictionary(g => g.GetProperty("pool_id").GetInt32());
                Assert.Equal(3, byPool.Count);

                Assert.Equal(JsonValueKind.Null, byPool[1].GetProperty("sample_interval_seconds").ValueKind);
                Assert.False(byPool[1].GetProperty("interval_known").GetBoolean());

                Assert.Equal(120, byPool[2].GetProperty("sample_interval_seconds").GetInt32());
                Assert.True(byPool[2].GetProperty("interval_known").GetBoolean());

                Assert.Equal(JsonValueKind.Null, byPool[3].GetProperty("sample_interval_seconds").ValueKind);
                Assert.False(byPool[3].GetProperty("interval_known").GetBoolean());

                /* #3653 item 17: interval_seconds is sample_interval_seconds under the name get_latch_stats and
                   get_spinlock_stats use, including null for the same restart-marker and pre-column rows. */
                Assert.Equal(JsonValueKind.Null, byPool[1].GetProperty("interval_seconds").ValueKind);
                Assert.Equal(byPool[2].GetProperty("sample_interval_seconds").GetInt32(), byPool[2].GetProperty("interval_seconds").GetInt32());
                Assert.Equal(JsonValueKind.Null, byPool[3].GetProperty("interval_seconds").ValueKind);
            }

            var grantsJson = await DarlingMcpMemoryGrantTools.GetMemoryGrants(postgres, ServerName);
            DarlingMcpTestData.AssertEnvelope(grantsJson, ServerName, "grants");
            Assert.Contains("granted_memory_mb", grantsJson, StringComparison.Ordinal);

            /* Memory pressure events — a severe RESOURCE_MEMPHYSICAL_LOW sample surfaces. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO memory_pressure_events (collection_id, collection_time, server_id, server_name, sample_time, memory_notification, memory_indicators_process, memory_indicators_system)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
                CollectionIdGenerator.Next(), t, ServerId, ServerName, t, "RESOURCE_MEMPHYSICAL_LOW", 3, 1);

            var pressureJson = await DarlingMcpMemoryGrantTools.GetMemoryPressureEvents(postgres, ServerName);
            DarlingMcpTestData.AssertEnvelope(pressureJson, ServerName, "events");
            Assert.Contains("RESOURCE_MEMPHYSICAL_LOW", pressureJson, StringComparison.Ordinal);

            await DeleteRowsAsync(connection, ct, keepServer: true);
            Assert.Equal("unavailable", DarlingMcpTestData.StatusOf(await DarlingMcpMemoryGrantTools.GetResourceSemaphore(postgres, ServerName)));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #6129: window[] shaped like a real instance. Pool 1's workspace shrank until almost nothing was available
    /// while every snapshot sampled zero granted and zero waiters (grants too short to land on a snapshot); pool 2
    /// caught a grant and waiters at an older snapshot. A zero peak has no moment (null *_at), a real peak keeps its
    /// own snapshot's time, and both tools say the peaks are sampled.
    /// </summary>
    [Fact]
    public async Task WindowPeaks_ZeroHasNoTime_RealPeakKeepsItsOwn_AndTheAnswerSaysItIsSampled()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live memory-grant-tools test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var t0 = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-30);
            var t1 = t0.AddMinutes(10);
            var t2 = t0.AddMinutes(20);

            foreach (var (t, pool, available, granted, waiters) in new[]
            {
                (t0, 1, 157m, 0m, 0), (t1, 1, 40m, 0m, 0), (t2, 1, 6.45m, 0m, 0),
                (t0, 2, 500m, 0m, 0), (t1, 2, 200m, 300m, 4), (t2, 2, 500m, 0m, 0),
            })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO memory_grant_stats (collection_id, collection_time, server_id, server_name, resource_semaphore_id, pool_id, available_memory_mb, granted_memory_mb, waiter_count)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
                    CollectionIdGenerator.Next(), t, ServerId, ServerName, (short)0, pool, available, granted, waiters);
            }

            foreach (var json in new[]
            {
                await DarlingMcpMemoryGrantTools.GetMemoryGrants(postgres, ServerName),
                await DarlingMcpMemoryGrantTools.GetResourceSemaphore(postgres, ServerName, hours_back: 1),
            })
            {
                using var doc = JsonDocument.Parse(json);
                var window = doc.RootElement.GetProperty("window").EnumerateArray().ToDictionary(w => w.GetProperty("pool_id").GetInt32());

                var quiet = window[1];
                Assert.Equal(0, quiet.GetProperty("peak_waiter_count").GetInt64());
                Assert.Equal(JsonValueKind.Null, quiet.GetProperty("peak_waiters_at").ValueKind);
                Assert.Equal(0.0, quiet.GetProperty("peak_granted_memory_mb").GetDouble());
                Assert.Equal(JsonValueKind.Null, quiet.GetProperty("peak_granted_at").ValueKind);
                Assert.Equal(6.45, quiet.GetProperty("min_available_memory_mb").GetDouble(), 2);

                var busy = window[2];
                Assert.Equal(4, busy.GetProperty("peak_waiter_count").GetInt64());
                Assert.Equal(300.0, busy.GetProperty("peak_granted_memory_mb").GetDouble());
                var peakAt = DateTime.Parse(busy.GetProperty("peak_granted_at").GetString()!, null, System.Globalization.DateTimeStyles.RoundtripKind);
                Assert.True(Math.Abs((peakAt - t1).TotalSeconds) < 2, "the peak keeps its own snapshot's time, not the newest snapshot's");
                Assert.NotEqual(JsonValueKind.Null, busy.GetProperty("peak_waiters_at").ValueKind);

                Assert.Contains("sampled", doc.RootElement.GetProperty("window_note").GetString(), StringComparison.Ordinal);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, System.Threading.CancellationToken ct, bool keepServer = false)
    {
        var sql = $"DELETE FROM memory_grant_stats WHERE server_id = {ServerId};"
            + $" DELETE FROM memory_pressure_events WHERE server_id = {ServerId};";
        if (!keepServer) sql += $" DELETE FROM servers WHERE server_id = {ServerId};";
        using var cleanup = new NpgsqlCommand(sql, connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }

    /* #4966: the window-floor notice on get_memory_pressure_events. Rows are windowed on sample_time, which can sit well before
       the collection that stored it (a ring-buffer read hands back history), so the probe takes the earlier of the server's
       coverage and its first event in the window. */
    private const string WindowCollector = "memory_pressure_events";

    private static string WindowName(string window) => "memory-pressure-window-" + window;

    private static Task<string> CallWindowAsync(NpgsqlDataSource ds, string window, int hours, DateTime end) =>
        DarlingMcpMemoryGrantTools.GetMemoryPressureEvents(ds, WindowName(window), hours, as_of: WebDataStartNote.FormatWindowEnd(end));

    private static Task RunWindowAsync(string window, Func<NpgsqlConnection, NpgsqlDataSource, DateTime, Task> body) =>
        WindowFloorLiveHarness.RunAsync(ConnectionString, [WindowCollector], [WindowName(window)], ["memory_pressure_events"], body);

    private static Task SeedWindowAsync(NpgsqlConnection c, string window, DateTime created, DateTime? runsFrom, int step, DateTime end) =>
        WindowFloorLiveHarness.SeedServerAsync(c, WindowName(window), created, WindowCollector, runsFrom, step, end, ["memory_pressure_events"], TestContext.Current.CancellationToken);

    /// <summary>An event sampled at <paramref name="sampleTime"/> and stored by a collection at <paramref name="collectedAt"/>.</summary>
    private static Task SeedEventAsync(NpgsqlConnection c, string window, DateTime sampleTime, DateTime collectedAt) =>
        DarlingMcpTestData.ExecAsync(c, TestContext.Current.CancellationToken,
            @"INSERT INTO memory_pressure_events (collection_id, collection_time, server_id, server_name, sample_time, memory_notification, memory_indicators_process, memory_indicators_system)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(collectedAt), ServerIdHelper.GetDeterministicHashCode(WindowName(window)), WindowName(window),
            DarlingMcpTestData.Naive(sampleTime), "RESOURCE_MEMPHYSICAL_LOW", 3, 1);

    /* #7516: a server under memory pressure writes thousands of samples a day, so the tool pages them. 205 samples, one a minute, ending
       one minute before the window's end: g = 1 is the newest. Even g is a LOW notification, odd g is STEADY. Every fifth sample has the
       process indicator at 3 and every seventh has the system indicator at 2, so those are the samples at 2 or more (the chart's bar). */
    private const int PagedSamples = 205;

    /* #11243: the paging test reads 105 samples at a page of 100, which fit the response budget. The web read keeps the 205 and no budget. */
    private const int PageSamples = 105;
    private const int PageLimit = 100;

    private static Task SeedPagedEventsAsync(NpgsqlConnection c, string window, DateTime end, int samples = PagedSamples) =>
        DarlingMcpTestData.ExecAsync(c, TestContext.Current.CancellationToken,
            @"INSERT INTO memory_pressure_events (collection_id, collection_time, server_id, server_name, sample_time, memory_notification, memory_indicators_process, memory_indicators_system)
SELECT $1::bigint + g, $2::timestamp, $3::int, $4::text, $5::timestamp - (g * interval '1 minute'),
       CASE WHEN g % 2 = 0 THEN 'RESOURCE_MEMPHYSICAL_LOW' ELSE 'RESOURCE_MEM_STEADY' END,
       CASE WHEN g % 5 = 0 THEN 3 ELSE 0 END,
       CASE WHEN g % 7 = 0 THEN 2 ELSE 1 END
FROM generate_series(1, " + samples + ") g",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(end), ServerIdHelper.GetDeterministicHashCode(WindowName(window)), WindowName(window),
            DarlingMcpTestData.Naive(end));

    private static int PagedMediumOrWorse(Func<int, bool> include, int samples = PagedSamples) =>
        Enumerable.Range(1, samples).Count(g => include(g) && (g % 5 == 0 || g % 7 == 0));

    [Fact]
    public async Task AWindowOverTheLimit_ReturnsTheNewestRows_TheTrueTotal_AndTheTrueCounts_AgainstDevPostgres() =>
        await RunWindowAsync("paged", async (c, ds, end) =>
        {
            await SeedWindowAsync(c, "paged", end.AddDays(-2), end.AddDays(-2), 30, end);
            await SeedPagedEventsAsync(c, "paged", end, PageSamples);
            var asOf = WebDataStartNote.FormatWindowEnd(end);

            /* A page of the newest 100, oldest first, and the summary names the 5 left out. The tool's default of 200 of these rows is wider than
               the 32,768-byte response budget (#11243, DarlingEventListResponseBudgetLiveTests), so the paging is read at a page that fits. */
            var root = WindowFloorLiveHarness.Parse(await DarlingMcpMemoryGrantTools.GetMemoryPressureEvents(ds, WindowName("paged"), 24, PageLimit, asOf));
            var events = root.GetProperty("events").EnumerateArray().ToList();
            Assert.Equal(PageLimit, events.Count);
            Assert.Equal(PageLimit, root.GetProperty("limit").GetInt32());
            Assert.True(root.GetProperty("truncated").GetBoolean());
            Assert.Equal(PageLimit, root.GetProperty("events_returned").GetInt32());
            Assert.Contains("newest 100 of 105", root.GetProperty("limit_note").GetString(), StringComparison.Ordinal);
            var times = events.Select(e => DateTime.Parse(e.GetProperty("sample_time").GetString()!, null, System.Globalization.DateTimeStyles.RoundtripKind)).ToList();
            Assert.Equal(times.OrderBy(t => t).ToList(), times);
            Assert.Equal(end.AddMinutes(-PageLimit), times[0]);
            Assert.Equal(end.AddMinutes(-1), times[^1]);
            Assert.Equal(McpHelpers.FormatEffectiveStart(times[0]), root.GetProperty("oldest_returned_at").GetString());
            Assert.Equal(McpHelpers.FormatEffectiveStart(times[^1]), root.GetProperty("newest_returned_at").GetString());

            var summary = root.GetProperty("summary");
            Assert.Equal(PageSamples, summary.GetProperty("total_events").GetInt64());
            Assert.Equal(PagedMediumOrWorse(_ => true, PageSamples), summary.GetProperty("medium_or_worse_events").GetInt64());
            var byNotification = summary.GetProperty("by_notification").EnumerateArray().ToDictionary(n => n.GetProperty("memory_notification").GetString()!);
            Assert.Equal(Enumerable.Range(1, PageSamples).Count(g => g % 2 == 0), byNotification["RESOURCE_MEMPHYSICAL_LOW"].GetProperty("events").GetInt64());
            Assert.Equal(Enumerable.Range(1, PageSamples).Count(g => g % 2 != 0), byNotification["RESOURCE_MEM_STEADY"].GetProperty("events").GetInt64());
            Assert.Equal(PagedMediumOrWorse(g => g % 2 == 0, PageSamples), byNotification["RESOURCE_MEMPHYSICAL_LOW"].GetProperty("medium_or_worse_events").GetInt64());
            Assert.Equal(PagedMediumOrWorse(g => g % 2 != 0, PageSamples), byNotification["RESOURCE_MEM_STEADY"].GetProperty("medium_or_worse_events").GetInt64());

            /* A smaller limit cuts the page and nothing else. */
            var small = WindowFloorLiveHarness.Parse(await DarlingMcpMemoryGrantTools.GetMemoryPressureEvents(ds, WindowName("paged"), 24, 3, asOf));
            Assert.Equal(3, small.GetProperty("events").GetArrayLength());
            Assert.True(small.GetProperty("truncated").GetBoolean());
            Assert.Equal(PageSamples, small.GetProperty("summary").GetProperty("total_events").GetInt64());
            Assert.StartsWith(end.AddMinutes(-1).ToString("yyyy-MM-ddTHH:mm:ss"), small.GetProperty("events")[2].GetProperty("sample_time").GetString(), StringComparison.Ordinal);

            /* A window under the limit is unchanged apart from the summary: every row, not truncated, no note. */
            var all = WindowFloorLiveHarness.Parse(await DarlingMcpMemoryGrantTools.GetMemoryPressureEvents(ds, WindowName("paged"), 24, 1000, asOf));
            Assert.Equal(PageSamples, all.GetProperty("events").GetArrayLength());
            Assert.False(all.GetProperty("truncated").GetBoolean());
            Assert.Equal(JsonValueKind.Null, all.GetProperty("limit_note").ValueKind);
            Assert.Equal(PageSamples, all.GetProperty("summary").GetProperty("total_events").GetInt64());

            /* A limit equal to the row count still answers every row: the boundary is not truncated. */
            var exact = WindowFloorLiveHarness.Parse(await DarlingMcpMemoryGrantTools.GetMemoryPressureEvents(ds, WindowName("paged"), 24, PageSamples, asOf));
            Assert.Equal(PageSamples, exact.GetProperty("events").GetArrayLength());
            Assert.False(exact.GetProperty("truncated").GetBoolean());
            Assert.Equal(JsonValueKind.Null, exact.GetProperty("limit_note").ValueKind);

            /* A limit outside 1-1000 is refused by name. */
            Assert.Contains("limit", await DarlingMcpMemoryGrantTools.GetMemoryPressureEvents(ds, WindowName("paged"), 24, 0), StringComparison.Ordinal);
            Assert.Contains("exceeds maximum", await DarlingMcpMemoryGrantTools.GetMemoryPressureEvents(ds, WindowName("paged"), 24, 1001), StringComparison.Ordinal);
        });

    /// <summary>#12519: a window one row over the limit names the one older event left out, its verb and noun agreeing with that count.</summary>
    [Fact]
    public async Task AWindowOneOverTheLimit_SaysTheOneOlderEventWasLeftOut_AgainstDevPostgres() =>
        await RunWindowAsync("rowcap", async (c, ds, end) =>
        {
            await SeedWindowAsync(c, "rowcap", end.AddDays(-2), end.AddDays(-2), 30, end);
            await SeedPagedEventsAsync(c, "rowcap", end, 4);
            var asOf = WebDataStartNote.FormatWindowEnd(end);

            foreach (var limit in new[] { 3, 2 })
            {
                var root = WindowFloorLiveHarness.Parse(await DarlingMcpMemoryGrantTools.GetMemoryPressureEvents(ds, WindowName("rowcap"), 24, limit, asOf));
                Assert.True(root.GetProperty("truncated").GetBoolean());
                var expected = root.GetProperty("summary").GetProperty("total_events").GetInt64() - root.GetProperty("events_returned").GetInt64();
                Assert.Equal(4 - limit, expected);

                var note = root.GetProperty("limit_note").GetString()!;
                var m = Regex.Match(note, @"(?<n>[\d,]+) older (?<noun>events?) (?<verb>was|were) left out");
                Assert.True(m.Success, note);
                var leftOut = long.Parse(m.Groups["n"].Value, NumberStyles.AllowThousands, CultureInfo.InvariantCulture);
                Assert.Equal(expected, leftOut);
                Assert.Equal(leftOut == 1 ? "event" : "events", m.Groups["noun"].Value);
                Assert.Equal(leftOut == 1 ? "was" : "were", m.Groups["verb"].Value);
            }
        });

    [Fact]
    public async Task TheWebRead_ReturnsEveryRowItsChartCounts_NotTheToolsDefaultPage_AgainstDevPostgres() =>
        await RunWindowAsync("webpaged", async (c, ds, end) =>
        {
            await SeedWindowAsync(c, "webpaged", end.AddDays(-2), end.AddDays(-2), 30, end);
            await SeedPagedEventsAsync(c, "webpaged", end);

            var context = new DefaultHttpContext();
            context.Request.QueryString = new QueryString("?server=" + Uri.EscapeDataString(WindowName("webpaged")) + "&hours=24&as_of=" + Uri.EscapeDataString(WebDataStartNote.FormatWindowEnd(end)));
            var root = WindowFloorLiveHarness.Parse(await DarlingWebEndpoints.BuildReadDispatch()["get_memory_pressure_events"](context, ds, null!));

            Assert.Equal(PagedSamples, root.GetProperty("events").GetArrayLength());
            Assert.False(root.GetProperty("truncated").GetBoolean());
            Assert.Equal(PagedSamples, root.GetProperty("summary").GetProperty("total_events").GetInt64());
            /* The chart's own count: samples with either indicator at 2 or more, which an unpaged read reproduces row for row. */
            Assert.Equal(PagedMediumOrWorse(_ => true),
                root.GetProperty("events").EnumerateArray().Count(e => e.GetProperty("memory_indicators_process").GetInt32() >= 2 || e.GetProperty("memory_indicators_system").GetInt32() >= 2));
        });

    [Fact]
    public async Task ARowsAnswer_ForAServerAddedTwoDaysAgo_NamesWhereCoverageStarts_AgainstDevPostgres() =>
        await RunWindowAsync("added", async (c, ds, end) =>
        {
            var added = end.AddDays(-2);
            await SeedWindowAsync(c, "added", added, added, 30, end);
            await SeedEventAsync(c, "added", end.AddHours(-3), end.AddHours(-3));

            var root = WindowFloorLiveHarness.Parse(await CallWindowAsync(ds, "added", 168, end));

            Assert.True(root.GetProperty("window_truncated").GetBoolean());
            Assert.Equal(McpHelpers.FormatEffectiveStart(added), root.GetProperty("effective_start").GetString());
            Assert.Equal(DarlingMcpWindowNotice.Build(added, end.AddHours(-168), "memory_pressure_events").TruncationNote, root.GetProperty("truncation_note").GetString());

            var names = root.EnumerateObject().Select(p => p.Name).ToList();
            Assert.Equal(["effective_start", "window_truncated", "truncation_note"], names.Skip(names.IndexOf("hours_back") + 1).Take(3));
            Assert.True(names.IndexOf("truncation_note") < names.IndexOf("events"));
        });

    [Fact]
    public async Task ARowsAnswer_WhoseFirstEventComesLate_IsCovered_AgainstDevPostgres() =>
        await RunWindowAsync("quiet", async (c, ds, end) =>
        {
            await SeedWindowAsync(c, "quiet", end.AddDays(-30), end.AddDays(-8), 60, end);
            await SeedEventAsync(c, "quiet", end.AddDays(-5), end.AddDays(-5));

            var root = WindowFloorLiveHarness.Parse(await CallWindowAsync(ds, "quiet", 168, end));

            Assert.False(root.GetProperty("window_truncated").GetBoolean());
            Assert.Equal(System.Text.Json.JsonValueKind.Null, root.GetProperty("truncation_note").ValueKind);
        });

    [Fact]
    public async Task AnEventOlderThanTheFirstCollection_GivesNoNotice_WhereTheSameWindowWithoutItDoes_AgainstDevPostgres() =>
        await RunWindowAsync("early", async (c, ds, end) =>
        {
            /* Collection began ten hours ago; a twelve-hour window. Its one event was SAMPLED eleven and a half hours ago (ring-buffer
               history) and stored by a collection at the end of the window, so sample_time and collection_time differ. */
            await SeedWindowAsync(c, "early", end.AddHours(-10), end.AddHours(-10), 30, end);
            await SeedEventAsync(c, "early", end.AddHours(-1), end.AddMinutes(-30));

            var without = WindowFloorLiveHarness.Parse(await CallWindowAsync(ds, "early", 12, end));
            Assert.True(without.GetProperty("window_truncated").GetBoolean());
            Assert.Equal(McpHelpers.FormatEffectiveStart(end.AddHours(-10)), without.GetProperty("effective_start").GetString());

            await SeedEventAsync(c, "early", end.AddHours(-11).AddMinutes(-30), end.AddMinutes(-30));

            var with = WindowFloorLiveHarness.Parse(await CallWindowAsync(ds, "early", 12, end));
            Assert.False(with.GetProperty("window_truncated").GetBoolean());
            Assert.Equal(System.Text.Json.JsonValueKind.Null, with.GetProperty("truncation_note").ValueKind);
        });

    [Fact]
    public async Task AnEmptyAnswer_PastCoverage_CarriesHints_AgainstDevPostgres() =>
        await RunWindowAsync("empty", async (c, ds, end) =>
        {
            await SeedWindowAsync(c, "empty", end.AddDays(-30), null, 30, end);

            var root = WindowFloorLiveHarness.Parse(await CallWindowAsync(ds, "empty", 1, end));

            Assert.Equal("empty", root.GetProperty("status").GetString());
            var hints = root.GetProperty("hints");
            Assert.True(hints.GetProperty("window_truncated").GetBoolean());
            Assert.Equal(System.Text.Json.JsonValueKind.Null, hints.GetProperty("effective_start").ValueKind);
            Assert.Contains("no collection of memory_pressure_events", hints.GetProperty("truncation_note").GetString(), StringComparison.Ordinal);
        });

    [Fact]
    public async Task AShortWindow_WithRows_StartsNoProbe_AgainstDevPostgres() =>
        await RunWindowAsync("short", async (c, ds, end) =>
        {
            await SeedWindowAsync(c, "short", end.AddDays(-30), end.AddDays(-2), 30, end);
            await SeedEventAsync(c, "short", end.AddMinutes(-20), end.AddMinutes(-20));
            var calls = 0;
            DarlingMcpWindowNotice.TestOnlyProbe = () => { calls++; return Task.FromResult<DateTime?>(null); };

            var root = WindowFloorLiveHarness.Parse(await CallWindowAsync(ds, "short", 1, end));

            Assert.Equal(0, calls);
            Assert.False(root.GetProperty("window_truncated").GetBoolean());
            Assert.Equal(1, root.GetProperty("events").GetArrayLength());
        });

    [Fact]
    public async Task AFailedProbe_CostsTheNotice_NeverTheRows_AgainstDevPostgres() =>
        await RunWindowAsync("probefail", async (c, ds, end) =>
        {
            await SeedWindowAsync(c, "probefail", end.AddDays(-2), end.AddDays(-2), 30, end);
            await SeedEventAsync(c, "probefail", end.AddHours(-3), end.AddHours(-3));
            DarlingMcpWindowNotice.TestOnlyProbe = () => throw new TimeoutException("the probe's deadline passed");

            var root = WindowFloorLiveHarness.Parse(await CallWindowAsync(ds, "probefail", 168, end));
            Assert.False(root.TryGetProperty("status", out _));
            Assert.Equal(1, root.GetProperty("events").GetArrayLength());
            Assert.False(root.TryGetProperty("effective_start", out _));
            Assert.False(root.TryGetProperty("window_truncated", out _));
            Assert.False(root.TryGetProperty("truncation_note", out _));

            var empty = WindowFloorLiveHarness.Parse(await CallWindowAsync(ds, "probefail", 1, end.AddDays(-9)));
            Assert.Equal("empty", empty.GetProperty("status").GetString());
            Assert.False(empty.TryGetProperty("hints", out _));
        });
}
