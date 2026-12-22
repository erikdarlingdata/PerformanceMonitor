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
using System.Linq;
using System.Reflection;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;
using static Darling.Tests.RepoFile;
using Shape = PerformanceMonitor.Common.LatestSnapshotShape;

namespace Darling.Tests;

/// <summary>
/// #3541 A10 — <b>latest is a time.</b> A latest-snapshot MCP read (<c>WHERE collection_time = MAX(...)</c>,
/// <c>ORDER BY collection_time DESC LIMIT 1</c>) answers with the newest row a store holds, and until this lane
/// most of them answered with nothing that said WHEN that row was collected: a memory-clerk list, a file-I/O
/// table, a perfmon page, the whole configuration family (captured ON CONNECT, so a "current" setting could be
/// weeks old) — an agent that cannot see the code read every one of them as "now". Two of them accepted
/// <c>hours_back</c> and read only the newest row in it, so a grant storm three hours ago was invisible while
/// the parameter read as a window; one CRITICAL-verdict tool took <c>server_name</c> alone on one SKU and
/// <c>(server_name, hours_back, as_of)</c> on the other; and get_server_summary published ONE clock (the newest
/// collection of ANY collector) beside two figures it did not stamp.
///
/// <para>Every latest read publishes <c>captured_at</c>, the snapshot's own stamp. That is proven by calling the
/// tools: <see cref="McpLatestSnapshotStampLivePostgresTests"/> executes the Darling ones against live Postgres and
/// <c>Lite.Tests/McpLatestSnapshotStampTests</c> executes the Lite ones against a real DuckDB.</para>
/// </summary>
public sealed class McpLatestSnapshotStampTests
{
    /* ───────────────────────── the declaration ───────────────────────── */

    /// <summary>
    /// Every latest-snapshot tool, read off the tools themselves (#5950): a tool declares it reads the latest
    /// snapshot, and in which of the three shapes, with <see cref="ReadsLatestSnapshotAttribute"/> on its method.
    /// This used to be a test-side roster of rows, so every new latest read edited the test; now the declaration
    /// lives with the tool and the census follows it. The Lite file is found by the tool's name, because Lite
    /// hosts the same tool names in differently-named files; a Darling tool with no Lite twin has an empty
    /// <c>LiteFile</c> (<c>get_pg_logging_audit</c> and <c>get_pg_server_config</c>: Lite has no PostgreSQL
    /// target).
    /// </summary>
    public static IReadOnlyList<(Type Tools, string ToolName, string LiteFile, Shape Shape)> LatestTools { get; } = DiscoverLatestTools();

    private static (Type Tools, string ToolName, string LiteFile, Shape Shape)[] DiscoverLatestTools()
    {
        var found = new List<(Type, string, string, Shape)>();
        foreach (var type in typeof(DarlingMcpDataTools).Assembly.GetTypes().OrderBy(t => t.FullName, StringComparer.Ordinal))
        {
            foreach (var method in type.GetMethods(BindingFlags.Public | BindingFlags.Static))
            {
                var declared = method.GetCustomAttribute<ReadsLatestSnapshotAttribute>();
                var tool = method.GetCustomAttribute<McpServerToolAttribute>();
                if (declared is null || tool?.Name is null)
                {
                    continue;
                }

                found.Add((type, tool.Name, LiteFileOf(tool.Name), declared.Shape));
            }
        }

        return [.. found];
    }

    /// <summary>The repo-relative Lite file that hosts a tool name, or empty when Lite has no such tool.</summary>
    private static string LiteFileOf(string toolName)
    {
        var marker = $"[McpServerTool(Name = \"{toolName}\")";
        foreach (var file in System.IO.Directory.EnumerateFiles(RepoFile.PathTo("Lite/Mcp"), "*.cs").Order(StringComparer.Ordinal))
        {
            if (System.IO.File.ReadAllText(file).Contains(marker, StringComparison.Ordinal))
            {
                return "Lite/Mcp/" + System.IO.Path.GetFileName(file);
            }
        }

        return "";
    }

    /* ───────────────────────── the discriminators ───────────────────────── */

    /// <summary>The stamp, as a payload key.</summary>
    private static readonly Regex CapturedAtKey = new(@"\bcaptured_at\s*=", RegexOptions.Compiled);

    /* ───────────────────────── the sweep: no stamp without a declaration ───────────────────────── */

    /// <summary>
    /// A tool body's call into a latest-snapshot reader. The readers name themselves: <c>GetLatest*Async</c>,
    /// <c>*LatestAsync</c>, <c>*SnapshotAsync</c>, the plan-cache / scheduler pair, the server summary, and the
    /// object-stats trio (<c>GetIndexUsageAsync</c> / <c>GetIndexLockingAsync</c> / <c>GetObjectSizeGrowthAsync</c>,
    /// each keyed on a correlated <c>MAX(collection_time)</c>), and since #3653 the <c>GetCurrent*Async</c>
    /// family (<c>DarlingPgServerConfigReader.GetCurrentConfigAsync</c>, anchored on <c>MAX(collection_time)</c>
    /// for the server) — a "current" read IS a latest read, and the name had kept it out of the sweep.
    /// </summary>
    private static readonly Regex LatestReaderCall = new(
        @"\.(GetLatest\w+Async|Get\w+LatestAsync|Get\w+SnapshotAsync|GetCurrent\w+Async|GetPlanCacheBloatAsync|GetCpuSchedulerPressureAsync|GetServerSummaryAsync|GetIndexUsageAsync|GetIndexLockingAsync|GetObjectSizeGrowthAsync|GetObjectIndexDetailAsync|GetIndexAnalysisWithSnapshotTimesAsync|GetRunningJobsAsync)\(",
        RegexOptions.Compiled);

    /* ───────────────────────── the readers ───────────────────────── */

    /// <summary>Every stamped Darling read carries its stamp column ON THE ROW STATEMENT — never a second
    /// <c>MAX()</c> read that could stamp the next capture.</summary>
    [Theory]
    [InlineData(nameof(DarlingDataReader.LatestMemoryClerksSql), "collection_time")]
    [InlineData(nameof(DarlingDataReader.LatestFileIoStatsSql), "collection_time")]
    [InlineData(nameof(DarlingDataReader.LatestPerfmonStatsSql), "collection_time")]
    [InlineData(nameof(DarlingCurrentConfigReader.ServerConfigSql), "capture_time")]
    [InlineData(nameof(DarlingCurrentConfigReader.DatabaseConfigSql), "capture_time")]
    [InlineData(nameof(DarlingCurrentConfigReader.TraceFlagsSql), "capture_time")]
    [InlineData(nameof(DarlingConfigHistoryReader.DatabaseScopedConfigSql), "capture_time")]
    [InlineData(nameof(DarlingConfigHistoryReader.QueryStoreHealthSql), "capture_time")]
    [InlineData(nameof(DarlingPgLoggingAuditReader.NewestSnapshotSql), "collection_time")]
    [InlineData(nameof(DarlingPgServerConfigReader.CurrentConfigSql), "collection_time")]
    /* #3653: the four reads behind the retired StampedUnderCollectionTime allowance, now roster rows. */
    [InlineData(nameof(DarlingObjectStatsReader.DatabaseSizeLatestSql), "collection_time")]
    [InlineData(nameof(DarlingJobReader.RunningJobsSql), "collection_time")]
    [InlineData(nameof(DarlingDataReader.LatestServerPropertiesSql), "collection_time")]
    [InlineData(nameof(DarlingSessionReader.LatestSessionStatsSql), "collection_time")]
    /* #3880: the object-locking read, stamped by Erik's ruling rather than rostered as unstamped debt. It is
       held to the SAME rule as every other stamped read, and the rule is the whole reason the stamp is worth
       having here: the anchor column rides the row statement, so the instant published is the instant the
       returned rows came from, never a fresher capture a second MAX() read happened to see. */
    [InlineData(nameof(DarlingObjectStatsReader.IndexLockingSql), "collection_time")]
    /* #5070: the Storage Growth index drill, stamped the same way. */
    [InlineData(nameof(DarlingFinOpsStorageGrowthReader.ObjectIndexDetailSql), "collection_time")]
    public void EveryStampedRead_SelectsItsStampColumn_OnTheRowStatement(string sqlName, string column)
    {
        var sql = ReaderSql(sqlName);
        /* The MAIN statement's select list: from its SELECT to its FROM, both at column zero once the raw
           string is dedented. `RunningJobsSql` opens with a CTE whose own FROM is indented, and a slice to
           the first FROM anywhere would stop inside the CTE and read the row statement's stamp as missing. */
        var from = sql.IndexOf("\nFROM ", StringComparison.Ordinal);
        Assert.True(from > 0, $"{sqlName}: no column-zero FROM — the main statement's shape has changed; re-anchor this pin");
        var select = sql.LastIndexOf("\nSELECT", from, StringComparison.Ordinal);
        Assert.Contains(column, sql[(select < 0 ? 0 : select)..from], StringComparison.Ordinal);
    }

    /// <summary>The scheduler read is bounded the way Lite's is — the newest row IN THE WINDOW, so a week-old
    /// snapshot from a dead collector is <c>unavailable</c> rather than served as current.</summary>
    [Fact]
    public void CpuSchedulerRead_IsBoundedByTheWindow()
    {
        var sql = DarlingPlanCacheSchedulerReader.CpuSchedulerPressureSql;
        Assert.Contains("collection_time <= $3", sql, StringComparison.Ordinal);
        /* #5710: the newest collection_time in the window is found first and ALL of its rows are combined into one. */
        Assert.Contains("MAX(collection_time)", sql, StringComparison.Ordinal);
        Assert.Contains("GROUP BY server_id, collection_time", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("LIMIT 1", sql, StringComparison.Ordinal);
    }

    /// <summary>The web catalogue advertises the two knobs the aligned scheduler tool now takes, and the
    /// dispatch forwards them (<see cref="AsOfWindowAnchorTests"/> holds the general rule; this names the tool).</summary>
    [Fact]
    public void CpuSchedulerPressure_AdvertisesAndForwardsItsWindow_OnTheWebSurface()
    {
        var descriptor = DarlingWebEndpoints.CatalogDescriptors["get_cpu_scheduler_pressure"];
        Assert.Contains("hours", descriptor.Params.Select(p => p.Name));
        Assert.Contains("as_of", descriptor.Params.Select(p => p.Name));

        var source = Strip(ReadRepoFileLf("Darling", "PerformanceMonitor.Darling.Service", "DarlingWebEndpoints.cs"));
        Assert.Matches(@"\[""get_cpu_scheduler_pressure""\] = \(c, pg, an\) => DarlingMcpPlanCacheSchedulerTools\.GetCpuSchedulerPressure\(pg, Server\(c\), Hours\(c, 24\), as_of: AsOf\(c\), cancellationToken: c\.RequestAborted\)", source);
    }

    /* ───────────────────────── the pure pieces, executed ───────────────────────── */

    [Fact]
    public void LatestSnapshot_RefusesRowsWithoutAStamp_AndIsEmptyWithoutRows()
    {
        Assert.Throws<ArgumentException>(() => new LatestSnapshot<int>(null, new List<int> { 1 }));

        var empty = LatestSnapshot<int>.Empty;
        Assert.True(empty.IsEmpty);
        Assert.Null(empty.CapturedAt);
        Assert.Equal(0, empty.Count);

        var stamped = new LatestSnapshot<int>(new DateTime(2026, 9, 18, 12, 0, 0), new List<int> { 1, 2 });
        Assert.False(stamped.IsEmpty);
        Assert.Equal(2, stamped.Count);
    }

    /// <summary>Whole seconds from stamp to anchor; never negative; Kind-blind (both instants are UTC).</summary>
    [Fact]
    public void AgeSeconds_IsTheWholeSecondDistanceToTheAnchor_AndNeverNegative()
    {
        var stamp = new DateTime(2026, 9, 18, 12, 0, 0, DateTimeKind.Unspecified);
        var anchor = new DateTime(2026, 9, 18, 12, 5, 0, DateTimeKind.Utc);
        Assert.Equal(300L, LatestSnapshotStamp.AgeSeconds(stamp, anchor));
        Assert.Equal(300L, LatestSnapshotStamp.AgeSeconds(stamp, anchor.AddTicks(4_000_000)));   /* 0.4 s rounds down */
        Assert.Equal(301L, LatestSnapshotStamp.AgeSeconds(stamp, anchor.AddTicks(6_000_000)));   /* 0.6 s rounds up */
        Assert.Equal(0L, LatestSnapshotStamp.AgeSeconds(anchor, stamp));                          /* clamped */
        Assert.Equal(0L, LatestSnapshotStamp.AgeSeconds(stamp, stamp));
    }

    /* ───────────────────────── the matchers, witnessed ───────────────────────── */

    /// <summary>
    /// <c>get_finops</c>'s <c>storage_growth</c> view lives in a partial file with no
    /// <c>[McpServerTool</c> mark of its own (#5070). This pins the one latest read in that file: the call that reads the index drill and the stamp built from the row
    /// statement's own anchor sit in the same file, and the stamp goes through the shared UTC formatter.
    /// </summary>
    [Fact]
    public void StorageGrowthIndexDrill_IsStamped_FromTheRowsOwnAnchor()
    {
        var source = Strip(ReadRepoFileLf("Darling", "PerformanceMonitor.Darling.Service", "Mcp", "DarlingMcpFinOpsTools.StorageGrowth.cs"));
        Assert.Matches(LatestReaderCall, source);
        Assert.Contains("GetObjectIndexDetailAsync(", source, StringComparison.Ordinal);
        Assert.Matches(CapturedAtKey, source);
        Assert.Contains("captured_at = indexes.Count == 0 ? null : McpHelpers.FormatEffectiveStart(indexes[0].CollectionTime)", source, StringComparison.Ordinal);
    }

    /// <summary>
    /// The same for <c>database_sizes</c>: its partial file has no tool mark, so this pins the latest read and
    /// the stamp, built through the shared UTC formatter from the snapshot's own time.
    /// </summary>
    [Fact]
    public void DatabaseSizes_IsStamped_FromTheSnapshotsOwnTime()
    {
        var source = Strip(ReadRepoFileLf("Darling", "PerformanceMonitor.Darling.Service", "Mcp", "DarlingMcpFinOpsTools.DatabaseSizes.cs"));
        Assert.Contains("DarlingFinOpsDatabaseSizesReader.GetLatestAsync(", source, StringComparison.Ordinal);
        Assert.Matches(CapturedAtKey, source);
        Assert.Contains("captured_at = McpHelpers.FormatEffectiveStart(files[0].CollectionTime)", source, StringComparison.Ordinal);
    }

    /* ───────────────────────── plumbing ───────────────────────── */

    private static string ReaderSql(string sqlName) => sqlName switch
    {
        nameof(DarlingDataReader.LatestMemoryClerksSql) => DarlingDataReader.LatestMemoryClerksSql,
        nameof(DarlingFinOpsStorageGrowthReader.ObjectIndexDetailSql) => DarlingFinOpsStorageGrowthReader.ObjectIndexDetailSql,
        nameof(DarlingDataReader.LatestFileIoStatsSql) => DarlingDataReader.LatestFileIoStatsSql,
        nameof(DarlingDataReader.LatestPerfmonStatsSql) => DarlingDataReader.LatestPerfmonStatsSql,
        nameof(DarlingCurrentConfigReader.ServerConfigSql) => DarlingCurrentConfigReader.ServerConfigSql,
        nameof(DarlingCurrentConfigReader.DatabaseConfigSql) => DarlingCurrentConfigReader.DatabaseConfigSql,
        nameof(DarlingCurrentConfigReader.TraceFlagsSql) => DarlingCurrentConfigReader.TraceFlagsSql,
        nameof(DarlingConfigHistoryReader.DatabaseScopedConfigSql) => DarlingConfigHistoryReader.DatabaseScopedConfigSql,
        nameof(DarlingConfigHistoryReader.QueryStoreHealthSql) => DarlingConfigHistoryReader.QueryStoreHealthSql,
        nameof(DarlingMemoryGrantReader.ResourceSemaphoreWindowSql) => DarlingMemoryGrantReader.ResourceSemaphoreWindowSql,
        nameof(DarlingMemoryGrantReader.MemoryGrantsWindowSql) => DarlingMemoryGrantReader.MemoryGrantsWindowSql,
        nameof(DarlingPgLoggingAuditReader.NewestSnapshotSql) => DarlingPgLoggingAuditReader.NewestSnapshotSql,
        nameof(DarlingPgServerConfigReader.CurrentConfigSql) => DarlingPgServerConfigReader.CurrentConfigSql,
        nameof(DarlingObjectStatsReader.DatabaseSizeLatestSql) => DarlingObjectStatsReader.DatabaseSizeLatestSql,
        nameof(DarlingObjectStatsReader.IndexLockingSql) => DarlingObjectStatsReader.IndexLockingSql,
        nameof(DarlingJobReader.RunningJobsSql) => DarlingJobReader.RunningJobsSql,
        nameof(DarlingDataReader.LatestServerPropertiesSql) => DarlingDataReader.LatestServerPropertiesSql,
        nameof(DarlingSessionReader.LatestSessionStatsSql) => DarlingSessionReader.LatestSessionStatsSql,
        _ => throw new ArgumentOutOfRangeException(nameof(sqlName), sqlName, "not a read this census names"),
    };

    /// <summary>Comments removed, so a comment that NAMES a key is not read as the key. Line and block comments
    /// only; string literals stay, because the payload keys under test are not in strings.</summary>
    private static string Strip(string source) =>
        Regex.Replace(Regex.Replace(source, @"/\*.*?\*/", string.Empty, RegexOptions.Singleline), @"//[^\n]*", string.Empty);
}

/// <summary>
/// Gated (DARLING_TEST_PG) live round-trips for the stamps: the seeded row's stamp comes back as
/// <c>captured_at</c>, <c>age_seconds</c> is measured against the anchor the caller sent (never the wall clock),
/// a SearchBound tool refuses a snapshot older than its search span, the memory-grant window sees a storm the
/// latest snapshot does not, and the latch band names its interval. Anchored in the past on purpose: the
/// assertions are equalities, and an anchor of "now" would make every age a race.
/// </summary>
[Collection("live-postgres")]
public sealed class McpLatestSnapshotStampLivePostgresTests
{
    private const string ServerName = "darling-mcp-latest-stamp-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static readonly string[] Tables =
    [
        "memory_grant_stats", "cpu_scheduler_stats", "server_config", "trace_flags", "memory_clerks", "latch_stats",
        "memory_stats", "cpu_utilization_stats", "collection_log",
        /* #3653: the four reads that moved from the retired collection_time spelling. */
        "database_size_stats", "running_jobs", "server_properties", "session_stats",
    ];

    [Fact]
    public async Task LatestReads_SayWhenTheyWereCaptured_AgainstLivePostgres()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live latest-stamp test.");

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

            /* Every row sits in the past; the anchor is base + 5 min, so every age below is exact. */
            var @base = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddHours(-2);
            var anchor = @base.AddMinutes(5).ToString("o") + "Z";
            var runningJobsLatest = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-2);

            /* ── memory grants: a storm 30 minutes before a calm latest snapshot; the largest grant (#5644 W9) is the calm one ── */
            foreach (var (t, waiters, timeouts, granted) in new[] { (@base.AddMinutes(-30), 12, 3L, 500m), (@base, 0, 0L, 6000m) })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO memory_grant_stats (collection_id, collection_time, server_id, server_name, resource_semaphore_id, pool_id, target_memory_mb, max_target_memory_mb, total_memory_mb, available_memory_mb, granted_memory_mb, used_memory_mb, grantee_count, waiter_count, timeout_error_count, forced_grant_count, timeout_error_count_delta, forced_grant_count_delta)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18)",
                    CollectionIdGenerator.Next(), t, ServerId, ServerName, (short)0, 2, 8000m, 12000m, 8000m, 8000m - granted, granted, granted, 3, waiters, 4L, 2L, timeouts, 0L);
            }

            var semaphore = Parse(await DarlingMcpMemoryGrantTools.GetResourceSemaphore(postgres, ServerName, 1, as_of: anchor));
            Assert.Equal(Stamp(@base), semaphore.GetProperty("captured_at").GetString());
            Assert.Equal(300, semaphore.GetProperty("age_seconds").GetInt64());
            var latestRow = Assert.Single(semaphore.GetProperty("grants").EnumerateArray());
            Assert.Equal(0, latestRow.GetProperty("waiter_count").GetInt32());
            var windowRow = Assert.Single(semaphore.GetProperty("window").EnumerateArray());
            Assert.Equal(2, windowRow.GetProperty("snapshots_in_window").GetInt64());
            Assert.Equal(12, windowRow.GetProperty("peak_waiter_count").GetInt64());
            Assert.Equal(Stamp(@base.AddMinutes(-30)), windowRow.GetProperty("peak_waiters_at").GetString());
            Assert.Equal(3, windowRow.GetProperty("timeout_errors_in_window").GetInt64());
            Assert.Equal(6000d, windowRow.GetProperty("peak_granted_memory_mb").GetDouble());
            Assert.Equal(Stamp(@base), windowRow.GetProperty("peak_granted_at").GetString());
            Assert.Equal(2000d, windowRow.GetProperty("min_available_memory_mb").GetDouble());
            Assert.Equal(Stamp(@base), windowRow.GetProperty("last_snapshot_at").GetString());

            var grants = Parse(await DarlingMcpMemoryGrantTools.GetMemoryGrants(postgres, ServerName, 1, as_of: anchor));
            Assert.Equal(Stamp(@base), grants.GetProperty("captured_at").GetString());
            Assert.Equal(300, grants.GetProperty("age_seconds").GetInt64());
            var poolWindow = Assert.Single(grants.GetProperty("window").EnumerateArray());
            Assert.Equal(JsonValueKind.Null, poolWindow.GetProperty("resource_semaphore_id").ValueKind);
            Assert.Equal(12, poolWindow.GetProperty("peak_waiter_count").GetInt64());
            Assert.Equal(Stamp(@base), poolWindow.GetProperty("peak_granted_at").GetString());
            Assert.Equal(Stamp(@base.AddMinutes(-30)), poolWindow.GetProperty("peak_waiters_at").GetString());

            /* ── scheduler: one snapshot three hours before the anchor — inside a 4 h search, outside a 1 h one ── */
            var schedulerAt = @base.AddMinutes(5).AddHours(-3);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO cpu_scheduler_stats (collection_id, collection_time, server_id, server_name, max_workers_count, scheduler_count, cpu_count, total_runnable_tasks_count, total_work_queue_count, total_current_workers_count, avg_runnable_tasks_count, total_active_request_count, total_queued_request_count, total_blocked_task_count, total_active_parallel_thread_count, runnable_percent, worker_thread_exhaustion_warning, runnable_tasks_warning, blocked_tasks_warning, queued_requests_warning, total_physical_memory_kb, available_physical_memory_kb, physical_memory_pressure_warning, total_node_count, nodes_online_count, offline_cpu_count, offline_cpu_warning)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26,$27)",
                CollectionIdGenerator.Next(), schedulerAt, ServerId, ServerName, 512, 8, 8, 60, 5L, 100, 7.5m, 40, 12, 2, 20L, 12.5m, false, true, false, true, 65536000L, 32768000L, false, 1, 1, 0, false);

            var scheduler = Parse(await DarlingMcpPlanCacheSchedulerTools.GetCpuSchedulerPressure(postgres, ServerName, 4, as_of: anchor));
            Assert.Equal(Stamp(schedulerAt), scheduler.GetProperty("captured_at").GetString());
            Assert.Equal(3 * 3600, scheduler.GetProperty("age_seconds").GetInt64());
            Assert.StartsWith("CRITICAL", scheduler.GetProperty("pressure_level").GetString(), StringComparison.Ordinal);
            Assert.Equal("unavailable", DarlingMcpTestData.StatusOf(await DarlingMcpPlanCacheSchedulerTools.GetCpuSchedulerPressure(postgres, ServerName, 1, as_of: anchor)));

            /* ── config: captured on connect, stamped with that connect ── */
            var connectAt = @base.AddDays(-3);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO server_config (config_id, capture_time, server_id, server_name, configuration_name, value_configured, value_in_use, is_dynamic, is_advanced)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
                CollectionIdGenerator.Next(), connectAt, ServerId, ServerName, "max degree of parallelism", 4L, 4L, true, true);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO trace_flags (config_id, capture_time, server_id, server_name, trace_flag, status, is_global, is_session)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
                CollectionIdGenerator.Next(), connectAt, ServerId, ServerName, 3226, true, true, false);

            Assert.Equal(Stamp(connectAt), Parse(await DarlingMcpConfigTools.GetServerConfig(postgres, ServerName)).GetProperty("captured_at").GetString());
            Assert.Equal(Stamp(connectAt), Parse(await DarlingMcpConfigTools.GetTraceFlags(postgres, ServerName)).GetProperty("captured_at").GetString());

            /* ── clerks: the newest snapshot's stamp, not the older one's ── */
            foreach (var t in new[] { @base.AddMinutes(-10), @base })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO memory_clerks (collection_id, collection_time, server_id, server_name, clerk_type, memory_mb)
VALUES ($1,$2,$3,$4,$5,$6)", CollectionIdGenerator.Next(), t, ServerId, ServerName, "MEMORYCLERK_SQLBUFFERPOOL", 40000m);
            }
            Assert.Equal(Stamp(@base), Parse(await DarlingMcpDataTools.GetMemoryClerks(postgres, ServerName)).GetProperty("captured_at").GetString());

            /* ── latch: hot earlier, quiet now — LOW severity beside a large window total, and the band says why ── */
            foreach (var (t, delta) in new[] { (@base.AddMinutes(-20), 20000L), (@base, 100L) })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO latch_stats (collection_id, collection_time, server_id, server_name, latch_class, waiting_requests_count, wait_time_ms, max_wait_time_ms, delta_waiting_requests_count, delta_wait_time_ms, delta_max_wait_time_ms, sample_interval_seconds)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)",
                    CollectionIdGenerator.Next(), t, ServerId, ServerName, "ACCESS_METHODS_DATASET_PARENT", 1000L, 20100L, 50L, 100L, delta, 5L, 60);
            }
            var latch = Assert.Single(Parse(await DarlingMcpLatchSpinlockTools.GetLatchStats(postgres, ServerName, 1, as_of: anchor)).GetProperty("latches").EnumerateArray());
            Assert.Equal(20100, latch.GetProperty("total_delta_wait_time_ms").GetInt64());
            Assert.Equal("LOW", latch.GetProperty("severity").GetString());
            var band = latch.GetProperty("severity_banded_from");
            Assert.Equal(100, band.GetProperty("delta_wait_time_ms").GetInt64());
            Assert.Equal(60d, band.GetProperty("interval_seconds").GetDouble());
            Assert.Equal(Stamp(@base), band.GetProperty("captured_at").GetString());

            /* ── server summary: three clocks — a stale CPU row under a fresh collection log ── */
            /* #7196: the CPU row is minutes old (a days-old one now shows no figure and no stamp), and the memory row and
               the log are two hours back, so the three stamps still differ. */
            var cpuAt = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-10);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
VALUES ($1,$2,$3,$4,$5,$6,$7)", CollectionIdGenerator.Next(), cpuAt, ServerId, ServerName, cpuAt, 42, 3);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO memory_stats (collection_id, collection_time, server_id, server_name, total_physical_memory_mb, available_physical_memory_mb, total_server_memory_mb)
VALUES ($1,$2,$3,$4,$5,$6,$7)", CollectionIdGenerator.Next(), @base, ServerId, ServerName, 65536m, 8192m, 40000m);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES ($1,$2,$3,$4,$5,120,'SUCCESS',7)", CollectionIdGenerator.Next(), ServerId, ServerName, "memory_stats", @base.AddMinutes(1));

            var summary = Parse(await DarlingMcpHealthTools.GetServerSummary(postgres, ServerName));
            Assert.Equal(Stamp(cpuAt), summary.GetProperty("cpu_captured_at").GetString());
            Assert.Equal(Stamp(@base), summary.GetProperty("memory_captured_at").GetString());
            Assert.Equal(Stamp(@base.AddMinutes(1)), summary.GetProperty("last_collection").GetString());
            Assert.Equal(DarlingHealthReader.ServerSummaryCountsWindowHours, summary.GetProperty("counts_window_hours").GetInt32());

            /* #7196: the same CPU row left a day or more behind carries no figure and no stamp, while memory and the log still read. */
            var staleCpuAt = cpuAt.AddDays(-3);
            /* Delete and insert, not UPDATE: the table is a hypertable and a row cannot move to another chunk (23514). */
            await DarlingMcpTestData.ExecAsync(connection, ct, @"DELETE FROM cpu_utilization_stats WHERE server_id = $1", ServerId);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
VALUES ($1,$2,$3,$4,$5,$6,$7)", CollectionIdGenerator.Next(), staleCpuAt, ServerId, ServerName, staleCpuAt, 42, 3);
            var staleSummary = Parse(await DarlingMcpHealthTools.GetServerSummary(postgres, ServerName));
            Assert.Equal(JsonValueKind.Null, staleSummary.GetProperty("cpu_captured_at").ValueKind);
            Assert.Equal(JsonValueKind.Null, staleSummary.GetProperty("cpu_percent").ValueKind);
            Assert.Equal(Stamp(@base), staleSummary.GetProperty("memory_captured_at").GetString());

            /* ── #3653: the four reads that stamped themselves as collection_time before the vocabulary ──

               Each seeded with an OLDER snapshot beside the newest, so the stamp asserted is the newest row's
               and not merely "some row's"; and asserted by the NEW key only — a payload that still carried
               the old spelling would pass a TryGetProperty on either, so the retired key is asserted absent. */
            foreach (var t in new[] { @base.AddMinutes(-15), @base })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_name, file_type_desc, total_size_mb, used_size_mb, volume_mount_point, volume_total_mb, volume_free_mb)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)",
                    CollectionIdGenerator.Next(), t, ServerId, ServerName, "Sales", "Sales", "ROWS", 10240m, 8192m, "D:\\", 512000m, 204800m);
                /* get_running_jobs lists a snapshot only while it is recent (the alert read's #1812 bound), so its latest row is
                   two minutes old instead of two hours; the stamp is still the latest row's own time. */
                var jobsAt = t == @base ? runningJobsLatest : t.AddMinutes(-90);
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO running_jobs (collection_time, server_id, server_name, job_name, job_id, job_enabled, start_time, current_duration_seconds, avg_duration_seconds, p95_duration_seconds, successful_run_count, is_running_long, percent_of_average)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)",
                    jobsAt, ServerId, ServerName, "Nightly ETL", "22222222-2222-2222-2222-222222222222", true, jobsAt.AddMinutes(-30), 1800L, 600L, 900L, 42L, true, 300.0m);
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, cpu_count, physical_memory_mb)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
                    CollectionIdGenerator.Next(), t, ServerId, ServerName, "Enterprise Edition (64-bit)", "16.0.4135.4", 16, 131072L);
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO session_stats (collection_id, collection_time, server_id, server_name, program_name, connection_count, running_count, sleeping_count, dormant_count, total_cpu_time_ms, total_logical_reads)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)",
                    CollectionIdGenerator.Next(), t, ServerId, ServerName, "App", 12, 2, 10, 0, 5000L, 90000L);
            }

            foreach (var (name, json) in new[]
                     {
                         ("get_database_sizes", await DarlingMcpObjectStatsTools.GetDatabaseSizes(postgres, ServerName)),
                         ("get_running_jobs", await DarlingMcpJobTools.GetRunningJobs(postgres, ServerName)),
                         ("get_server_properties", await DarlingMcpDataTools.GetServerProperties(postgres, ServerName)),
                         ("get_session_stats", await DarlingMcpSessionTools.GetSessionStats(postgres, ServerName)),
                     })
            {
                var payload = Parse(json);
                Assert.True(payload.TryGetProperty("captured_at", out var capturedAt), $"{name}: no captured_at on the payload");
                Assert.Equal(Stamp(name == "get_running_jobs" ? runningJobsLatest : @base), capturedAt.GetString());
                Assert.False(payload.TryGetProperty("collection_time", out _), $"{name}: still publishes the retired top-level collection_time beside captured_at");
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static JsonElement Parse(string json)
    {
        Assert.False(McpHelpers.IsErrorEnvelope(json), $"tool returned an error: {json}");
        var root = JsonDocument.Parse(json).RootElement.Clone();
        Assert.False(root.TryGetProperty("status", out _), "expected a data-bearing payload, got a status envelope: " + json);
        return root;
    }

    /// <summary>A seeded naive-UTC instant as the tools emit it: <c>ToString("o")</c> on a <c>Kind=Unspecified</c>
    /// value, so it ends in <c>Z</c> (#11216).</summary>
    private static string Stamp(DateTime naiveUtc) => DateTime.SpecifyKind(naiveUtc, DateTimeKind.Utc).ToString("o");

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, System.Threading.CancellationToken ct)
    {
        var sql = string.Join(" ", Tables.Select(t => $"DELETE FROM {t} WHERE server_id = {ServerId};"))
            + $" DELETE FROM servers WHERE server_id = {ServerId};";
        using var cleanup = new NpgsqlCommand(sql, connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
