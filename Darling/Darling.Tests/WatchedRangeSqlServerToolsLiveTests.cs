/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12948: an empty answer of the SQL Server tools says "nothing happened" only for a range its collector watched to the end. A range
/// that was watched partway, or in which every run failed, says that instead. The server stays online through another collector.
/// </summary>
[Collection("live-postgres")]
public sealed class WatchedRangeSqlServerToolsLiveTests
{
    private const int ServerId = -949612;
    private const string ServerName = "watched-range-tools";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Theory]
    [InlineData("get_blocking", "No blocking events found in this window.")]
    [InlineData("get_deadlocks", "No deadlocks found in this window.")]
    [InlineData("get_deadlock_detail", "No deadlock XML available in this window.")]
    [InlineData("get_blocked_process_xml", "No blocked process report XML available in this window.")]
    [InlineData("get_blocking_trend", "genuine all-clear")]
    [InlineData("get_deadlock_trend", "genuine all-clear")]
    [InlineData("get_blocking_stats", "so there was no blocking or deadlock in this window.")]
    [InlineData("get_lock_wait_trend", "so this window was quiet")]
    [InlineData("get_memory_trend", "so this window is genuinely quiet rather than broken")]
    [InlineData("get_file_io_trend", "so this window is genuinely quiet rather than broken")]
    [InlineData("get_file_io_trend:db", "")]
    [InlineData("get_query_duration_trend", "so this window is genuinely quiet rather than broken")]
    [InlineData("get_query_store_duration_trend", "so this window is genuinely quiet rather than broken")]
    [InlineData("get_procedure_duration_trend", "so this window is genuinely quiet rather than broken")]
    [InlineData("get_server_trend", "so this window is genuinely quiet rather than broken")]
    public async Task AnEmptyAnswer_IsQuietOnlyWhereItsCollectorWatchedToTheEnd_AgainstDevPostgres(string tool, string quietWords) =>
        await RunAsync(async (connection, dataSource, ct) =>
        {
            await SeedRunsAsync(connection, ct, 0, "SUCCESS");
            var (_, watched, _) = await CallAsync(dataSource, tool);
            Assert.Contains(quietWords, watched, StringComparison.Ordinal);
            Assert.DoesNotContain("was watched", watched, StringComparison.Ordinal);

            await ClearRunsAsync(connection, ct);
            await SeedRunsAsync(connection, ct, 12, "SUCCESS");
            var (_, partly, _) = await CallAsync(dataSource, tool);
            Assert.Contains("was watched, and nothing was found in it.", partly, StringComparison.Ordinal);
            AssertNotQuiet(quietWords, partly);

            await ClearRunsAsync(connection, ct);
            await SeedRunsAsync(connection, ct, 0, "ERROR");
            var (failedStatus, failed, _) = await CallAsync(dataSource, tool);
            Assert.Equal("unavailable", failedStatus);
            Assert.Contains("no run succeeded", failed, StringComparison.Ordinal);
            AssertNotQuiet(quietWords, failed);
        });

    /// <summary>
    /// The reads whose empty text says that nothing was found: unchanged over a watched range, and closed by what was watched when the
    /// collector stopped, did not run or failed every time.
    /// </summary>
    [Theory]
    [InlineData("get_long_query_completions", "long_query_completions", "found in the specified time range. The ")]
    [InlineData("get_default_trace_events", "default_trace_events", "found in the requested time range.")]
    [InlineData("get_memory_pressure_events", "memory_pressure_events", "found in the requested time range.")]
    [InlineData("get_job_history", "job_history", "matched in the requested time range.")]
    [InlineData("get_query_store_aborts", "query_store", "Query Store may be off for the target databases, or nothing ran.")]
    [InlineData("get_query_store_aborts:runs", "query_store", "so this is a measured zero.")]
    [InlineData("get_server_config_changes", "server_config", "across the captured snapshots.")]
    [InlineData("get_trace_flag_changes", "trace_flags", "; none falls in this window.")]
    public async Task AnEmptyAnswer_NamesWhatWasWatched_AgainstDevPostgres(string tool, string collector, string watchedWords) =>
        await RunAsync(async (connection, dataSource, ct) =>
        {
            await SeedRunAsync(connection, ct, collector, Now.AddHours(-72), "SUCCESS", null);
            await SeedConfigRowsAsync(connection, ct);
            if (tool.EndsWith(":runs", StringComparison.Ordinal))
            {
                await SeedQueryStoreRowAsync(connection, ct, Now.AddMinutes(-1430));
            }

            foreach (var (state, sentence) in new[]
                     {
                         ("all_clear", ""), ("partly_watched", "was watched, and nothing was found in it."),
                         ("not_watched", "did not run in this range, so nothing was watched."), ("every_run_failed", "and no run succeeded"),
                     })
            {
                /* The trace flags are read on connect, so runs days apart still cover a range. */
                if (collector == "trace_flags" && state != "all_clear") break;
                await ClearRunsAsync(connection, ct);
                if (state != "not_watched")
                {
                    await SeedRunsAsync(connection, ct, state == "partly_watched" ? 12 : 0, state == "every_run_failed" ? "ERROR" : "SUCCESS", collector);
                }

                var (status, message, root) = await CallAsync(dataSource, tool);
                Assert.Equal(state is "not_watched" or "every_run_failed" ? "unavailable" : "empty", status);
                Assert.Equal(state, root.GetProperty("hints").GetProperty("window_state").GetString());
                Assert.Contains(state == "all_clear" ? watchedWords : sentence, message, StringComparison.Ordinal);
                if (state == "all_clear")
                {
                    Assert.DoesNotContain("was watched", message, StringComparison.Ordinal);
                }
                else if (!watchedWords.StartsWith("found", StringComparison.Ordinal) && !watchedWords.StartsWith("matched", StringComparison.Ordinal) && !watchedWords.StartsWith("across", StringComparison.Ordinal))
                {
                    Assert.DoesNotContain(watchedWords, message, StringComparison.Ordinal);
                }
            }
        });

    /// <summary>A coverage probe that fails costs the row floor, not the sentence about the collector's runs.</summary>
    [Fact]
    public async Task AFailedCoverageProbe_KeepsTheWatchedRangeSentence_AgainstDevPostgres() =>
        await RunAsync(async (connection, dataSource, ct) =>
        {
            var (start, end) = (Now.AddHours(-24), Now);
            async Task<McpWindowNotice> ReadAsync()
            {
                DarlingMcpWindowNotice.TestOnlyProbe = () => throw new TimeoutException("the probe's deadline passed");
                try
                {
                    return await DarlingMcpWindowNotice.ReadAsync(
                        () => DarlingMcpWindowNotice.Probe(dataSource, "deadlocks", ServerName, start, end, ct),
                        start, end, "deadlocks", emptyAnswer: true,
                        watched: DarlingMcpWindowNotice.WatchedBy(dataSource, ServerName, start, end, null, ct, "deadlocks"), cancellationToken: ct);
                }
                finally
                {
                    DarlingMcpWindowNotice.TestOnlyProbe = null;
                }
            }

            await SeedRunsAsync(connection, ct, 0, "ERROR", "deadlocks");
            var failed = await ReadAsync();
            Assert.Equal("every_run_failed", failed.WindowState);
            Assert.Contains("no run succeeded", failed.QuietUnlessCut("No deadlock", ": all clear."), StringComparison.Ordinal);

            await ClearRunsAsync(connection, ct);
            await SeedRunsAsync(connection, ct, 0, "SUCCESS", "deadlocks");
            var watched = await ReadAsync();
            Assert.True(watched.IsUnavailable);
            Assert.Equal("No deadlock: all clear.", watched.QuietUnlessCut("No deadlock", ": all clear."));
        });

    /// <summary>Blocking stats answers for two halves: a half that did not run is named, and its zero is not a zero.</summary>
    [Fact]
    public async Task BlockingStats_NamesTheHalfThatWasNotWatched_AgainstDevPostgres() =>
        await RunAsync(async (connection, dataSource, ct) =>
        {
            await SeedRunsAsync(connection, ct, 0, "SUCCESS", "dmv_blocking_snapshot");
            var (status, message, root) = await CallAsync(dataSource, "get_blocking_stats");
            Assert.Equal("unavailable", status);
            Assert.DoesNotContain("there was no blocking or deadlock", message, StringComparison.Ordinal);
            var windows = root.GetProperty("hints").GetProperty("windows");
            Assert.Equal("all_clear", windows.GetProperty("blocking").GetProperty("state").GetString());
            Assert.Equal("not_watched", windows.GetProperty("deadlocks").GetProperty("state").GetString());

            await ClearRunsAsync(connection, ct);
            await SeedRunsAsync(connection, ct, 0, "ERROR");
            (status, message, _) = await CallAsync(dataSource, "get_blocking_stats");
            Assert.Equal("unavailable", status);
            Assert.Contains("NOT a clean bill of health", message, StringComparison.Ordinal);
        });

    /// <summary>The web page shows only truncation_note, so the ring buffer loss is in it whether or not the range is cut.</summary>
    [Theory]
    [InlineData(0)]
    [InlineData(12)]
    public async Task DeadlockTrend_SaysTheRingBufferLossInTheTruncationNote_AgainstDevPostgres(int stoppedHoursAgo) =>
        await RunAsync(async (connection, dataSource, ct) =>
        {
            await SeedRunsAsync(connection, ct, stoppedHoursAgo, "SUCCESS");
            await SeedRunAsync(connection, ct, "deadlocks", Now.AddHours(-13), "SUCCESS",
                "ring_buffer_evicted=12 ring_buffer_loss_window_s=60 ring_buffer_events_limit=1000");
            var (_, _, root) = await CallAsync(dataSource, "get_deadlock_trend");
            var note = root.GetProperty("hints").GetProperty("truncation_note").GetString()!;
            Assert.Contains("ring buffer lost events", note, StringComparison.Ordinal);
            Assert.Equal(stoppedHoursAgo > 0, note.Contains("was watched", StringComparison.Ordinal));
        });

    private static void AssertNotQuiet(string quietWords, string message)
    {
        if (quietWords.Length > 0 && !quietWords.StartsWith("No ", StringComparison.Ordinal))
        {
            Assert.DoesNotContain(quietWords, message, StringComparison.Ordinal);
        }
    }

    private static DateTime Now => DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);

    private static async Task<(string? Status, string Message, JsonElement Root)> CallAsync(NpgsqlDataSource ds, string tool)
    {
        var answer = tool switch
        {
            "get_blocking" => await DarlingMcpBlockingTools.GetBlocking(ds, ServerName, 24),
            "get_deadlocks" => await DarlingMcpBlockingTools.GetDeadlocks(ds, ServerName, 24),
            "get_deadlock_detail" => await DarlingMcpBlockingTools.GetDeadlockDetail(ds, ServerName, 24),
            "get_blocked_process_xml" => await DarlingMcpBlockingTools.GetBlockedProcessXml(ds, ServerName, 24),
            "get_blocking_trend" => await DarlingMcpBlockingTools.GetBlockingTrend(ds, ServerName, 24),
            "get_deadlock_trend" => await DarlingMcpBlockingTools.GetDeadlockTrend(ds, ServerName, 24),
            "get_blocking_stats" => await DarlingMcpDataTools.GetBlockingStats(ds, ServerName, 24),
            "get_lock_wait_trend" => await DarlingMcpBlockingTools.GetLockWaitTrend(ds, ServerName, 24),
            "get_memory_trend" => await DarlingMcpTrendTools.GetMemoryTrend(ds, ServerName, 24),
            "get_file_io_trend" => await DarlingMcpTrendTools.GetFileIoTrend(ds, ServerName, 24),
            "get_file_io_trend:db" => await DarlingMcpTrendTools.GetFileIoTrend(ds, ServerName, 24, database_name: "AppDb"),
            "get_query_duration_trend" => await DarlingMcpTrendTools.GetQueryDurationTrend(ds, ServerName, 24),
            "get_procedure_duration_trend" => await DarlingMcpTrendTools.GetProcedureDurationTrend(ds, ServerName, 24),
            "get_query_store_duration_trend" => await DarlingMcpTrendTools.GetQueryStoreDurationTrend(ds, ServerName, 24),
            "get_server_trend" => await DarlingMcpServerTrendTools.GetServerTrend(ds, "total_waits", ServerName, 24),
            "get_long_query_completions" => await DarlingMcpLongQueryTools.GetLongQueryCompletions(ds, ServerName, 24),
            "get_default_trace_events" => await DarlingMcpDefaultTraceTools.GetDefaultTraceEvents(ds, ServerName, 24),
            "get_memory_pressure_events" => await DarlingMcpMemoryGrantTools.GetMemoryPressureEvents(ds, ServerName, 24),
            "get_job_history" => await DarlingMcpJobTools.GetJobHistory(ds, ServerName, 24),
            "get_query_store_aborts" or "get_query_store_aborts:runs" => await DarlingMcpQueryStoreAbortsTools.GetQueryStoreAborts(ds, ServerName, 24),
            "get_server_config_changes" => await DarlingMcpConfigHistoryTools.GetServerConfigChanges(ds, ServerName, 24),
            "get_trace_flag_changes" => await DarlingMcpConfigHistoryTools.GetTraceFlagChanges(ds, ServerName, 24),
            _ => throw new ArgumentOutOfRangeException(nameof(tool), tool, null),
        };
        var root = JsonDocument.Parse(answer).RootElement;
        Assert.True(root.TryGetProperty("message", out var message), answer);
        return (root.GetProperty("status").GetString(), message.GetString()!, root);
    }

    private static readonly string[] Collectors =
        ["blocked_process_report", "dmv_blocking_snapshot", "deadlocks", "wait_stats", "memory_stats", "file_io_stats", "query_stats", "procedure_stats", "query_store"];

    /// <summary>Half-hourly runs from before the 24 hour range until <paramref name="stoppedHoursAgo"/>, for every collector or for one.</summary>
    private static async Task SeedRunsAsync(NpgsqlConnection connection, CancellationToken ct, int stoppedHoursAgo, string status, string? only = null)
    {
        foreach (var collector in only is null ? Collectors : [only])
        {
            for (var minutes = stoppedHoursAgo * 60 + 1; minutes <= 25 * 60; minutes += 30)
            {
                await SeedRunAsync(connection, ct, collector, Now.AddMinutes(-minutes), status, status == "ERROR" ? "read failed" : null);
            }
        }
    }

    private static Task SeedRunAsync(NpgsqlConnection connection, CancellationToken ct, string collector, DateTime at, string status, string? note) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected) VALUES ($1, $2, $3, $4, $5, 10, $6, $7, 0)",
            CollectionIdGenerator.Next(), ServerId, ServerName, collector, DarlingMcpTestData.Naive(at), status, note);

    /// <summary>Removes the range's runs. The older good run of each collector stays, so no collector counts as never run.</summary>
    private static Task ClearRunsAsync(NpgsqlConnection connection, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "DELETE FROM collection_log WHERE server_id = $1 AND collector_name <> 'cpu_utilization' AND collection_time > $2",
            ServerId, DarlingMcpTestData.Naive(Now.AddHours(-48)));

    private static async Task RunAsync(Func<NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task> body)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live watched-range tests.");
        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var dataSource = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET created_date = $2 WHERE server_id = $1",
                ServerId, DarlingMcpTestData.Naive(Now.AddDays(-30)));
            await SeedRunAsync(connection, ct, "cpu_utilization", Now.AddMinutes(-1), "SUCCESS", null);
            foreach (var collector in Collectors)
            {
                await SeedRunAsync(connection, ct, collector, Now.AddHours(-72), "SUCCESS", null);
            }

            await SeedOldRowsAsync(connection, ct, Now.AddHours(-72));
            await body(connection, dataSource, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>One row of each sampled table from before the range: the server has been sampled, and the range itself is empty.</summary>
    private static async Task SeedOldRowsAsync(NpgsqlConnection connection, CancellationToken ct, DateTime at)
    {
        var t = DarlingMcpTestData.Naive(at);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms, sample_interval_seconds) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
            CollectionIdGenerator.Next(), t, ServerId, ServerName, "CXPACKET", 5L, 30000L, 60);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO memory_stats (collection_id, collection_time, server_id, server_name, total_server_memory_mb, target_server_memory_mb, buffer_pool_mb, plan_cache_mb) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
            CollectionIdGenerator.Next(), t, ServerId, ServerName, 40000m, 49152m, 35000m, 5000m);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO file_io_stats (collection_id, collection_time, server_id, server_name, database_name, file_name, file_type, physical_name, size_mb, delta_reads, delta_writes, delta_read_bytes, delta_write_bytes, delta_stall_read_ms, delta_stall_write_ms) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)",
            CollectionIdGenerator.Next(), t, ServerId, ServerName, "AppDb", "app.mdf", "ROWS", "D:\\app.mdf", 100000m, 500L, 200L, 4096000L, 1024000L, 2500L, 400L);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, delta_execution_count, delta_elapsed_time, delta_worker_time) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
            CollectionIdGenerator.Next(), t, ServerId, ServerName, "AppDb", "0xWATCHED", 10L, 20000L, 10000L);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, delta_execution_count, delta_worker_time, delta_elapsed_time) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)",
            CollectionIdGenerator.Next(), t, ServerId, ServerName, "AppDb", "dbo", "Watched", 10L, 10000L, 20000L);
        await SeedQueryStoreRowAsync(connection, ct, at);
    }

    private static Task SeedQueryStoreRowAsync(NpgsqlConnection connection, CancellationToken ct, DateTime at) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, execution_count, avg_duration_us, runtime_stats_interval_id, interval_start_time_utc) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, "AppDb", 7L, 9L, "Regular", 10L, 2000L, 1L, DarlingMcpTestData.Naive(at));

    /// <summary>Two equal server configuration captures and one trace flag, all before the range, so nothing changes inside it.</summary>
    private static async Task SeedConfigRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        foreach (var hours in new[] { -74, -73 })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO server_config (config_id, capture_time, server_id, server_name, configuration_name, value_configured, value_in_use, is_dynamic, is_advanced) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(Now.AddHours(hours)), ServerId, ServerName, "max degree of parallelism", 4L, 4L, true, true);
        }

        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO trace_flags (config_id, capture_time, server_id, server_name, trace_flag, status, is_global, is_session) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(Now.AddHours(-73)), ServerId, ServerName, 1117, true, true, false);
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        foreach (var table in new[]
                 {
                     "collection_log", "wait_stats", "memory_stats", "file_io_stats", "query_stats", "procedure_stats", "query_store_stats", "server_config", "trace_flags", "servers", "config_monitored_servers",
                 })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, $"DELETE FROM {table} WHERE server_id = $1", ServerId);
        }
    }
}
