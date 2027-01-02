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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12948: an empty answer of the SQL Server MCP tools claims a quiet range only when the collector watched the range to its end. Each case plants
/// the rows the answer needs and one shape of run history over the last 24 hours.
/// </summary>
[Collection("live-postgres")]
public sealed class McpEmptyAnswerWatchedRangeLiveTests
{
    private const string Db = "AppDb";
    private static readonly string[] Tables = ["system_health_events", "wait_stats", "query_stats", "procedure_stats", "query_store_stats", "attention_events"];

    [Theory]
    /* Held to the end: the all-clear is said. */
    [InlineData("health_other_type", "system_health_events", "held", "Not a blind spot.")]
    [InlineData("health_nothing_stored", "system_health_events", "held", "true negative rather than missing data")]
    [InlineData("wait_types", "wait_stats", "held", "so this window was quiet")]
    [InlineData("wait_trend", "wait_stats", "held", "so there was no waiting on it in this window")]
    [InlineData("heatmap", "query_stats", "held", "A server that is up and idle looks exactly like this")]
    [InlineData("heatmap_filtered", "query_stats", "held", "A server that is up and idle looks exactly like this")]
    [InlineData("regressions", "query_store", "held", "this is the all-clear")]
    [InlineData("timeouts", "attention", "held", "No client timeouts on")]
    [InlineData("queries_tag", "query_stats", "held", "carries query tag 'untagged'. The tag filter was applied in SQL")]
    [InlineData("queries_parallel", "query_stats", "held", "has a cached plan with lifetime max_dop >= 2. The filter was applied in SQL over the whole window")]
    [InlineData("procedures_tag", "procedure_stats", "held", "carries query tag 'untagged'. The tag filter was applied in SQL")]
    [InlineData("query_store_tag", "query_store", "held", "carries query tag 'untagged'. The tag filter was applied in SQL")]
    [InlineData("queries_idle", "query_stats", "held", "This is not a collection gap")]
    [InlineData("history", "query_store", "held", "hour window searched.")]
    /* Stopped partway. */
    [InlineData("health_other_type", "system_health_events", "partway", "Not a blind spot.")]
    [InlineData("health_nothing_stored", "system_health_events", "partway", "true negative rather than missing data")]
    [InlineData("wait_types", "wait_stats", "partway", "so this window was quiet")]
    [InlineData("wait_trend", "wait_stats", "partway", "so there was no waiting on it in this window")]
    [InlineData("heatmap", "query_stats", "partway", "A server that is up and idle looks exactly like this")]
    [InlineData("heatmap_filtered", "query_stats", "partway", null)]
    [InlineData("regressions", "query_store", "partway", "this is the all-clear")]
    [InlineData("queries_tag", "query_stats", "partway", "carries query tag 'untagged'. The tag filter")]
    [InlineData("queries_parallel", "query_stats", "partway", "over the whole window")]
    [InlineData("procedures_tag", "procedure_stats", "partway", "carries query tag 'untagged'. The tag filter")]
    [InlineData("query_store_tag", "query_store", "partway", "carries query tag 'untagged'. The tag filter")]
    [InlineData("queries_idle", "query_stats", "partway", "This is not a collection gap")]
    [InlineData("history", "query_store", "partway", "24-hour window searched.\"")]
    /* Watched from partway on: client timeouts only take a fresh newest run for an answer. */
    [InlineData("timeouts", "attention", "late", null)]
    /* Every run failed. */
    [InlineData("queries_idle", "query_stats", "failed", "This is not a collection gap")]
    [InlineData("history", "query_store", "failed", "24-hour window searched.\"")]
    [InlineData("health_other_type", "system_health_events", "failed", "Not a blind spot.")]
    [InlineData("wait_types", "wait_stats", "failed", "so this window was quiet")]
    [InlineData("heatmap", "query_stats", "failed", "A server that is up and idle looks exactly like this")]
    [InlineData("heatmap_filtered", "query_stats", "failed", null)]
    [InlineData("regressions", "query_store", "failed", "this is the all-clear")]
    [InlineData("queries_tag", "query_stats", "failed", "carries query tag 'untagged'. The tag filter")]
    [InlineData("queries_parallel", "query_stats", "failed", "over the whole window")]
    [InlineData("procedures_tag", "procedure_stats", "failed", "carries query tag 'untagged'. The tag filter")]
    [InlineData("query_store_tag", "query_store", "failed", "carries query tag 'untagged'. The tag filter")]
    public async Task AnEmptyAnswer_ClaimsAQuietRange_OnlyWhenTheRangeWasWatchedToItsEnd_AgainstDevPostgres(string read, string collector, string runs, string? allClear)
    {
        var name = $"darling-mcp-watched-{read}-{runs}";
        await WindowFloorLiveHarness.RunAsync(Environment.GetEnvironmentVariable("DARLING_TEST_PG"), [collector], [name], Tables, async (connection, postgres, _) =>
        {
            var ct = TestContext.Current.CancellationToken;
            var now = DateTime.UtcNow;
            var end = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Utc);
            await WindowFloorLiveHarness.SeedServerAsync(connection, name, end.AddDays(-30), collector, null, 60, end, Tables, ct);
            await SeedRunsAsync(connection, name, collector, runs == "late" ? end.AddHours(-10) : end.AddHours(-26), runs == "partway" ? end.AddHours(-5) : end,
                runs == "failed" ? "ERROR" : "SUCCESS", read == "health_nothing_stored" ? "event_file_events=0" : runs == "failed" ? "Execution Timeout Expired." : null, ct);
            /* The server itself stays reachable: another collector keeps running, so the offline answer does not speak first. */
            await SeedRunsAsync(connection, name, "cpu_utilization", end.AddHours(-26), end, "SUCCESS", null, ct);
            await SeedRowsAsync(connection, name, read, end, ct);

            var root = JsonDocument.Parse(await CallAsync(postgres, name, read, ct)).RootElement;

            var message = root.GetProperty("message").GetString()!;
            if (runs == "held")
            {
                Assert.Equal("empty", root.GetProperty("status").GetString());
                Assert.Contains(allClear!, message, StringComparison.Ordinal);
                Assert.DoesNotContain("was watched", message, StringComparison.Ordinal);
                return;
            }

            Assert.Contains(runs == "failed" ? "and no run succeeded" : "was watched, and nothing was found in it.", message, StringComparison.Ordinal);
            Assert.Equal(runs == "failed" ? "every_run_failed" : "partly_watched", root.GetProperty("hints").GetProperty("window_state").GetString());
            Assert.Equal(runs == "failed" ? "unavailable" : "empty", root.GetProperty("status").GetString());
            if (allClear is not null)
            {
                Assert.DoesNotContain(allClear, message, StringComparison.Ordinal);
            }
        });
    }

    /// <summary>
    /// #13447: the newest run inside a past range explains its empty answer, whatever the collector's newest run says today. A range that ends
    /// now still names today's problem.
    /// </summary>
    [Theory]
    [InlineData("health", "SUCCESS", "SESSION_MISSING", 3, "empty")]
    [InlineData("health", "SESSION_MISSING", "SUCCESS", 3, "precondition")]
    [InlineData("health", null, "SESSION_MISSING", 3, "unavailable")]
    [InlineData("health", "SUCCESS", "SESSION_MISSING", 0, "precondition")]
    [InlineData("query_store_trend", "SUCCESS", "PERMISSIONS", 3, "empty")]
    [InlineData("query_store_trend", "PERMISSIONS", "SUCCESS", 3, "precondition")]
    [InlineData("query_store_trend", null, "PERMISSIONS", 3, "unavailable")]
    [InlineData("query_store_trend", "SUCCESS", "PERMISSIONS", 0, "precondition")]
    [InlineData("regressions", "PERMISSIONS", "SUCCESS", 3, "precondition")]
    [InlineData("analyze_window", "SUCCESS", "PERMISSIONS", 3, "empty")]
    [InlineData("analyze_window", "PERMISSIONS", "SUCCESS", 3, "precondition")]
    [InlineData("health", "SUCCESS", "SUCCESS", 3, "empty", "SESSION_MISSING")]
    [InlineData("query_store_trend", "SUCCESS", "PERMISSIONS", 3, "empty", "PERMISSIONS")]
    [InlineData("health", "SUCCESS", "SUCCESS", 3, "empty", "PERMISSIONS", true)]
    [InlineData("query_store_trend", "SUCCESS", "PERMISSIONS", 3, "empty", "PERMISSIONS", true, 2, 40)]
    [InlineData("query_store_trend", "SUCCESS", "PERMISSIONS", 3, "empty", "PERMISSIONS", true, 24, 240)]
    [InlineData("query_store_unsampled", "SUCCESS", "SUCCESS", 3, "empty", "PERMISSIONS", true, 2, 40)]
    public async Task APastRange_IsExplainedByItsOwnRuns_NotByTodays_AgainstDevPostgres(
        string read, string? then, string today, int endedDaysAgo, string status, string? atItsEnd = null, bool readBackAfterIt = false, int hours = 24, int refusedMinutes = 240)
    {
        var collector = read switch { "health" => "system_health_events", "analyze_window" => "tempdb_stats", _ => "query_store" };
        /* query_store_unsampled is the trend of a server with no stored sample, which answers from the collector's runs alone. */
        var name = $"darling-mcp-past-{read}-{then}-{today}-{endedDaysAgo}-{atItsEnd}-{readBackAfterIt}-{hours}";
        await WindowFloorLiveHarness.RunAsync(Environment.GetEnvironmentVariable("DARLING_TEST_PG"), [collector], [name], Tables, async (connection, postgres, _) =>
        {
            var ct = TestContext.Current.CancellationToken;
            var now = WindowFloorLiveHarness.AnchorNow();
            var end = now.AddDays(-endedDaysAgo);
            await WindowFloorLiveHarness.SeedServerAsync(connection, name, now.AddDays(-30), collector, null, 60, now, Tables, ct);
            await SeedRunsAsync(connection, name, "cpu_utilization", end.AddHours(-26), now, "SUCCESS", null, ct);
            if (then is not null)
            {
                /* The refused end is longer than the gap the judge forgives. */
                await SeedRunsAsync(connection, name, collector, end.AddHours(-26), atItsEnd is null ? end.AddMinutes(-2) : end.AddMinutes(-refusedMinutes), then, then == "SUCCESS" ? null : "refused then", ct);
                if (atItsEnd is not null)
                {
                    await SeedRunsAsync(connection, name, collector, end.AddMinutes(6 - refusedMinutes), end.AddMinutes(-2), atItsEnd, "refused then", ct);
                }

                if (readBackAfterIt)
                {
                    await SeedRunsAsync(connection, name, collector, end.AddMinutes(10), end.AddMinutes(10), "SUCCESS", null, ct);
                }
            }

            await SeedRunsAsync(connection, name, collector, now, now, today, today == "SUCCESS" ? null : "refused today", ct);
            if (read == "health")
            {
                await SeedRowsAsync(connection, name, "health_other_type", end, ct);
            }
            else if (read == "query_store_trend")
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, last_execution_time, execution_count, avg_duration_us, avg_cpu_time_us, runtime_stats_interval_id)
VALUES ($1, $2, $3, $4, $5, 1, 1, 'Regular', $2, 10, 1000, 1000, 1)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(end.AddHours(-30)), ServerIdHelper.GetDeterministicHashCode(name), name, Db);
            }

            var asOf = endedDaysAgo == 0 ? null : end.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture);
            var json = read switch
            {
                "health" => await DarlingMcpHealthParserTools.GetMemoryNodeOOM(postgres, name, hours, 50, as_of: asOf),
                "regressions" => await DarlingMcpQueryStoreRegressionTools.GetQueryStoreRegressions(postgres, name, 24, as_of: asOf, cancellationToken: ct),
                "analyze_window" => await DarlingMcpHotspotTools.AnalyzeWindow(postgres, "tempdb", end.AddHours(-24).ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture), asOf!, name, cancellationToken: ct),
                _ => await DarlingMcpTrendTools.GetQueryStoreDurationTrend(postgres, name, hours, asOf, cancellationToken: ct),
            };

            Assert.True(status == DarlingMcpTestData.StatusOf(json), json);
            Assert.Equal(status == "precondition" && endedDaysAgo == 0, json.Contains("refused today", StringComparison.Ordinal));
            if (atItsEnd is not null)
            {
                /* query_store reads back one hour at most, so the later run leaves a longer refusal partly unwatched. */
                var readBack = readBackAfterIt && !(TimeSpan.FromMinutes(refusedMinutes) > CollectorWatchRules.MaxCatchup(collector, azureSqlDatabase: false));
                Assert.Equal(!readBack, json.Contains(" was watched, and nothing was found in it.", StringComparison.Ordinal));
                Assert.DoesNotContain("refused then", json, StringComparison.Ordinal);
                /* The run that says the collector is healthy is today's, so a past range does not quote its time. */
                Assert.DoesNotContain(now.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) + " UTC", json, StringComparison.Ordinal);
            }

            if (status == "precondition" && endedDaysAgo != 0)
            {
                Assert.Contains("In this range ", json, StringComparison.Ordinal);
            }

            if (then is null)
            {
                Assert.Contains("did not run in this range, so nothing was watched.", json, StringComparison.Ordinal);
            }

            if (then == "PERMISSIONS")
            {
                /* The judge knows no such server, or one added after the range. Neither takes back the refusal that was read. */
                var serverId = ServerIdHelper.GetDeterministicHashCode(name);
                foreach (var change in new[] { "UPDATE servers SET created_date = $2 WHERE server_id = $1", "DELETE FROM servers WHERE server_id = $1 AND created_date <= $2" })
                {
                    await DarlingMcpTestData.ExecAsync(connection, ct, change, serverId, DarlingMcpTestData.Naive(now));
                    var kind = (await CollectorWatchReader.JudgeAsync(postgres, serverId, null, collector, end.AddHours(-24), end, cancellationToken: ct)).Kind;
                    Assert.Equal(change.StartsWith("UPDATE", StringComparison.Ordinal) ? WatchKind.NotWatched : WatchKind.Unknown, kind);
                    Assert.Equal("PERMISSIONS", (await CollectorOutcomeStatements.ReadOutcomeAsync(postgres, serverId, collector, (end.AddHours(-24), end), 30, ct)).Status);
                }
            }
        });
    }

    /// <summary>#13447: Query Store turned off today does not explain a past range, and one that was off then does.</summary>
    [Theory]
    [InlineData("READ_WRITE", "OFF", false)]
    [InlineData("OFF", "READ_WRITE", true)]
    public async Task APastRange_IsExplainedByTheQueryStoreStateStoredThen_AgainstDevPostgres(string then, string today, bool named)
    {
        var name = $"darling-mcp-past-qs-state-{then}";
        await WindowFloorLiveHarness.RunAsync(Environment.GetEnvironmentVariable("DARLING_TEST_PG"), ["query_store"], [name], [.. Tables, "query_store_health"], async (connection, postgres, _) =>
        {
            var ct = TestContext.Current.CancellationToken;
            var now = WindowFloorLiveHarness.AnchorNow();
            var end = now.AddDays(-3);
            await WindowFloorLiveHarness.SeedServerAsync(connection, name, now.AddDays(-30), "query_store", end.AddHours(-26), 60, now, [.. Tables, "query_store_health"], ct);
            foreach (var (at, state) in new[] { (end.AddHours(-2), then), (now, today) })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO query_store_health (config_id, capture_time, server_id, server_name, database_name, actual_state, desired_state) VALUES ($1, $2, $3, $4, $5, $6, $6)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerIdHelper.GetDeterministicHashCode(name), name, Db, state);
            }

            var json = await DarlingMcpDataTools.GetQueryStoreTop(postgres, name, 24, 10, as_of: end.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture), cancellationToken: ct);

            Assert.True(named == (DarlingMcpTestData.StatusOf(json) == "precondition"), json);
            Assert.Equal(named, json.Contains("At the end of this range Query Store was not recording", StringComparison.Ordinal));
            if (named)
            {
                Assert.True(JsonDocument.Parse(json).RootElement.GetProperty("hints").GetProperty("past_range").GetBoolean());
            }
        });
    }

    /// <summary>The word for each state, under <c>hints</c> and beside <c>status</c>. An answer that is not <c>empty</c> is the same string.</summary>
    [Theory]
    [InlineData("all_clear", "empty")]
    [InlineData("partly_watched", "empty")]
    [InlineData("not_watched", "unavailable")]
    [InlineData("every_run_failed", "unavailable")]
    [InlineData("not_held", "unavailable")]
    [InlineData("unknown", "unavailable")]
    public void EachWindowState_GivesItsStatusWord(string state, string word)
    {
        var hinted = McpHelpers.WatchedStatus(McpHelpers.Status("empty", "m", new { window_state = state }));
        var beside = McpHelpers.WatchedStatus(JsonSerializer.Serialize(new { status = "empty", message = "m", window_state = state }));
        Assert.Equal(word, JsonDocument.Parse(hinted).RootElement.GetProperty("status").GetString());
        Assert.Equal(word, JsonDocument.Parse(beside).RootElement.GetProperty("status").GetString());

        var precondition = McpHelpers.Status("precondition", "m", new { window_state = state });
        Assert.Same(precondition, McpHelpers.WatchedStatus(precondition));
    }

    /// <summary>A filter that matches nothing over a range the collector never ran in is not a filter that matched no query.</summary>
    [Theory]
    [InlineData("queries_tag", "query_stats")]
    [InlineData("procedures_tag", "procedure_stats")]
    [InlineData("query_store_tag", "query_store")]
    public async Task AFilteredMiss_OverARangeWithNoRuns_SaysNothingWasWatched_AgainstDevPostgres(string read, string collector)
    {
        var name = $"darling-mcp-watched-{read}-none";
        await WindowFloorLiveHarness.RunAsync(Environment.GetEnvironmentVariable("DARLING_TEST_PG"), [collector], [name], Tables, async (connection, postgres, _) =>
        {
            var ct = TestContext.Current.CancellationToken;
            var end = DateTime.UtcNow;
            await WindowFloorLiveHarness.SeedServerAsync(connection, name, end.AddDays(-30), collector, null, 60, end, Tables, ct);

            var root = JsonDocument.Parse(await CallAsync(postgres, name, read, ct)).RootElement;

            Assert.Contains($"The {collector} collector did not run in this range, so nothing was watched.", root.GetProperty("message").GetString()!, StringComparison.Ordinal);
            Assert.Equal("not_watched", root.GetProperty("hints").GetProperty("window_state").GetString());
            Assert.Equal("unavailable", root.GetProperty("status").GetString());
        });
    }

    /// <summary>
    /// The run log outlives the rows. Runs that stored rows which are gone do not make an unread range "not collected yet", and the
    /// rows counted in the log are not rows a filter was tried on.
    /// </summary>
    [Theory]
    [InlineData("wait_trend", "wait_stats", "have been collected", "are no longer stored")]
    [InlineData("queries", "query_stats", "none of them match", "The store no longer holds the query stats rows")]
    public async Task AMiss_OverRowsThatAreGone_DoesNotSpeakForThem_AgainstDevPostgres(string read, string collector, string falseClaim, string says)
    {
        var name = $"darling-mcp-watched-{read}-gone";
        await WindowFloorLiveHarness.RunAsync(Environment.GetEnvironmentVariable("DARLING_TEST_PG"), [collector], [name], Tables, async (connection, postgres, _) =>
        {
            var ct = TestContext.Current.CancellationToken;
            /* wait_stats has a 30-day purge schedule, so its rows are gone by the range's age. query_stats has none: only the missing rows show it. */
            var end = collector == "wait_stats" ? DateTime.UtcNow.AddDays(-40) : DateTime.UtcNow;
            await WindowFloorLiveHarness.SeedServerAsync(connection, name, end.AddDays(-30), collector, null, 60, end, Tables, ct);
            await SeedRunsAsync(connection, name, collector, end.AddHours(-26), end, "SUCCESS", null, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collection_log SET rows_collected = 5 WHERE server_id = $1 AND collector_name = $2",
                ServerIdHelper.GetDeterministicHashCode(name), collector);

            var message = JsonDocument.Parse(await CallAsync(postgres, name, read, ct, end.ToString("yyyy-MM-ddTHH:mm:ssZ", System.Globalization.CultureInfo.InvariantCulture))).RootElement.GetProperty("message").GetString()!;

            Assert.DoesNotContain(falseClaim, message, StringComparison.Ordinal);
            Assert.Contains(says, message, StringComparison.Ordinal);
        });
    }

    /// <summary>
    /// #13018: a server whose Query Store history lies outside the range is told that, never that Query Store may be off, also when only the
    /// interval table still holds it. A range that was watched and quiet stays empty, however long it is.
    /// </summary>
    [Theory]
    [InlineData("top", "unwatched")]
    [InlineData("trend", "unwatched")]
    [InlineData("top", "interval_table_only")]
    [InlineData("trend", "interval_table_only")]
    [InlineData("top", "quiet")]
    [InlineData("trend", "quiet")]
    [InlineData("trend", "rollup_only")]
    [InlineData("trend", "unwatched", "NoRowsDb")]
    public async Task AnOldQueryStoreRange_OfAServerWithHistory_SaysWhereTheHistoryIs_AgainstDevPostgres(string tool, string state, string? database = null)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live watched-range tests.");
        var ct = TestContext.Current.CancellationToken;
        const string name = "darling-mcp-old-query-store-range";
        var serverId = ServerIdHelper.GetDeterministicHashCode(name);
        await using var scratch = state == "rollup_only"
            ? await PreparedStore.AggregatesWithoutRefreshPolicies.CloneAsync(cs!, ct)
            : await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var now = WindowFloorLiveHarness.AnchorNow();
        var end = now.AddDays(-5);
        var held = DarlingMcpTestData.Naive(now.AddDays(state == "rollup_only" ? -10 : -1));
        await WindowFloorLiveHarness.SeedServerAsync(connection, name, now.AddDays(-30), "cpu_utilization", now.AddDays(-20), 60, now, Tables, ct);
        if (state == "quiet")
        {
            await WindowFloorLiveHarness.SeedWatchedAsync(connection, name, "query_store", now.AddDays(-12), now, ct);
        }

        if (state == "interval_table_only")
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO collect.query_store_interval_wide (collection_time, server_id, first_execution_time) VALUES ($1, $2, $1)", held, serverId);
        }
        else
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc,
    first_execution_time, last_execution_time, execution_count, avg_duration_us, avg_cpu_time_us, runtime_stats_interval_id, interval_start_time_utc)
VALUES ($1, $2, $3, $4, 'AppDb', 1, 1, 'Regular', $2, $2, 10, 1000, 1000, 1, $2)", CollectionIdGenerator.Next(), held, serverId, name);
        }

        if (state == "rollup_only")
        {
            /* The raw row goes once both rollups hold its hour, as the raw purge leaves it. */
            foreach (var view in new[]
                     {
                         PerformanceMonitor.Darling.Storage.TimescaleSupport.QueryStoreStatsIntervalHourlyView,
                         PerformanceMonitor.Darling.Storage.TimescaleSupport.QueryStoreStatsCorrectedHourlyView,
                     })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    $"CALL refresh_continuous_aggregate('collect.{view}', $1::timestamp, $2::timestamp)", held.Date, held.Date.AddDays(1));
            }

            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM query_store_stats WHERE server_id = $1", serverId);
        }

        /* The quiet range is longer than raw retention, where the run history alone proves nothing. */
        var hours = state == "quiet" ? 120 : 24;
        var asOf = end.ToString("yyyy-MM-ddTHH:mm:ssZ", System.Globalization.CultureInfo.InvariantCulture);
        var root = JsonDocument.Parse(tool == "top"
            ? await DarlingMcpDataTools.GetQueryStoreTop(postgres, name, hours, 10, as_of: asOf, cancellationToken: ct)
            : await DarlingMcpTrendTools.GetQueryStoreDurationTrend(postgres, name, hours, asOf, database, cancellationToken: ct)).RootElement;
        var message = root.GetProperty("message").GetString()!;

        /* The history is the server's, so the sentence does not claim it for a database that has none. */
        if (database is not null)
        {
            Assert.Contains($"{name} has Query Store history", message, StringComparison.Ordinal);
            Assert.DoesNotContain(database, message, StringComparison.Ordinal);
        }

        Assert.DoesNotContain("may not be enabled", message, StringComparison.Ordinal);
        Assert.DoesNotContain("may be OFF", message, StringComparison.Ordinal);
        Assert.Equal((state == "quiet" ? "empty" : "unavailable", message), (root.GetProperty("status").GetString(), message));
        if (state == "rollup_only")
        {
            Assert.Contains("The query_store collector did not run in this range, so nothing was watched.", message, StringComparison.Ordinal);
        }
        else if (state != "quiet")
        {
            Assert.Contains("has Query Store history, but none of it falls between", message, StringComparison.Ordinal);
            Assert.Contains("The query_store collector did not run in this range, so nothing was watched.", message, StringComparison.Ordinal);
            Assert.Equal(state == "unwatched", message.Contains($"can be read from {held:yyyy-MM-dd HH:mm}Z", StringComparison.Ordinal));
        }
    }

    private const int OlderReadsId = -1301801;
    private const string OlderReadsServer = "pg-older-reads";

    /// <summary>The #13018 reads and their collectors. A week is long enough for the daily one to stop inside it.</summary>
    private static readonly (string Read, string[] Collectors)[] OlderReads =
    [
        ("subscriptions", ["pg_subscription_stats"]),
        ("progress", ["pg_progress"]),
        ("autovacuum_workers", ["pg_autovacuum_workers"]),
        ("top_functions", ["pg_function_stats"]),
        ("index_candidates", ["pg_predicate_stats", "pg_index_gaps"]),
        ("index_gaps", ["pg_index_gaps"]),
        ("cron_jobs", ["pg_cron_job_runs"]),
    ];

    private static Task<string> OlderReadAsync(NpgsqlDataSource postgres, string read, int hours, string? asOf, CancellationToken ct) => read switch
    {
        "subscriptions" => DarlingMcpPgSubscriptionTools.GetPgSubscriptions(postgres, OlderReadsServer, hours, as_of: asOf, cancellationToken: ct),
        "progress" => DarlingMcpPgProgressTools.GetPgProgress(postgres, OlderReadsServer, hours, as_of: asOf, cancellationToken: ct),
        "autovacuum_workers" => DarlingMcpPgAutovacuumWorkersTools.GetPgAutovacuumWorkers(postgres, OlderReadsServer, hours, asOf, cancellationToken: ct),
        "top_functions" => DarlingMcpPgFunctionTools.GetPgTopFunctions(postgres, OlderReadsServer, hours, as_of: asOf, cancellationToken: ct),
        "index_candidates" => DarlingMcpPgIndexCandidateTools.GetPgIndexCandidates(postgres, OlderReadsServer, hours, as_of: asOf, cancellationToken: ct),
        "index_gaps" => DarlingMcpPgIndexGapsTools.GetPgIndexGaps(postgres, OlderReadsServer, hours, as_of: asOf, cancellationToken: ct),
        "cron_jobs" => DarlingMcpPgCronTools.GetPgCronJobs(postgres, OlderReadsServer, hours, as_of: asOf, cancellationToken: ct),
        _ => throw new ArgumentOutOfRangeException(nameof(read), read, null)
    };

    private static string? StateOf(JsonElement root) =>
        root.TryGetProperty("hints", out var hints) && hints.TryGetProperty("window_state", out var state) ? state.GetString() : null;

    /// <summary>
    /// Runs <paramref name="body"/> on an own store holding a registered PostgreSQL server that has pg_cron, idle autovacuum samples eight and six
    /// days before <c>end</c>, and another collector that ran a minute ago, so the server is not offline.
    /// </summary>
    private static async Task WithOlderReadsServerAsync(Func<NpgsqlConnection, NpgsqlDataSource, DateTime, CancellationToken, Task> body)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live watched-range tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PerformanceMonitor.Darling.Storage.PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var end = WindowFloorLiveHarness.AnchorNow();
        await DarlingMcpTestData.RegisterServerAsync(connection, OlderReadsId, OlderReadsServer, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE servers SET created_date = $2, engine_kind = 'postgres', postgres_major_version = 17, sql_major_version = NULL WHERE server_id = $1", OlderReadsId, DarlingMcpTestData.Naive(end.AddDays(-40)));
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO pg_extension_availability (collection_id, collection_time, server_id, server_name, database_name, extension_name, state, is_monitoring_relevant) VALUES ($1, $2, $3, $4, 'postgres', 'pg_cron', 'installed', TRUE)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(end.AddMinutes(-5)), OlderReadsId, OlderReadsServer);
        foreach (var daysBack in new[] { 8, 6 })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO pg_autovacuum_workers (collection_id, collection_time, server_id, server_name, workers_running, max_workers, autovacuum_on, readable) VALUES ($1, $2, $3, $4, 0, 3, true, true)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(end.AddDays(-daysBack)), OlderReadsId, OlderReadsServer);
        }
        await OlderRunsAsync(connection, ["pg_server_properties"], end.AddMinutes(-1), end.AddMinutes(-1), ct);
        await body(connection, postgres, end, ct);
    }

    /// <summary>Hourly clean runs that stored <paramref name="rows"/> rows each.</summary>
    private static Task OlderRunsAsync(NpgsqlConnection connection, string[] collectors, DateTime from, DateTime to, CancellationToken ct, int rows = 0) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT row_number() OVER () + (SELECT COALESCE(MAX(log_id), 0) FROM collection_log), $1, $2, c, t, 12, 'SUCCESS', $6
FROM unnest($3::text[]) AS c, generate_series($4::timestamp, $5::timestamp, interval '1 hour') AS t",
            OlderReadsId, OlderReadsServer, collectors, DarlingMcpTestData.Naive(from), DarlingMcpTestData.Naive(to), rows);

    /// <summary>
    /// #13018: over a week whose collector ran to the end each read answers <c>empty</c>. When the collector stopped after two and a half days the
    /// same read names where the watched part ends.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task TheOlderPostgresReads_ClaimAQuietWeek_OnlyWhenTheirCollectorRanToItsEnd(bool ranToTheEnd) =>
        await WithOlderReadsServerAsync(async (connection, postgres, end, ct) =>
        {
            var lastRun = ranToTheEnd ? end : end.AddHours(-108);
            await OlderRunsAsync(connection, OlderReads.SelectMany(r => r.Collectors).Distinct().ToArray(), end.AddDays(-8), lastRun, ct);

            var answers = new List<(string Read, string Json)>();
            foreach (var (read, _) in OlderReads)
            {
                answers.Add((read, await OlderReadAsync(postgres, read, 168, null, ct)));
            }

            var stoppedAt = lastRun.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
            Assert.All(answers, answer =>
            {
                var root = JsonDocument.Parse(answer.Json).RootElement;
                Assert.True("empty" == root.GetProperty("status").GetString(), answer.Json);
                Assert.True(ranToTheEnd ? StateOf(root) is null or "all_clear" : StateOf(root) == "partly_watched", $"{answer.Read}: {answer.Json}");
                Assert.True(ranToTheEnd || root.GetProperty("message").GetString()!.Contains(stoppedAt, StringComparison.Ordinal),
                    $"{answer.Read} does not say where the watched part ends: {answer.Json}");
            });
            /* The setup hint stays beside the sentence. */
            Assert.Contains("track_functions", answers.Single(a => a.Read == "top_functions").Json, StringComparison.Ordinal);
        });

    /// <summary>#13018: a day ten days ago with every collector off is not answered by the clean runs of today. The daily
    /// collector ran six hours before that day, which is on its schedule, so its range is called neither unwatched nor purged.</summary>
    [Fact]
    public async Task TheOlderPostgresReads_OverAPastDayWithNoRuns_AreUnavailable_WhateverRanToday() =>
        await WithOlderReadsServerAsync(async (connection, postgres, end, ct) =>
        {
            await OlderRunsAsync(connection, OlderReads.SelectMany(r => r.Collectors).Distinct().ToArray(), end.AddHours(-3), end, ct);
            var asOf = end.AddDays(-10).ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture);
            await OlderRunsAsync(connection, ["pg_index_gaps"], end.AddDays(-10).AddHours(-30), end.AddDays(-10).AddHours(-30), ct);
            /* The server itself was collected then. */
            await OlderRunsAsync(connection, ["pg_server_properties"], end.AddDays(-10).AddHours(-2), end.AddDays(-10), ct);

            var answers = new List<string>();
            foreach (var (read, _) in OlderReads)
            {
                var root = JsonDocument.Parse(await OlderReadAsync(postgres, read, 24, asOf, ct)).RootElement;
                answers.Add($"{root.GetProperty("status").GetString()} {read}{(StateOf(root) is { } state ? " " + state : "")}");
            }

            /* The index candidates read gives its reason per source and has no window state here. */
            Assert.Equal(OlderReads.Select(r => $"unavailable {r.Read}{(r.Read == "index_candidates" ? "" : " not_watched")}"), answers);
        });

    /// <summary>#13018: an old range whose rows were purged is not held, also when only a daily run before it covers it.</summary>
    [Fact]
    public async Task AShortRangePastTheRetention_WithADailyRunBeforeIt_IsNotHeld() =>
        await WithOlderReadsServerAsync(async (connection, postgres, end, ct) =>
        {
            var old = end.AddDays(-35);
            await OlderRunsAsync(connection, ["pg_index_gaps"], old.AddHours(-10), old.AddHours(-10), ct, rows: 12);

            var verdict = await PerformanceMonitor.Darling.Storage.CollectorWatchReader.JudgeAsync(
                postgres, null, OlderReadsServer, "pg_index_gaps", old.AddHours(-6), old, cancellationToken: ct);

            Assert.True(verdict.Kind == PerformanceMonitor.Common.WatchKind.NotHeld, $"{verdict.Kind}: {verdict.Sentence}");
        });

    /// <summary>#13018: runs that stored rows, all purged since, are never reported as runs that found none.</summary>
    [Fact]
    public async Task ThePurgedRowsOfARun_AreNotReportedAsNothingFound() =>
        await WithOlderReadsServerAsync(async (connection, postgres, end, ct) =>
        {
            var old = end.AddDays(-35);
            await OlderRunsAsync(connection, ["pg_index_gaps", "pg_cron_job_runs", "pg_progress"], old.AddHours(-49), old, ct, rows: 12);
            var asOf = old.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture);

            foreach (var read in new[] { "index_gaps", "cron_jobs", "progress" })
            {
                var json = await OlderReadAsync(postgres, read, 48, asOf, ct);
                Assert.True("unavailable" == DarlingMcpTestData.StatusOf(json), json);
                Assert.All(new[] { "found no", "was running" }, claim => Assert.DoesNotContain(claim, json, StringComparison.Ordinal));
            }
        });

    /// <summary>
    /// #13018: the newest pg_index_gaps capture holds only a duplicate index and the collector stopped after it, so the foreign key source is
    /// quiet for the watched part alone, although pg_predicate_stats ran to the end.
    /// </summary>
    [Fact]
    public async Task IndexCandidates_WithOnlyADuplicateIndexCapturedBeforeTheCollectorStopped_IsPartlyWatched() =>
        await WithOlderReadsServerAsync(async (connection, postgres, end, ct) =>
        {
            await OlderRunsAsync(connection, ["pg_predicate_stats"], end.AddDays(-8), end, ct);
            await OlderRunsAsync(connection, ["pg_index_gaps"], end.AddDays(-8), end.AddDays(-6), ct, rows: 1);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO pg_index_gaps (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, kind, index_name, covering_index_name,
    index_columns, covering_columns, index_bytes, covering_bytes, table_bytes, index_is_unique, index_backs_constraint, droppable)
VALUES ($1, $2, $3, $4, 'app', 'public', 'orders', 'duplicate_index', 'ix_a', 'ix_b', 'customer_id', 'customer_id', 8000000, 8000000, 20000000, false, false, true)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(end.AddDays(-6)), OlderReadsId, OlderReadsServer);

            var json = await OlderReadAsync(postgres, "index_candidates", 168, null, ct);
            var root = JsonDocument.Parse(json).RootElement;

            Assert.True("empty" == root.GetProperty("status").GetString(), json);
            Assert.True("partly_watched" == StateOf(root), json);
            var fk = root.GetProperty("sources").EnumerateArray().Single(s => s.GetProperty("name").GetString() == "fk");
            Assert.NotEqual(JsonValueKind.Null, fk.GetProperty("captured_at").ValueKind);
        });

    /// <summary>
    /// #13018: a fleet of 500 that nobody watched keeps its reply under the response limit and counts every server. Over a range older than
    /// the run history no server is called unwatched.
    /// </summary>
    [Fact]
    public async Task AnEmptyFleetJobHistory_OfALargeFleet_StaysUnderTheLimit_AndCallsNobodyUnwatchedPastTheRunHistory() =>
        await WithOlderReadsServerAsync(async (connection, postgres, end, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", OlderReadsId);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, sql_engine_edition, created_date, modified_date)
SELECT n, 'a-server-with-a-long-name-' || n, 'a-server-with-a-long-name-' || n, TRUE, 15, 3, $1, $1 FROM generate_series(1, 500) AS n", DarlingMcpTestData.Naive(end.AddDays(-100)));

            var now = await DarlingMcpJobTools.GetJobHistory(postgres, cancellationToken: ct);
            Assert.True(System.Text.Encoding.UTF8.GetByteCount(now) < 32_768, $"{System.Text.Encoding.UTF8.GetByteCount(now)} bytes");
            var root = JsonDocument.Parse(now).RootElement;
            Assert.Equal(("unavailable", "not_watched"), (root.GetProperty("status").GetString(), StateOf(root)));
            Assert.Equal(500, root.GetProperty("hints").GetProperty("servers_not_watched_count").GetInt32());

            var old = await DarlingMcpJobTools.GetJobHistory(postgres, as_of: end.AddDays(-75).ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture), cancellationToken: ct);
            root = JsonDocument.Parse(old).RootElement;
            Assert.Equal(("unavailable", "not_held"), (root.GetProperty("status").GetString(), StateOf(root)));
            Assert.False(root.GetProperty("hints").TryGetProperty("servers_not_watched", out _), old);
        });

    /// <summary>
    /// #13018: a week that starts before the 60 days of run history. The server watched ever since is not judged. The one whose collector
    /// stopped inside the week and the one without a run are not watched.
    /// </summary>
    [Fact]
    public async Task AnEmptyFleetJobHistory_AcrossTheStartOfTheRunHistory_TellsAnUnknownOlderPartFromAStoppedCollector() =>
        await WithOlderReadsServerAsync(async (connection, postgres, end, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", OlderReadsId);
            var (edge, asOf) = (end.AddDays(-60).AddMinutes(10), end.AddDays(-57));
            foreach (var (name, lastRun) in new[] { ("edge-silent", (DateTime?)null), ("edge-steady", end), ("edge-stopped", edge.AddDays(1)) })
            {
                var id = ServerIdHelper.GetDeterministicHashCode(name);
                await DarlingMcpTestData.RegisterServerAsync(connection, id, name, ct);
                await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET created_date = $2, sql_engine_edition = 3 WHERE server_id = $1", id, DarlingMcpTestData.Naive(end.AddDays(-100)));
                if (lastRun is { } last) await SeedRunsAsync(connection, name, "job_history", edge, last, "SUCCESS", null, ct);
            }

            var json = await DarlingMcpJobTools.GetJobHistory(
                postgres, hours_back: 168, as_of: asOf.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture), cancellationToken: ct);
            var root = JsonDocument.Parse(json).RootElement;
            string[] Listed(string key) => root.GetProperty("hints").TryGetProperty(key, out var list)
                ? list.EnumerateArray().Select(s => s.GetProperty("server").GetString()!).ToArray() : [];

            Assert.Equal(("empty", "partly_watched"), (root.GetProperty("status").GetString(), StateOf(root)));
            Assert.True(Listed("servers_not_watched") is ["edge-silent", "edge-stopped"], json);
            Assert.True(Listed("servers_not_judged") is ["edge-steady"], json);
        });

    /// <summary>
    /// #13018: the fleet form of get_job_history. Nine of ten servers whose collector stopped are named, all ten stopped is unavailable, and
    /// a server that has no Agent is not counted among them.
    /// </summary>
    [Fact]
    public async Task AnEmptyFleetJobHistory_NamesTheServersNobodyWatched_AndIsUnavailableWhenThatIsAllOfThem()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live watched-range tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PerformanceMonitor.Darling.Storage.PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var end = WindowFloorLiveHarness.AnchorNow();
        var names = Enumerable.Range(0, 10).Select(i => $"jobs-{i}").ToArray();
        foreach (var name in names.Append("jobs-azure"))
        {
            var id = ServerIdHelper.GetDeterministicHashCode(name);
            await DarlingMcpTestData.RegisterServerAsync(connection, id, name, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET created_date = $2, sql_engine_edition = $3 WHERE server_id = $1",
                id, DarlingMcpTestData.Naive(end.AddDays(-30)), name == "jobs-azure" ? 5 : 3);
            if (name != "jobs-azure")
            {
                await SeedRunsAsync(connection, name, "job_history", end.AddHours(-50), end, "SUCCESS", null, ct);
            }
        }

        async Task<(string? Status, string? State, string[] Named)> ReadAsync()
        {
            var root = JsonDocument.Parse(await DarlingMcpJobTools.GetJobHistory(postgres, cancellationToken: ct)).RootElement;
            var named = root.GetProperty("hints").TryGetProperty("servers_not_watched", out var list)
                ? list.EnumerateArray().Select(s => s.GetProperty("server").GetString()!).ToArray() : [];
            Assert.All(named, n => Assert.Contains(n, root.GetProperty("message").GetString()!, StringComparison.Ordinal));
            return (root.GetProperty("status").GetString(), StateOf(root), named);
        }

        async Task StopAsync(string name) => await DarlingMcpTestData.ExecAsync(connection, ct,
            "DELETE FROM collection_log WHERE server_name = $1", name);

        var watched = await ReadAsync();
        Assert.Equal(("empty", "all_clear"), (watched.Status, watched.State));
        Assert.Empty(watched.Named);

        /* All ten watched the two days, but only the last one is kept: the Job History page needs to know it was the retention. */
        await DarlingMcpTestData.ExecAsync(connection, ct, "INSERT INTO config.config_collector_schedules (server_id, collector_name, retention_days) VALUES (NULL, 'job_history', 1)");
        var cut = JsonDocument.Parse(await DarlingMcpJobTools.GetJobHistory(postgres, hours_back: 48, cancellationToken: ct)).RootElement;
        Assert.Equal("partly_watched", StateOf(cut));
        Assert.True(cut.GetProperty("hints").TryGetProperty("cut_by_retention", out _), cut.ToString());
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM config.config_collector_schedules WHERE collector_name = 'job_history'");

        foreach (var name in names.Skip(1)) await StopAsync(name);
        var nine = await ReadAsync();
        Assert.Equal(("empty", "partly_watched"), (nine.Status, nine.State));
        Assert.Equal(names.Skip(1), nine.Named);

        await StopAsync(names[0]);
        var none = await ReadAsync();
        Assert.Equal(("unavailable", "not_watched"), (none.Status, none.State));
        Assert.Equal(names, none.Named);
    }

    private static Task<string> CallAsync(NpgsqlDataSource postgres, string name, string read, CancellationToken ct, string? asOf = null) => read switch
    {
        "health_other_type" or "health_nothing_stored" => DarlingMcpHealthParserTools.GetMemoryNodeOOM(postgres, name, 24, 50),
        "wait_types" => DarlingMcpDataTools.GetWaitTypes(postgres, name, 24),
        "wait_trend" => DarlingMcpDataTools.GetWaitTrend(postgres, "PAGEIOLATCH_SH", name, 24, asOf, cancellationToken: ct),
        "heatmap" => DarlingMcpQueryHeatmapTools.GetQueryHeatmap(postgres, name, 24),
        "heatmap_filtered" => DarlingMcpQueryHeatmapTools.GetQueryHeatmap(postgres, name, 24, database_name: Db),
        "regressions" => DarlingMcpQueryStoreRegressionTools.GetQueryStoreRegressions(postgres, name, 24, cancellationToken: ct),
        "timeouts" => DarlingMcpClientTimeoutTools.GetClientTimeouts(postgres, name, 24, cancellationToken: ct),
        "queries" => DarlingMcpDataTools.GetTopQueriesByCpu(postgres, name, 24, 10, database_name: Db, cancellationToken: ct),
        "queries_idle" => DarlingMcpDataTools.GetTopQueriesByCpu(postgres, name, 24, 10, cancellationToken: ct),
        "history" => DarlingMcpQueryStoreHistoryTools.GetQueryStoreQueryHistory(postgres, Db, 999, name, 24, cancellationToken: ct),
        "queries_tag" => DarlingMcpDataTools.GetTopQueriesByCpu(postgres, name, 24, 10, tag: "untagged", cancellationToken: ct),
        "queries_parallel" => DarlingMcpDataTools.GetTopQueriesByCpu(postgres, name, 24, 10, parallel_only: true, cancellationToken: ct),
        "procedures_tag" => DarlingMcpDataTools.GetTopProceduresByCpu(postgres, name, 24, 10, tag: "untagged", cancellationToken: ct),
        "query_store_tag" => DarlingMcpDataTools.GetQueryStoreTop(postgres, name, 24, 10, tag: "untagged", cancellationToken: ct),
        _ => throw new ArgumentOutOfRangeException(nameof(read), read, null)
    };

    private static Task SeedRunsAsync(NpgsqlConnection connection, string name, string collector, DateTime from, DateTime to, string status, string? note, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected)
SELECT row_number() OVER () + (SELECT COALESCE(MAX(log_id), 0) FROM collection_log), $1, $2, $3, t, 10, $6, NULLIF($7, ''), 0 FROM generate_series($4::timestamp, $5::timestamp, interval '15 minutes') AS t",
            ServerIdHelper.GetDeterministicHashCode(name), name, collector, DarlingMcpTestData.Naive(from), DarlingMcpTestData.Naive(to), status, note ?? "");

    /// <summary>The rows without which the read answers from an earlier branch: history before the range, or idle captures inside it.</summary>
    private static async Task SeedRowsAsync(NpgsqlConnection connection, string name, string read, DateTime end, CancellationToken ct)
    {
        var serverId = ServerIdHelper.GetDeterministicHashCode(name);
        switch (read)
        {
            case "health_other_type":
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
VALUES ($1, $2, $3, $4, $2, 'error_reported', '<event/>')",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(end.AddHours(-48)), serverId, name);
                break;
            case "wait_trend":
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms, delta_signal_wait_time_ms)
VALUES ($1, $2, $3, $4, 'CXPACKET', 10, 5000, 100)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(end.AddHours(-8)), serverId, name);
                break;
            case "wait_types":
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms, delta_signal_wait_time_ms)
VALUES ($1, $2, $3, $4, 'CXPACKET', 10, 5000, 100)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(end.AddHours(-48)), serverId, name);
                break;
            case "heatmap" or "heatmap_filtered" or "queries_idle":
                foreach (var hours in new[] { 23, 6 })
                {
                    await DarlingMcpTestData.ExecAsync(connection, ct,
                        @"INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sample_interval_seconds,
    delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_logical_writes, query_text)
VALUES ($1, $2, $3, $4, $5, '0xIDLE', 60, 0, 0, $6, 0, 0, 'SELECT 1')",
                        CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(end.AddHours(-hours)), serverId, name, Db, read == "queries_idle" ? 0L : 999000L);
                }

                break;
            case "regressions":
                foreach (var (hours, interval) in new[] { (9 * 24, 3L), (3 * 24, 2L), (6, 1L) })
                {
                    await DarlingMcpTestData.ExecAsync(connection, ct,
                        @"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc,
    execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads, runtime_stats_interval_id, query_text, last_execution_time)
VALUES ($1, $2, $3, $4, $5, 100, 9, 'Regular', 50, 1000, 1000, 100, $6, 'SELECT 1', $2)",
                        CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(end.AddHours(-hours)), serverId, name, Db, interval);
                }

                break;
        }
    }
}
