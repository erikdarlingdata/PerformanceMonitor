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
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #6226 against live PostgreSQL: a ranking over a window in which the collector ran successfully and stored no row (nothing
/// executed since its watermark) is <c>empty</c> ("we looked, and nothing ran"), with the run count. A window with no successful
/// run stays <c>unavailable</c> ("could have it, does not right now"). #6127's snapshots-without-a-delta answer is unchanged.
/// </summary>
[Collection("live-postgres")]
public sealed class TopReadsCollectorRanEmptyLiveTests
{
    private const string ServerName = "top-reads-collector-ran-empty-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task QueryStats_RanSuccessfullyAndStoredNothing_IsEmptyWithTheRunCount()
    {
        await RunAsync(async (connection, postgres, now, ct) =>
        {
            for (var minutes = 5; minutes <= 55; minutes += 10)
            {
                await PlantRunAsync(connection, ct, "query_stats", now.AddMinutes(-minutes), "SUCCESS", rows: 0);
            }

            var answer = JsonDocument.Parse(await DarlingMcpDataTools.GetTopQueriesByCpu(postgres, ServerName, 1, as_of: now.ToString("o"))).RootElement;

            Assert.Equal("empty", answer.GetProperty("status").GetString());
            Assert.Equal($"query_stats ran 6 times in the 1 hour ending at {now:yyyy-MM-dd HH:mm} UTC and found no executed statements to store. This is not a collection gap: collection health showing successful runs that stored no rows is consistent with it.",
                answer.GetProperty("message").GetString());
            Assert.Equal(6, answer.GetProperty("hints").GetProperty("successful_runs_in_window").GetInt64());
        });
    }

    [Fact]
    public async Task QueryStats_WithNoSuccessfulRunInTheWindow_StaysUnavailable()
    {
        await RunAsync(async (connection, postgres, now, ct) =>
        {
            /* A failed run in the window and a successful one before it: neither looked at this window. */
            await PlantRunAsync(connection, ct, "query_stats", now.AddMinutes(-10), "ERROR", rows: 0);
            await PlantRunAsync(connection, ct, "query_stats", now.AddHours(-5), "SUCCESS", rows: 0);

            var answer = JsonDocument.Parse(await DarlingMcpDataTools.GetTopQueriesByCpu(postgres, ServerName, 1, as_of: now.ToString("o"))).RootElement;

            Assert.Equal("unavailable", answer.GetProperty("status").GetString());
            Assert.Equal("No query stats available for the specified time range.", answer.GetProperty("message").GetString());
        });
    }

    [Fact]
    public async Task QueryStats_SnapshotsWithoutADelta_KeepTheSnapshotAnswerEvenWhenTheCollectorRan()
    {
        await RunAsync(async (connection, postgres, now, ct) =>
        {
            await PlantRunAsync(connection, ct, "query_stats", now.AddMinutes(-20), "SUCCESS", rows: 1);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, sql_handle, plan_handle, query_text, delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, min_dop, max_dop, sample_interval_seconds)
                  VALUES ($1,$2,$3,$4,'StackOverflow','0xFIRST','0xPLANHASH','0xSQLH','0xPLANH','SELECT 1',0,0,0,0,1,1,0)",
                CollectionIdGenerator.Next(), now.AddMinutes(-20), ServerId, ServerName);

            var answer = JsonDocument.Parse(await DarlingMcpDataTools.GetTopQueriesByCpu(postgres, ServerName, 1, as_of: now.ToString("o"))).RootElement;

            Assert.Equal("empty", answer.GetProperty("status").GetString());
            Assert.Contains("none carries a measured delta", answer.GetProperty("message").GetString(), StringComparison.Ordinal);
            Assert.Equal(1, answer.GetProperty("hints").GetProperty("snapshots_in_window").GetInt64());
        });
    }

    [Fact]
    public async Task QueryStats_ADatabaseFilter_ClaimsOnlyThatDatabase()
    {
        await RunAsync(async (connection, postgres, now, ct) =>
        {
            await PlantRunAsync(connection, ct, "query_stats", now.AddMinutes(-10), "SUCCESS", rows: 0);

            var answer = JsonDocument.Parse(await DarlingMcpDataTools.GetTopQueriesByCpu(postgres, ServerName, 1, database_name: "StackOverflow", as_of: now.ToString("o"))).RootElement;

            Assert.Equal("empty", answer.GetProperty("status").GetString());
            Assert.Contains("stored no executed statements for database 'StackOverflow'", answer.GetProperty("message").GetString(), StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task PgTopQueries_RanAfterABaselineAndStoredNothing_IsEmpty_ButOneRunIsNotYetAMeasurement()
    {
        await RunAsync(async (connection, postgres, now, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = $2 WHERE server_id = $1", ServerId, MonitoredEngineKind.Postgres);

            /* The first run after a restart stores nothing because it has nothing to difference against. */
            await PlantRunAsync(connection, ct, "pg_statement_stats", now.AddMinutes(-10), "SUCCESS", rows: 0);
            var first = JsonDocument.Parse(await DarlingMcpPgStatementTools.GetPgTopQueries(postgres, ServerName, 1, as_of: now.ToString("o"))).RootElement;
            Assert.Equal("unavailable", first.GetProperty("status").GetString());

            await PlantRunAsync(connection, ct, "pg_statement_stats", now.AddMinutes(-5), "SUCCESS", rows: 0);
            var second = JsonDocument.Parse(await DarlingMcpPgStatementTools.GetPgTopQueries(postgres, ServerName, 1, as_of: now.ToString("o"))).RootElement;
            Assert.Equal("empty", second.GetProperty("status").GetString());
            Assert.Equal(2, second.GetProperty("hints").GetProperty("successful_runs_in_window").GetInt64());
            Assert.StartsWith($"pg_statement_stats ran 2 times in the 1 hour ending at {now:yyyy-MM-dd HH:mm} UTC", second.GetProperty("message").GetString(), StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task QueryStoreTop_RanSuccessfullyAndStoredNothing_IsEmpty_UnlessItsRowsWerePurged()
    {
        await RunAsync(async (connection, postgres, now, ct) =>
        {
            /* A run before the window does not count. */
            await PlantRunAsync(connection, ct, "query_store", now.AddHours(-5), "SUCCESS", rows: 0);
            var none = JsonDocument.Parse(await DarlingMcpDataTools.GetQueryStoreTop(postgres, ServerName, 1, as_of: now.ToString("o"))).RootElement;
            Assert.Equal("unavailable", none.GetProperty("status").GetString());

            await PlantRunAsync(connection, ct, "query_store", now.AddMinutes(-30), "SUCCESS", rows: 0);
            await PlantRunAsync(connection, ct, "query_store", now.AddMinutes(-15), "SUCCESS", rows: 0);
            var ran = JsonDocument.Parse(await DarlingMcpDataTools.GetQueryStoreTop(postgres, ServerName, 1, as_of: now.ToString("o"))).RootElement;
            Assert.Equal("empty", ran.GetProperty("status").GetString());
            Assert.StartsWith($"query_store ran 2 times in the 1 hour ending at {now:yyyy-MM-dd HH:mm} UTC and found no Query Store intervals to store.", ran.GetProperty("message").GetString(), StringComparison.Ordinal);
            Assert.Equal(2, ran.GetProperty("hints").GetProperty("successful_runs_in_window").GetInt64());

            /* #13018: past the raw tier's retention, runs that stored no row left nothing to purge, so they still show the part they watched. */
            var longWindow = (int)TimescaleSupport.RawRetentionSpan.TotalHours + 24;
            var beyond = JsonDocument.Parse(await DarlingMcpDataTools.GetQueryStoreTop(postgres, ServerName, longWindow, as_of: now.ToString("o"))).RootElement;
            var beyondMessage = beyond.GetProperty("message").GetString()!;
            Assert.Equal(("empty", beyondMessage), (beyond.GetProperty("status").GetString(), beyondMessage));
            Assert.Matches("Only .+ was watched", beyondMessage);

            /* The collection log outlives the raw rows: a run that stored rows, with none left, means they were purged. */
            await PlantRunAsync(connection, ct, "query_store", now.AddHours(-(longWindow - 5)), "SUCCESS", rows: 40);
            var purged = JsonDocument.Parse(await DarlingMcpDataTools.GetQueryStoreTop(postgres, ServerName, longWindow, as_of: now.ToString("o"))).RootElement;
            var purgedMessage = purged.GetProperty("message").GetString();
            Assert.Equal(("unavailable", purgedMessage), (purged.GetProperty("status").GetString(), purgedMessage));
        });
    }

    /// <summary>
    /// #9341: the collector's runs stored rows, but the one interval they hold started before the window (an hourly interval still
    /// open). The ranking places a window by each interval's start, so it is empty, and "found no intervals to store" is false:
    /// rows were collected. The answer names the rows and says the window holds no interval yet, with and without a database filter.
    /// </summary>
    [Fact]
    public async Task QueryStoreTop_RunsStoredRowsButNoIntervalStartedInTheWindow_SaysRowsWereCollected()
    {
        await RunAsync(async (connection, postgres, now, ct) =>
        {
            await PlantRunAsync(connection, ct, "query_store", now.AddMinutes(-40), "SUCCESS", rows: 22);
            await PlantRunAsync(connection, ct, "query_store", now.AddMinutes(-10), "SUCCESS", rows: 233);
            await PlantOpenIntervalAsync(connection, ct, now);

            foreach (var database in new string?[] { null, "StackOverflow" })
            {
                var answer = JsonDocument.Parse(await DarlingMcpDataTools.GetQueryStoreTop(postgres, ServerName, 1, database_name: database, as_of: now.ToString("o"))).RootElement;

                Assert.Equal("empty", answer.GetProperty("status").GetString());
                var hints = answer.GetProperty("hints");
                Assert.Equal(2, hints.GetProperty("successful_runs_in_window").GetInt64());
                Assert.Equal(255, hints.GetProperty("rows_collected_in_window").GetInt64());
                Assert.DoesNotContain("found no", answer.GetProperty("message").GetString(), StringComparison.Ordinal);
            }
        });
    }

    /// <summary>#9341: the same answer when the interval table serves the database-filtered read (the filter has no minimum window, so it
    /// asks the gate), which used to fall through to "unavailable" because only the raw tier was allowed to say the collector ran.</summary>
    [Fact]
    public async Task QueryStoreTop_AFilteredReadServedByTheIntervalTable_SaysRowsWereCollected()
    {
        await RunAsync(async (connection, postgres, now, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO collect.query_store_interval_wide_coverage (server_id, filled_since, applied_through) VALUES ($1, $2, $2)",
                ServerId, now.AddDays(-30));
            await PlantRunAsync(connection, ct, "query_store", now.AddMinutes(-10), "SUCCESS", rows: 255);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collect.query_store_interval_wide
                  (collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
                   query_hash, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads, avg_logical_io_writes, avg_physical_io_reads,
                   avg_rowcount, query_plan_hash, runtime_stats_interval_id, interval_start_time_utc)
                  VALUES ($2, $1, 'StackOverflow', 1, 1, 'Regular', $4, $2, 'h1', 10, 1000, 5, 5, 5, 5, 5, 'ph', 1, $3)",
                ServerId, now.AddMinutes(-10), now.AddMinutes(-90), now.AddDays(-5));

            /* The same read the tool makes: the gate must plan the interval table for this window, or this test would pass on the raw tier. The
               interval's first execution is days old (the table's own floor), so the gate's purge-edge clause lets the table through. */
            var reach = await DarlingDataReader.GetQueryStoreTopWithReachAsync(
                postgres, ServerId, now.AddHours(-1), now, 2, DatabaseFilter.One("StackOverflow"), null, null, ct);
            Assert.NotNull(reach.Table);

            var answer = JsonDocument.Parse(await DarlingMcpDataTools.GetQueryStoreTop(postgres, ServerName, 1, database_name: "StackOverflow", as_of: now.ToString("o"))).RootElement;

            Assert.Equal("empty", answer.GetProperty("status").GetString());
            Assert.Equal(255, answer.GetProperty("hints").GetProperty("rows_collected_in_window").GetInt64());
        });
    }

    /// <summary>One raw Query Store row, collected inside the window by an interval that started 90 minutes before it ends.</summary>
    private static Task PlantOpenIntervalAsync(NpgsqlConnection connection, CancellationToken ct, DateTime now) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collect.query_store_stats
                  (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc,
                   first_execution_time, last_execution_time, query_hash, execution_count, avg_duration_us, avg_cpu_time_us,
                   is_forced_plan, runtime_stats_interval_id, interval_start_time_utc, query_text)
              VALUES ($1, $2, $3, $4, 'StackOverflow', 1, 1, 'Regular', $5, $2, 'h1', 10, 1000, 5, FALSE, 1, $5, 'SELECT 1')",
            CollectionIdGenerator.Next(), now.AddMinutes(-10), ServerId, ServerName, now.AddMinutes(-90));

    /* #7442: a reply that counts the collector's runs in the window is not a window the store holds no collection for. The probe finds no
       row because the runs stored none, and the note that says so contradicted the sentence beside it. A first run within the slack of
       the start is not truncated, and its window starts at that run. */
    private static void AssertCovered(JsonElement answer, DateTime firstRun)
    {
        var hints = answer.GetProperty("hints");
        Assert.Equal(McpHelpers.FormatEffectiveStart(firstRun), hints.GetProperty("effective_start").GetString());
        Assert.False(hints.GetProperty("window_truncated").GetBoolean());
        Assert.Equal(JsonValueKind.Null, hints.GetProperty("truncation_note").ValueKind);
    }

    private static void AssertNotCovered(JsonElement answer, string note)
    {
        var hints = answer.GetProperty("hints");
        Assert.Equal(JsonValueKind.Null, hints.GetProperty("effective_start").ValueKind);
        Assert.True(hints.GetProperty("window_truncated").GetBoolean());
        Assert.StartsWith(note, hints.GetProperty("truncation_note").GetString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task QueryStats_RanInTheWindow_CarriesTheCoveredWindowNote_AndNoRunKeepsTheNote()
    {
        await RunAsync(async (connection, postgres, now, ct) =>
        {
            /* No run in the window: the note is true here. */
            var none = JsonDocument.Parse(await DarlingMcpDataTools.GetTopQueriesByCpu(postgres, ServerName, 1, as_of: now.ToString("o"))).RootElement;
            Assert.Equal("unavailable", none.GetProperty("status").GetString());
            Assert.Equal("not_watched", none.GetProperty("hints").GetProperty("window_state").GetString());
            AssertNotCovered(none, "The query_stats collector did not run in this range");

            await PlantRunsAsync(connection, ct, "query_stats", now, 55, 0, 5);
            var ran = JsonDocument.Parse(await DarlingMcpDataTools.GetTopQueriesByCpu(postgres, ServerName, 1, as_of: now.ToString("o"))).RootElement;
            Assert.Equal("empty", ran.GetProperty("status").GetString());
            Assert.Equal(12, ran.GetProperty("hints").GetProperty("successful_runs_in_window").GetInt64());
            AssertCovered(ran, now.AddMinutes(-55));
        });
    }

    [Fact]
    public async Task QueryStoreTop_RanInTheWindow_CarriesTheCoveredWindowNote()
    {
        await RunAsync(async (connection, postgres, now, ct) =>
        {
            await PlantRunsAsync(connection, ct, "query_store", now, 55, 0, 5);
            var ran = JsonDocument.Parse(await DarlingMcpDataTools.GetQueryStoreTop(postgres, ServerName, 1, as_of: now.ToString("o"))).RootElement;
            Assert.Equal("empty", ran.GetProperty("status").GetString());
            Assert.Equal(12, ran.GetProperty("hints").GetProperty("successful_runs_in_window").GetInt64());
            AssertCovered(ran, now.AddMinutes(-55));
        });
    }

    [Fact]
    public async Task TopProcedures_RanInTheWindow_CarriesTheCoveredWindowNote_AndNoRunKeepsTheNote()
    {
        await RunAsync(async (connection, postgres, now, ct) =>
        {
            /* Two runs, both before the window: the collector is not new, but it did not look at this window. */
            await PlantRunAsync(connection, ct, "procedure_stats", now.AddHours(-5), "SUCCESS", rows: 0);
            await PlantRunAsync(connection, ct, "procedure_stats", now.AddHours(-4), "SUCCESS", rows: 0);
            var none = JsonDocument.Parse(await DarlingMcpDataTools.GetTopProceduresByCpu(postgres, ServerName, 1, as_of: now.ToString("o"))).RootElement;
            Assert.Equal("unavailable", none.GetProperty("status").GetString());
            AssertNotCovered(none, "The procedure_stats collector did not run in this range");

            await PlantRunsAsync(connection, ct, "procedure_stats", now, 55, 0, 5);
            var ran = JsonDocument.Parse(await DarlingMcpDataTools.GetTopProceduresByCpu(postgres, ServerName, 1, as_of: now.ToString("o"))).RootElement;
            Assert.Equal("empty", ran.GetProperty("status").GetString());
            AssertCovered(ran, now.AddHours(-1));
        });
    }

    /* #7442: a run in the window does not show when collection began. A server registered 30 minutes ago and asked for 24 hours has a
       first run 30 minutes ago, so the window is cut short and starts at that run. A first run within the 90-minute slack of the start is
       still a covered window, which the one-hour tests above cannot tell apart from the truncated one. */
    private static void AssertTruncatedAt(JsonElement answer, DateTime firstRun)
    {
        var hints = answer.GetProperty("hints");
        Assert.Equal(McpHelpers.FormatEffectiveStart(firstRun), hints.GetProperty("effective_start").GetString());
        Assert.True(hints.GetProperty("window_truncated").GetBoolean());
        var note = hints.GetProperty("truncation_note").GetString();
        Assert.StartsWith("Only ", note, StringComparison.Ordinal);
        Assert.Contains(" was watched, and nothing was found in it.", note, StringComparison.Ordinal);
        Assert.DoesNotContain("holds no collection", note, StringComparison.Ordinal);
    }

    [Fact]
    public async Task QueryStats_LongWindow_FirstRunThirtyMinutesAgo_IsTruncatedAtThatRun()
    {
        await RunAsync(async (connection, postgres, now, ct) =>
        {
            var firstRun = now.AddMinutes(-30);
            await PlantRunAsync(connection, ct, "query_stats", firstRun, "SUCCESS", rows: 0);
            var ran = JsonDocument.Parse(await DarlingMcpDataTools.GetTopQueriesByCpu(postgres, ServerName, 24, as_of: now.ToString("o"))).RootElement;
            Assert.Equal("empty", ran.GetProperty("status").GetString());
            Assert.Equal(1, ran.GetProperty("hints").GetProperty("successful_runs_in_window").GetInt64());
            AssertTruncatedAt(ran, firstRun);
        });
    }

    [Fact]
    public async Task QueryStoreTop_LongWindow_FirstRunThirtyMinutesAgo_IsTruncatedAtThatRun()
    {
        await RunAsync(async (connection, postgres, now, ct) =>
        {
            var firstRun = now.AddMinutes(-30);
            await PlantRunAsync(connection, ct, "query_store", firstRun, "SUCCESS", rows: 0);
            var ran = JsonDocument.Parse(await DarlingMcpDataTools.GetQueryStoreTop(postgres, ServerName, 24, as_of: now.ToString("o"))).RootElement;
            Assert.Equal("empty", ran.GetProperty("status").GetString());
            Assert.Equal(1, ran.GetProperty("hints").GetProperty("successful_runs_in_window").GetInt64());
            AssertTruncatedAt(ran, firstRun);
        });
    }

    [Fact]
    public async Task LongWindow_FirstRunWithinTheSlackOfTheStart_IsCovered_ForBothTools()
    {
        await RunAsync(async (connection, postgres, now, ct) =>
        {
            var start = now.AddHours(-24);
            await PlantRunsAsync(connection, ct, "query_stats", now, 23 * 60, 0, 30);
            await PlantRunsAsync(connection, ct, "query_store", now, 23 * 60, 0, 30);
            /* A server with no recent collection at all answers offline; an unrelated collector's recent run keeps it online. */
            await PlantRunAsync(connection, ct, "wait_stats", now.AddMinutes(-3), "SUCCESS", rows: 5);

            var stats = JsonDocument.Parse(await DarlingMcpDataTools.GetTopQueriesByCpu(postgres, ServerName, 24, as_of: now.ToString("o"))).RootElement;
            Assert.True(stats.GetProperty("status").GetString() == "empty", stats.ToString());
            AssertCovered(stats, start.AddMinutes(60));

            var store = JsonDocument.Parse(await DarlingMcpDataTools.GetQueryStoreTop(postgres, ServerName, 24, as_of: now.ToString("o"))).RootElement;
            Assert.True(store.GetProperty("status").GetString() == "empty", store.ToString());
            AssertCovered(store, start.AddMinutes(60));
        });
    }

    /// <summary>#12948: a "ran and found nothing" answer keeps its all-clear words only when the runs reach both ends of the range.</summary>
    [Theory]
    [InlineData("query_stats", "SUCCESS", 0, "all_clear")]
    [InlineData("query_stats", "SUCCESS", 35, "partly_watched")]
    [InlineData("query_stats", "ERROR", 0, "every_run_failed")]
    [InlineData("query_store", "SUCCESS", 0, "all_clear")]
    [InlineData("query_store", "SUCCESS", 35, "partly_watched")]
    [InlineData("query_store", "ERROR", 0, "every_run_failed")]
    [InlineData("pg_statement_stats", "SUCCESS", 0, "all_clear")]
    [InlineData("pg_statement_stats", "SUCCESS", 35, "partly_watched")]
    [InlineData("pg_statement_stats", "ERROR", 0, "every_run_failed")]
    [InlineData("procedure_stats", "SUCCESS", 0, "all_clear")]
    [InlineData("procedure_stats", "SUCCESS", 35, "partly_watched")]
    [InlineData("procedure_stats", "ERROR", 0, "every_run_failed")]
    [InlineData("statement detail", "SUCCESS", 0, "all_clear")]
    [InlineData("statement detail", "SUCCESS", 35, "partly_watched")]
    [InlineData("statement detail", "ERROR", 0, "every_run_failed")]
    public async Task AnEmptyAnswer_IsAnAllClearOnlyWhenTheRangeWasWatchedToItsEnd(string place, string runStatus, int newestMinutesAgo, string state)
    {
        await RunAsync(async (connection, postgres, now, ct) =>
        {
            var detail = place == "statement detail";
            var collector = detail ? "pg_statement_stats" : place;
            if (collector == "pg_statement_stats")
            {
                await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = $2 WHERE server_id = $1", ServerId, MonitoredEngineKind.Postgres);
            }

            /* Another collector's recent run keeps the server online, and two old runs give the delta collectors their baseline. */
            await PlantRunAsync(connection, ct, "wait_stats", now.AddMinutes(-1), "SUCCESS", rows: 5);
            await PlantRunsAsync(connection, ct, collector, now, 300, 240, 60);
            await PlantRunsAsync(connection, ct, collector, now, 55, newestMinutesAgo, 5, runStatus);

            var asOf = now.ToString("o");
            string status, message;
            JsonElement hints = default;
            if (detail)
            {
                (status, message) = (await DarlingMcpPgStatementTools.QueryDetailGateAsync(postgres, ServerId, ServerName, collector, now.AddHours(-1), now, 1, ct))!.Value;
            }
            else
            {
                var answer = JsonDocument.Parse(collector switch
                {
                    "query_stats" => await DarlingMcpDataTools.GetTopQueriesByCpu(postgres, ServerName, 1, as_of: asOf),
                    "query_store" => await DarlingMcpDataTools.GetQueryStoreTop(postgres, ServerName, 1, as_of: asOf),
                    "procedure_stats" => await DarlingMcpDataTools.GetTopProceduresByCpu(postgres, ServerName, 1, as_of: asOf),
                    _ => await DarlingMcpPgStatementTools.GetPgTopQueries(postgres, ServerName, 1, as_of: asOf),
                }).RootElement;
                status = answer.GetProperty("status").GetString()!;
                message = answer.GetProperty("message").GetString()!;
                answer.TryGetProperty("hints", out hints);
            }

            Assert.Equal(state == "every_run_failed" ? "unavailable" : "empty", status);
            Assert.Equal(state == "partly_watched", message.Contains(" was watched, and nothing was found in it.", StringComparison.Ordinal));
            if (collector == "procedure_stats")
            {
                Assert.Equal(state == "all_clear", message.EndsWith("in the window and recorded nothing for it.", StringComparison.Ordinal));
            }
            else
            {
                Assert.Equal(state == "all_clear", message.Contains("This is not a collection gap", StringComparison.Ordinal));
            }

            /* The hints of the pages that carry the window floor name the same state. */
            if (collector == "procedure_stats" || (state != "every_run_failed" && collector is "query_stats" or "query_store"))
            {
                Assert.Equal(state, hints.GetProperty("window_state").GetString());
                Assert.Equal(state == "partly_watched", hints.GetProperty("effective_end").ValueKind == JsonValueKind.String);
                Assert.Equal(state != "all_clear", hints.GetProperty("window_truncated").GetBoolean());
            }
        });
    }

    /// <summary>
    /// #13305: the web Compare grid over an earlier window the service answers with no rows. The notice carries the line an empty panel shows for the same
    /// reply, the page draws no comparison row, and this window's own empty answer gets no notice. The replies come from the web route, whose wrapper names the added date.
    /// </summary>
    [Fact]
    public async Task AnEarlierWindowWithNoRows_SaysWhyOnTheComparePage_ForEachReasonTheServiceGives()
    {
        await RunAsync(async (connection, postgres, now, ct) =>
        {
            (string Kind, string Read, string Collector)[] grids =
                [("queries", "get_top_queries_by_cpu", "query_stats"), ("procedures", "get_top_procedures_by_cpu", "procedure_stats"), ("querystore", "get_query_store_top", "query_store")];
            /* Each state has a one hour window of its own that ends at its time. Another collector ran in each after the server was added. In the newest one
               every collector stops before the end, so the server is offline there. */
            (string State, DateTime End, string? Runs, int Rows)[] states =
            [
                ("added later", now.AddDays(-70), null, 0),
                ("purged", now.AddDays(-20), "SUCCESS", 40),
                ("not watched", now.AddDays(-3), null, 0),
                ("failed", now.AddDays(-2), "ERROR", 0),
                ("quiet", now.AddDays(-1), "SUCCESS", 0),
                ("offline", now, "SUCCESS", 0),
            ];
            foreach (var (state, end, runs, rows) in states)
            {
                for (var minutes = 90; state != "added later" && minutes >= (state == "offline" ? 45 : 0); minutes -= 5)
                {
                    await PlantRunAsync(connection, ct, "wait_stats", end.AddMinutes(-minutes), "SUCCESS", rows: 5);
                    foreach (var (_, _, collector) in runs is null ? [] : grids)
                    {
                        await PlantRunAsync(connection, ct, collector, end.AddMinutes(-minutes), runs!, rows);
                    }
                }
            }

            var pages = (await ComparePagesAsync(postgres, ServerName,
                grids.SelectMany(g => states.Select(s => (g.Kind + ": " + s.State, g.Kind, g.Read, s.End))), ct)).Pages;
            foreach (var (kind, _, _) in grids)
            {
                var lines = new List<string>();
                foreach (var (state, _, _, _) in states)
                {
                    var page = pages.GetProperty(kind + ": " + state);
                    var panel = page.GetProperty("panel").GetString();
                    var notice = page.GetProperty("notice").GetString();
                    Assert.False(string.IsNullOrEmpty(panel), kind + ": " + state);
                    Assert.True(notice!.Contains(panel!.TrimEnd('.'), StringComparison.Ordinal), $"{kind}, {state}: the notice says '{notice}', an empty panel says '{panel}'");
                    Assert.Empty(page.GetProperty("cells").EnumerateArray());
                    if (state == "added later")
                    {
                        Assert.Equal(2, page.GetProperty("more").GetString()!.Split("server was added").Length);
                    }

                    /* A reply that says only "nothing was collected" does not tell a failed run from none. */
                    if (state != "failed")
                    {
                        lines.Add(notice!);
                    }

                    var own = pages.GetProperty(kind + ": " + state + ", this window");
                    Assert.Equal(JsonValueKind.Null, own.GetProperty("notice").ValueKind);
                    Assert.Empty(own.GetProperty("cells").EnumerateArray());
                }

                Assert.Equal(lines.Count, lines.Distinct(StringComparer.Ordinal).Count());
            }
        });
    }

    /// <summary>#13750: a range older than the run history says so in all three top panels of the web page, and no answer calls the collector new.</summary>
    [Fact]
    public async Task ARangeOlderThanTheRunHistory_SaysSoInEachTopPanel()
    {
        await RunAsync(async (connection, postgres, now, ct) =>
        {
            foreach (var collector in new[] { "wait_stats", "query_stats", "procedure_stats", "query_store" })
            {
                await PlantRunsAsync(connection, ct, collector, now, 120, 0, 5);
            }

            /* A server with Query Store history outside the range, which is what makes that answer name its history. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collect.query_store_stats (collection_id, server_id, server_name, collection_time, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time, execution_count, avg_duration_us, avg_cpu_time_us, runtime_stats_interval_id, interval_start_time_utc)
                  VALUES (1, $1, $2, $3, 'AppDb', 1, 1, 'Regular', $3, $3, 1, 100, 100, 1, $3)",
                ServerId, ServerName, DarlingMcpTestData.Naive(now.AddHours(-1)));

            /* The run log keeps 60 days, and the server is older than the range. */
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET created_date = $2 WHERE server_id = $1", ServerId, DarlingMcpTestData.Naive(now.AddDays(-100)));
            var end = now.AddDays(-DarlingRetentionHorizons.CollectionLogRetentionDays - 10);
            var (pages, replies) = await ComparePagesAsync(postgres, ServerName,
                [("queries", "queries", "get_top_queries_by_cpu", end), ("procedures", "procedures", "get_top_procedures_by_cpu", end), ("querystore", "querystore", "get_query_store_top", end)], ct);
            foreach (var (name, reply) in replies)
            {
                Assert.Equal("not_held", JsonDocument.Parse(reply).RootElement.GetProperty("hints").GetProperty("window_state").GetString());
                Assert.DoesNotContain("not yet", reply, StringComparison.Ordinal);
                Assert.StartsWith("The run history no longer covers this range", pages.GetProperty(name).GetProperty("panel").GetString(), StringComparison.Ordinal);
            }
        });
    }

    /// <summary>
    /// #13305: each one hour window's reply from the web route, and the Compare page the harness draws for it: as the earlier window's reply under the case's name,
    /// and as this window's under the name with ", this window".
    /// </summary>
    internal static async Task<(JsonElement Pages, Dictionary<string, string> Replies)> ComparePagesAsync(
        NpgsqlDataSource postgres, string server, IEnumerable<(string Name, string Kind, string Read, DateTime End)> windows, CancellationToken ct)
    {
        var builder = WebApplication.CreateBuilder(new WebApplicationOptions
        {
            ContentRootPath = Path.Combine(RepoFile.Root, "Darling", "PerformanceMonitor.Darling.Service"),
            WebRootPath = "wwwroot",
        });
        builder.WebHost.UseTestServer();
        builder.Logging.ClearProviders();
        builder.Services.AddSingleton(postgres);
        await using var app = builder.Build();
        FixedJudgeSweep.UseForNextMapAll();
        DarlingWebEndpoints.MapAll(app, postgres, new CollectorRuntimeState(), new CapturingTestLogger());
        await app.StartAsync(ct);
        using var client = app.GetTestClient();

        var cases = new List<object>();
        var replies = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var (name, kind, read, end) in windows)
        {
            var reply = await client.GetStringAsync(
                $"/api/read/{read}?server={server}&hours=1&top=100&with_window_end=true{(kind == "procedures" ? "" : "&by_query=true")}&as_of={Uri.EscapeDataString(end.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture))}", ct);
            replies[name] = reply;
            cases.Add(new { name, kind, reply });
            cases.Add(new { name = name + ", this window", kind, reply, side = "now" });
        }

        var file = Path.GetTempFileName();
        try
        {
            await File.WriteAllTextAsync(file, JsonSerializer.Serialize(cases), ct);
            return (WebTopCompareBehaviourTests.RunHarness(file), replies);
        }
        finally
        {
            File.Delete(file);
        }
    }

    private static async Task RunAsync(Func<NpgsqlConnection, NpgsqlDataSource, DateTime, CancellationToken, Task> body)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live collector-ran-empty test.");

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
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET created_date = $2 WHERE server_id = $1", ServerId, DarlingMcpTestData.Naive(DateTime.UtcNow.AddDays(-60)));
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-2);
            await body(connection, postgres, now, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static async Task PlantRunsAsync(NpgsqlConnection connection, CancellationToken ct, string collector, DateTime end, int oldestMinutes, int newestMinutes, int everyMinutes, string status = "SUCCESS")
    {
        for (var minutes = oldestMinutes; minutes >= newestMinutes; minutes -= everyMinutes)
        {
            await PlantRunAsync(connection, ct, collector, end.AddMinutes(-minutes), status, rows: 0);
        }
    }

    private static Task PlantRunAsync(NpgsqlConnection connection, CancellationToken ct, string collector, DateTime at, string status, int rows) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms)
              VALUES ($1, $2, $3, $4, $5, 120, $6, NULL, $7, 90, 30)",
            CollectionIdGenerator.Next(), ServerId, ServerName, collector, at, status, rows);

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM query_stats WHERE server_id = {ServerId}; DELETE FROM collect.query_store_stats WHERE server_id = {ServerId}; DELETE FROM collect.query_store_interval_wide WHERE server_id = {ServerId}; DELETE FROM collect.query_store_interval_wide_coverage WHERE server_id = {ServerId}; DELETE FROM collection_log WHERE server_id = {ServerId}; DELETE FROM servers WHERE server_id = {ServerId};", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
