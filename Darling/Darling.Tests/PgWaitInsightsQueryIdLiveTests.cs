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
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12055: the Performance Insights waits are joined to the statement stats by queryid. <c>sql_db_id</c> is the engine's own statement id, so a plain decimal (positive or
/// negative) IS the <c>pg_stat_statements</c> queryid. Each case seeds the stored rows and reads them back through the reader, the MCP tool and the query detail read.
/// </summary>
[Collection("live-postgres")]
public sealed class PgWaitInsightsQueryIdLiveTests
{
    private const int ServerId = -120552;
    private const string ServerName = "pi-queryid";
    private const long Positive = 4417;
    private const long Negative = -8800221133445566778;
    private const long Absent = 99001;
    private const string OrdersText = "SELECT * FROM orders WHERE id = ?";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task RunAsync(Func<NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task> body)
    {
        var baseConnectionString = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the Performance Insights queryid tests.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = $2 WHERE server_id = $1", ServerId, MonitoredEngineKind.Postgres);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            await body(connection, postgres, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>One stored Performance Insights row of the 300-second window ending at <paramref name="at"/>: sessions times 300 session-seconds.</summary>
    private static Task SeedWaitAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime at, string sqlId, string? dbId, string? text, string eventType, string wait, double sessions) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collect.pg_wait_insights
                  (collection_id, collection_time, server_id, server_name, window_start, window_end, sql_id, sql_db_id, sql_text, wait_event_type, wait_event, active_sessions)
              VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName,
            DarlingMcpTestData.Naive(at.AddMinutes(-5)), DarlingMcpTestData.Naive(at), sqlId, dbId, text, eventType, wait, sessions);

    private static Task SeedStatsAsync(NpgsqlConnection connection, CancellationToken ct, DateTime at, long queryId, long deltaCalls, long deltaMs) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO pg_statement_stats
                  (collection_id, collection_time, server_id, server_name, queryid, database_id, user_id, toplevel,
                   calls, total_exec_time_ms, delta_calls, delta_total_exec_time_ms, delta_rows)
              VALUES ($1, $2, $3, $4, $5, 1, 10, TRUE, $6, $7, $6, $7, 0)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, queryId, deltaCalls, deltaMs);

    private static async Task SeedAsync(NpgsqlConnection connection, CancellationToken ct, DateTime at)
    {
        /* A positive decimal, a negative decimal and a synthetic id that carry waits, a decimal the stats never held, and the service's own sleep with a decimal id that DOES have stats. */
        await SeedWaitAsync(connection, ct, at, "S-POS", Positive.ToString(CultureInfo.InvariantCulture), OrdersText, "CPU", "CPU", 1.0);
        await SeedWaitAsync(connection, ct, at, "S-NEG", Negative.ToString(CultureInfo.InvariantCulture), "UPDATE stock SET qty = ?", "IO", "DataFileRead", 0.8);
        await SeedWaitAsync(connection, ct, at, "S-SYN", "pi-4a5b6c", "DELETE FROM audit WHERE ts < ?", "Lock", "transactionid", 0.6);
        await SeedWaitAsync(connection, ct, at, "S-GONE", Absent.ToString(CultureInfo.InvariantCulture), "SELECT 1 FROM gone WHERE x = ?", "CPU", "CPU", 0.4);
        await SeedWaitAsync(connection, ct, at, "S-OWN", "7777", "SELECT pg_sleep(?)\n" + PgOwnStatement.Marker, "Timeout", "PgSleep", 2.0);
        await SeedWaitAsync(connection, ct, at.AddMinutes(-30), "S-POS", Positive.ToString(CultureInfo.InvariantCulture), OrdersText, "IO", "DataFileRead", 0.5);

        await SeedStatsAsync(connection, ct, at.AddMinutes(-4), Positive, 120, 3600);
        await SeedStatsAsync(connection, ct, at.AddMinutes(-9), Positive, 30, 900);
        await SeedStatsAsync(connection, ct, at.AddMinutes(-4), Negative, 7, 70);
        await SeedStatsAsync(connection, ct, at.AddMinutes(-4), 7777, 5000, 1);
    }

    [Fact]
    public async Task ADecimalId_JoinsAndCarriesCalls_ANegativeOneJoins_ASyntheticOneAndAnAbsentOneCarryNull()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var at = DateTime.UtcNow.AddMinutes(-10);
            await SeedAsync(connection, ct, at);

            var page = await DarlingPgWaitSamplingReader.GetPgWaitInsightsPageAsync(postgres, ServerId, at.AddHours(-1), at.AddHours(1), 20, ct);
            DarlingPgWaitSamplingReader.PgWaitInsightsRow Row(string sqlId, string wait) => page.Rows.Single(r => r.SqlId == sqlId && r.Event == wait);

            var positive = Row("S-POS", "CPU");
            Assert.Equal(Positive, positive.QueryId);
            Assert.Equal(150, positive.Calls);
            Assert.Equal(4500, positive.TotalExecMs);
            Assert.Equal(Positive, Row("S-POS", "DataFileRead").QueryId);
            Assert.Equal(150, Row("S-POS", "DataFileRead").Calls);

            var negative = Row("S-NEG", "DataFileRead");
            Assert.Equal(Negative, negative.QueryId);
            Assert.Equal(7, negative.Calls);
            Assert.Equal(70, negative.TotalExecMs);

            var synthetic = Row("S-SYN", "transactionid");
            Assert.Null(synthetic.QueryId);
            Assert.Null(synthetic.Calls);
            Assert.Null(synthetic.TotalExecMs);

            var absent = Row("S-GONE", "CPU");
            Assert.Equal(Absent, absent.QueryId);
            Assert.Null(absent.Calls);
            Assert.Null(absent.TotalExecMs);
        });
    }

    [Fact]
    public async Task TheServicesOwnStatement_StaysOutEvenWithAStatsRow_AndTheTotalIsUnchanged()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var at = DateTime.UtcNow.AddMinutes(-10);
            await SeedAsync(connection, ct, at);

            var page = await DarlingPgWaitSamplingReader.GetPgWaitInsightsPageAsync(postgres, ServerId, at.AddHours(-1), at.AddHours(1), 20, ct);
            Assert.DoesNotContain(page.Rows, r => r.SqlId == "S-OWN");
            Assert.Equal(5, page.Rows.Count);
            /* (1.0 + 0.8 + 0.6 + 0.4 + 0.5) = 3.3 sessions times 300 seconds. */
            Assert.Equal(990.0, page.WindowTotalSessionSeconds, 3);
        });
    }

    [Fact]
    public async Task TheToolAnswer_CarriesQueryidAsAString_AndNullFiguresAreNullNotZero()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var at = DateTime.UtcNow.AddMinutes(-10);
            await SeedAsync(connection, ct, at);

            var json = JsonDocument.Parse(await DarlingMcpPgWaitSamplingTools.GetPgWaitSampling(postgres, ServerName, hours_back: 2, limit: 20, cancellationToken: ct)).RootElement;
            Assert.Equal("performance_insights", json.GetProperty("source").GetString());
            var waits = json.GetProperty("waits").EnumerateArray().ToList();
            JsonElement Wait(string id, string wait) => waits.Single(w => w.GetProperty("statement_id").GetString() == id && w.GetProperty("wait_event").GetString() == wait);

            Assert.Equal(Negative.ToString(CultureInfo.InvariantCulture), Wait("S-NEG", "DataFileRead").GetProperty("queryid").GetString());
            Assert.Equal(7, Wait("S-NEG", "DataFileRead").GetProperty("calls").GetInt64());
            Assert.Equal(150, Wait("S-POS", "CPU").GetProperty("calls").GetInt64());
            Assert.Equal(4500, Wait("S-POS", "CPU").GetProperty("total_exec_ms").GetInt64());

            var synthetic = Wait("S-SYN", "transactionid");
            Assert.Equal(JsonValueKind.Null, synthetic.GetProperty("queryid").ValueKind);
            Assert.Equal(JsonValueKind.Null, synthetic.GetProperty("calls").ValueKind);
            Assert.Equal(JsonValueKind.Null, synthetic.GetProperty("total_exec_ms").ValueKind);

            var absent = Wait("S-GONE", "CPU");
            Assert.Equal(Absent.ToString(CultureInfo.InvariantCulture), absent.GetProperty("queryid").GetString());
            Assert.Equal(JsonValueKind.Null, absent.GetProperty("calls").ValueKind);
            Assert.Equal(JsonValueKind.Null, absent.GetProperty("total_exec_ms").ValueKind);
            Assert.DoesNotContain("not joined", json.GetProperty("note").GetString());
        });
    }

    [Fact]
    public async Task ADecimalPastTheBigintRange_HasNoQueryid_AndDoesNotFailTheRead()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var at = DateTime.UtcNow.AddMinutes(-10);
            await SeedWaitAsync(connection, ct, at, "S-BIG", "99999999999999999999", "SELECT big", "CPU", "CPU", 1.0);
            await SeedWaitAsync(connection, ct, at, "S-OK", "12", "SELECT ok", "CPU", "CPU", 0.5);

            var page = await DarlingPgWaitSamplingReader.GetPgWaitInsightsPageAsync(postgres, ServerId, at.AddHours(-1), at.AddHours(1), 20, ct);
            Assert.Null(page.Rows.Single(r => r.SqlId == "S-BIG").QueryId);
            Assert.Equal(12, page.Rows.Single(r => r.SqlId == "S-OK").QueryId);
        });
    }

    [Fact]
    public async Task TheQueryDetailWaitsPart_IsOkWithTheEvents_EmptyForAnIdWithNoRows_AndNotCollectedWhenTheGateSaysSo()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var now = DateTime.UtcNow;
            var at = now.AddMinutes(-10);
            await SeedAsync(connection, ct, at);

            static Task<(string Status, string Message)?> NoGate(string collector, CancellationToken token) => Task.FromResult<(string Status, string Message)?>(null);

            var ok = await PgQueryDetailRead.ReadAsync(postgres, ServerId, Positive, null, now.AddHours(-2), now, 5, NoGate, null, ct);
            Assert.NotNull(ok.InsightsWaits);
            Assert.Equal(PgQueryDetailStatus.Ok, ok.InsightsWaits.Status);
            var events = ok.InsightsWaits.Value!.Events;
            Assert.Equal(2, events.Count);
            Assert.Equal("CPU", events[0].Event);
            Assert.Equal(300.0, events[0].SessionSeconds, 3);
            Assert.Equal("DataFileRead", events[1].Event);
            Assert.Equal(150.0, events[1].SessionSeconds, 3);
            Assert.Equal(450.0, ok.InsightsWaits.Value.SessionSeconds, 3);
            Assert.False(ok.InsightsWaits.Value.Truncated);

            var negative = await PgQueryDetailRead.ReadAsync(postgres, ServerId, Negative, null, now.AddHours(-2), now, 5, NoGate, null, ct);
            Assert.Equal(PgQueryDetailStatus.Ok, negative.InsightsWaits!.Status);

            var empty = await PgQueryDetailRead.ReadAsync(postgres, ServerId, 123456, null, now.AddHours(-2), now, 5, NoGate, null, ct);
            Assert.Equal(PgQueryDetailStatus.Empty, empty.InsightsWaits!.Status);

            var asked = new List<string>();
            var notCollected = await PgQueryDetailRead.ReadAsync(postgres, ServerId, 123456, null, now.AddHours(-2), now, 5,
                (collector, _) =>
                {
                    asked.Add(collector);
                    return Task.FromResult<(string Status, string Message)?>(collector == "pg_wait_insights" ? (PgQueryDetailStatus.NotCollected, "No Performance Insights collector on this target.") : null);
                }, null, ct);
            Assert.Equal(PgQueryDetailStatus.NotCollected, notCollected.InsightsWaits!.Status);
            Assert.Contains("pg_wait_insights", asked);

            var json = JsonDocument.Parse(DarlingMcpPgStatementTools.BuildQueryDetailJson(ServerName, 2, ok)).RootElement.GetProperty("insights_waits");
            Assert.Equal("ok", json.GetProperty("status").GetString());
            Assert.Equal(2, json.GetProperty("events").GetArrayLength());
        });
    }

    /// <summary>#12055 review: the share of an event is over the statement's whole load in the window, never over the 20 events the page lists.</summary>
    [Fact]
    public async Task AStatementWithMoreEventsThanTheCap_SharesAreOverTheWholeLoad_AndTheAnswerSaysTruncated()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            const long many = 5150;
            var now = DateTime.UtcNow;
            var at = now.AddMinutes(-10);
            var eventCount = DarlingPgWaitSamplingReader.InsightsEventsPerQuery + 5;
            double allSeconds = 0;
            for (var i = 0; i < eventCount; i++)
            {
                var sessions = 1.0 + (i * 0.1);
                allSeconds += sessions * 300;
                await SeedWaitAsync(connection, ct, at, "S-MANY", many.ToString(CultureInfo.InvariantCulture), "SELECT 1 FROM many WHERE x = ?", "IO", "Ev" + i.ToString("00", CultureInfo.InvariantCulture), sessions);
            }

            static Task<(string Status, string Message)?> NoGate(string collector, CancellationToken token) => Task.FromResult<(string Status, string Message)?>(null);
            var detail = await PgQueryDetailRead.ReadAsync(postgres, ServerId, many, null, now.AddHours(-2), now, 5, NoGate, null, ct);
            var part = detail.InsightsWaits!.Value!;
            Assert.Equal(DarlingPgWaitSamplingReader.InsightsEventsPerQuery, part.Events.Count);
            Assert.True(part.Truncated);
            Assert.Equal(allSeconds, part.SessionSeconds, 3);
            Assert.True(part.Events.Sum(e => e.SessionSeconds) < part.SessionSeconds);

            var json = JsonDocument.Parse(DarlingMcpPgStatementTools.BuildQueryDetailJson(ServerName, 2, detail)).RootElement.GetProperty("insights_waits");
            Assert.True(json.GetProperty("truncated").GetBoolean());
            Assert.Equal(Math.Round(allSeconds, 3), json.GetProperty("session_seconds").GetDouble(), 3);
            var shares = json.GetProperty("events").EnumerateArray().Select(e => e.GetProperty("pct_of_statement_session_seconds").GetDouble()).ToList();
            Assert.Equal(DarlingPgWaitSamplingReader.InsightsEventsPerQuery, shares.Count);
            Assert.InRange(shares.Sum(), 1, 99);
        });
    }

    /// <summary>#12055 review: a self-hosted target (the stock kind, no run of the Performance Insights collector) reads not_collected through the real gate, and one whose collector ran reads what it did before.</summary>
    [Fact]
    public async Task ASelfHostedTarget_ReadsNotCollectedForInsights_AndOneThatRanTheCollectorDoesNot()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var now = DateTime.UtcNow;
            var start = now.AddHours(-2);
            Task<(string Status, string Message)?> Gate(string collector, CancellationToken token) =>
                DarlingMcpPgStatementTools.QueryDetailGateAsync(postgres, ServerId, ServerName, collector, start, now, 2, token);

            var self = await Gate("pg_wait_insights", ct);
            Assert.Equal(PgQueryDetailStatus.NotCollected, self!.Value.Status);
            Assert.Contains("Aurora or RDS endpoint", self.Value.Message);

            var detail = await PgQueryDetailRead.ReadAsync(postgres, ServerId, 123456, null, start, now, 5, (c, t) => Gate(c, t), null, ct);
            Assert.Equal(PgQueryDetailStatus.NotCollected, detail.InsightsWaits!.Status);

            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms) "
                + "VALUES ($1, $2, $3, 'pg_wait_insights', $4, 100, 'SUCCESS', NULL, 0, 80, 20)",
                CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(now.AddMinutes(-10)));

            var ran = await Gate("pg_wait_insights", ct);
            Assert.Equal(PgQueryDetailStatus.Empty, ran!.Value.Status);
        });
    }
}
