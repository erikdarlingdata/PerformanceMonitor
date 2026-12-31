/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Gated live round-trips (DARLING_TEST_PG) for the name Alert History SHOWS and FILTERS on. An analysis alert is
/// stored under the server's storage name (<c>host:database</c>) while an engine alert is stored under its display
/// name, so the web grid's Server filter, typed with the display name, hid every analysis row, and the Server
/// column showed two spellings for one server. The reads now return the registry display name for any row whose
/// <c>server_id</c> is registered. What is STORED does not change, and the Viewer's mute rules still match the
/// stored spelling through <see cref="ViewerAlertRow.StoredServerName"/>.
/// </summary>
[Collection("live-postgres")]
public sealed class AlertHistoryDisplayNameLiveTests
{
    private const int ServerId = -482201;
    private const string DisplayName = "Prod GP";
    private const string StorageName = "host-482201:db";
    private const string AnalysisMetric = "Analysis: cpu_pressure [482201aa]";
    private const string EngineMetric = "High CPU";

    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the alert-history display-name live tests.");
        return connectionString!;
    }

    private static NpgsqlDataSource OpenDataSource(string connectionString) =>
        NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(connectionString)
        {
            SearchPath = PgSchemaGenerator.SearchPath,
        }.ConnectionString);

    private static async Task SeedAsync(NpgsqlConnection connection, DateTime now, CancellationToken ct)
    {
        await DeleteAsync(connection, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
VALUES ($1, $2, $3, TRUE, 15, $4, $4)
ON CONFLICT (server_id) DO UPDATE SET server_name = EXCLUDED.server_name, display_name = EXCLUDED.display_name, is_enabled = TRUE",
            ServerId, StorageName, DisplayName, DarlingMcpTestData.Naive(now));

        /* The analysis family stores the storage name; the engine family stores the display name. */
        await InsertAlertAsync(connection, ct, now.AddMinutes(-2), StorageName, AnalysisMetric);
        await InsertAlertAsync(connection, ct, now.AddMinutes(-1), DisplayName, EngineMetric);
    }

    private static Task InsertAlertAsync(NpgsqlConnection connection, CancellationToken ct, DateTime alertTime, string storedName, string metric) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO config_alert_log
    (alert_time, server_id, server_name, metric_name, current_value, threshold_value,
     alert_sent, notification_type, send_error, muted, dismissed, detail_text, context_json)
VALUES ($1, $2, $3, $4, 1, 1, FALSE, 'none', NULL, FALSE, FALSE, NULL, NULL)",
            DarlingMcpTestData.Naive(alertTime), ServerId, storedName, metric);

    private static async Task DeleteAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM config_alert_log WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", ServerId);
    }

    [Fact]
    public async Task TheReader_ShowsTheDisplayName_OnAnalysisAndEngineRows_ForTheFleetAndForOneServer()
    {
        var cs = RequireLivePostgres();
        var ct = TestContext.Current.CancellationToken;
        await using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            await SeedAsync(connection, now, ct);
            await using var postgres = OpenDataSource(cs);

            var scoped = await DarlingAlertReader.GetAlertHistoryPageAsync(
                postgres, now.AddHours(-1), now.AddMinutes(1), ServerId, 50, includeDismissed: false, cancellationToken: ct);
            Assert.Equal(2, scoped.Count);
            Assert.All(scoped, r => Assert.Equal(DisplayName, r.ServerName));

            var fleet = await DarlingAlertReader.GetAlertHistoryPageAsync(
                postgres, now.AddHours(-1), now.AddMinutes(1), null, 500, includeDismissed: false, cancellationToken: ct);
            var ours = fleet.Where(r => r.ServerId == ServerId).ToList();
            Assert.Equal(2, ours.Count);
            Assert.All(ours, r => Assert.Equal(DisplayName, r.ServerName));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs, bodySucceeded, DeleteAsync);
        }
    }

    /// <summary>#13490: a named server's answer carries that server's coverage, not the fleet's.</summary>
    [Fact]
    public async Task GetAlertHistory_ForOneServer_SaysHowFarBackThatServersDataGoes()
    {
        var cs = RequireLivePostgres();
        var ct = TestContext.Current.CancellationToken;
        const int olderServer = -482202;
        await using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        async Task CleanAsync(NpgsqlConnection c, CancellationToken token)
        {
            await DeleteAsync(c, token);
            await DarlingMcpTestData.ExecAsync(c, token, "DELETE FROM wait_stats WHERE server_id IN ($1, $2)", ServerId, olderServer);
            await DarlingMcpTestData.ExecAsync(c, token, "DELETE FROM servers WHERE server_id = $1", olderServer);
        }

        var bodySucceeded = false;
        try
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            await CleanAsync(connection, ct);
            await SeedAsync(connection, now, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, olderServer, "host-482202", ct);
            foreach (var (id, name, at) in new[] { (ServerId, StorageName, now.AddHours(-1)), (olderServer, "host-482202", now.AddHours(-72).AddMinutes(5)) })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type) VALUES ($1,$2,$3,$4,'SOS_SCHEDULER_YIELD')",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), id, name);
            }

            await using var postgres = OpenDataSource(cs);
            using var answer = JsonDocument.Parse(await DarlingMcpAlertTools.GetAlertHistory(postgres, DisplayName, 72, 50, cancellationToken: ct));
            Assert.True(answer.RootElement.GetProperty("window_truncated").GetBoolean());
            Assert.Contains("this server", answer.RootElement.GetProperty("truncation_note").GetString()!, StringComparison.Ordinal);

            /* #13761: a read of every server does not speak of one. No store holds data from 2001, so the notice is there. */
            using var fleet = JsonDocument.Parse(await DarlingMcpAlertTools.GetAlertHistory(postgres, null, 24, 50, as_of: "2001-01-02T00:00:00Z", cancellationToken: ct));
            var note = fleet.RootElement.GetProperty("hints").GetProperty("truncation_note").GetString()!;
            Assert.DoesNotContain("this server", note, StringComparison.Ordinal);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs, bodySucceeded, CleanAsync);
        }
    }

    [Fact]
    public async Task GetAlertHistory_ByDisplayName_ReturnsBothRows_EachNamedByTheDisplayName()
    {
        var cs = RequireLivePostgres();
        var ct = TestContext.Current.CancellationToken;
        await using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            await SeedAsync(connection, now, ct);
            await using var postgres = OpenDataSource(cs);

            var json = await DarlingMcpAlertTools.GetAlertHistory(postgres, server_name: DisplayName, hours_back: 1, limit: 50, cancellationToken: ct);
            using var doc = JsonDocument.Parse(json);
            var alerts = doc.RootElement.GetProperty("alerts").EnumerateArray().ToList();
            Assert.Equal(2, alerts.Count);
            Assert.All(alerts, a => Assert.Equal(DisplayName, a.GetProperty("server_name").GetString()));
            Assert.Contains(alerts, a => a.GetProperty("metric_name").GetString() == AnalysisMetric);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs, bodySucceeded, DeleteAsync);
        }
    }

    /// <summary>#7646: the real tool reply carries <c>state_only</c>, which the web Value and Threshold columns key on to show a dash for
    /// a stored 0: true for a Database State row, false for a measured alert. The web test's mocked reply cannot catch the tool dropping it.</summary>
    [Fact]
    public async Task GetAlertHistory_CarriesStateOnly_TrueForDatabaseState_FalseForAMeasuredAlert()
    {
        var cs = RequireLivePostgres();
        var ct = TestContext.Current.CancellationToken;
        await using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            await SeedAsync(connection, now, ct);
            await InsertAlertAsync(connection, ct, now.AddMinutes(-3), DisplayName, "Database State");
            await using var postgres = OpenDataSource(cs);

            var json = await DarlingMcpAlertTools.GetAlertHistory(postgres, server_name: DisplayName, hours_back: 1, limit: 50, cancellationToken: ct);
            using var doc = JsonDocument.Parse(json);
            var byMetric = doc.RootElement.GetProperty("alerts").EnumerateArray()
                .ToDictionary(a => a.GetProperty("metric_name").GetString()!, a => a.GetProperty("state_only").GetBoolean());
            Assert.True(byMetric["Database State"]);
            Assert.False(byMetric[EngineMetric]);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs, bodySucceeded, DeleteAsync);
        }
    }

    [Fact]
    public async Task TheViewerGrid_ShowsTheDisplayName_WhileTheMuteContextKeepsTheStoredSpelling()
    {
        var cs = RequireLivePostgres();
        var ct = TestContext.Current.CancellationToken;
        await using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            await SeedAsync(connection, now, ct);
            await using var viewer = new ViewerDataService(cs);

            foreach (var rows in new[]
            {
                await viewer.GetAlertHistoryAsync(now.AddHours(-1), ServerId, 50, ct),
                (await viewer.GetAlertHistoryAsync(now.AddHours(-1), null, 500, ct)).Where(r => r.ServerId == ServerId).ToList(),
            })
            {
                Assert.Equal(2, rows.Count);
                Assert.All(rows, r => Assert.Equal(DisplayName, r.ServerName));

                var analysis = rows.Single(r => r.MetricName == AnalysisMetric);
                var engine = rows.Single(r => r.MetricName == EngineMetric);
                /* A mute rule is authored from, and judged against, the spelling the row was STORED with. */
                Assert.Equal(StorageName, analysis.StoredServerName);
                Assert.Equal(StorageName, analysis.ToMuteContext().ServerName);
                Assert.Equal(DisplayName, engine.StoredServerName);
                Assert.Equal(DisplayName, engine.ToMuteContext().ServerName);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs, bodySucceeded, DeleteAsync);
        }
    }
}
