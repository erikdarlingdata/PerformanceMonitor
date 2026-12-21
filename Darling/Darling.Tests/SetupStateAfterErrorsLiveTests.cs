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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test seeds its own scratch database, so nothing here shares rows with another test. */
/// <summary>
/// #12465 (gated, DARLING_TEST_PG): the store reads behind the setup state a Performance Insights collector reaches after old errors (#12407).
/// The run counts come out of <c>collection_log</c> through the real reads, so a read that stopped counting a status (a yielded, skipped,
/// session-missing, refused, abandoned or empty-status run) fails this class where the tests that build the counts in C# do not.
/// </summary>
public sealed class SetupStateAfterErrorsLiveTests
{
    private const string BaseSkip = "Set DARLING_TEST_PG to a Postgres connection string to run the setup-state-after-errors live tests.";
    private const string PgCpu = "pg_cpu_utilization";
    private const string PgWaitInsights = "pg_wait_insights";
    private const string SkipText = "Performance Insights is not turned on for this instance";

    /* Every other status a run can carry. One of them in the window keeps the ordinary ladder, so the band changes if a read stops counting it. */
    private static readonly (string Label, string Status)[] OtherStatuses =
    [
        ("yielded", "YIELDED"),
        ("skipped", "SKIPPED"),
        ("session-missing", CollectorRuntimePrecondition.CaptureSessionMissingStatus),
        ("refused", CollectorRuntimePrecondition.DegradedStatus),
        ("abandoned", "ABANDONED"),
        ("empty-status", string.Empty),
    ];

    private static Task RunAsync(
        NpgsqlConnection connection, int serverId, string serverName, string collector, string status, double hoursAgo, string? message, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected) VALUES ($1,$2,$3,$4,$5,0,$6,$7,0)",
            CollectionIdGenerator.Next(), serverId, serverName, collector, DarlingMcpTestData.Naive(DateTime.UtcNow.AddHours(-hoursAgo).AddMinutes(-3)), status, message);

    /* An Aurora PostgreSQL writer, the engine both Performance Insights collectors apply to. */
    private static async Task<int> RegisterAsync(NpgsqlConnection connection, string name, CancellationToken ct)
    {
        var id = ServerIdHelper.GetDeterministicHashCode(name);
        using var command = new NpgsqlCommand(@"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, engine_kind, postgres_major_version, is_in_recovery, created_date, modified_date)
VALUES ($1, $2, $2, TRUE, $3, 16, FALSE, $4, $4);", connection);
        command.Parameters.AddWithValue(id);
        command.Parameters.AddWithValue(name);
        command.Parameters.AddWithValue(MonitoredEngineKind.AuroraPostgres);
        command.Parameters.AddWithValue(DarlingMcpTestData.Naive(DateTime.UtcNow));
        await command.ExecuteNonQueryAsync(ct);
        return id;
    }

    /* Errors three days old, then EXTENSION_MISSING runs since: every error is past the stale cutoff and nothing else is in the window. */
    private static async Task SeedOldErrorsThenExtensionMissingAsync(
        NpgsqlConnection connection, int serverId, string serverName, string collector, CancellationToken ct)
    {
        foreach (var hoursAgo in new double[] { 72, 71, 70 })
        {
            await RunAsync(connection, serverId, serverName, collector, "ERROR", hoursAgo, "request throttled", ct);
        }

        foreach (var hoursAgo in new double[] { 48, 36, 24, 12, 6, 2 })
        {
            await RunAsync(connection, serverId, serverName, collector, CollectorRuntimePrecondition.ExtensionMissingStatus, hoursAgo, SkipText, ct);
        }
    }

    private static async Task<JsonElement> OneServerRowAsync(NpgsqlDataSource dataSource, string name, string collector, CancellationToken ct)
    {
        var one = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionHealth(dataSource, name, cancellationToken: ct)).RootElement;
        return one.GetProperty("collectors").EnumerateArray()
            .Single(c => c.TryGetProperty("collector", out var n) && n.GetString() == collector)
            .Clone();
    }

    /// <summary>
    /// #12465: a window of old errors and EXTENSION_MISSING runs is the setup state on the one-server row and the fleet liveness form. One
    /// run of any other status in the same window (yielded, skipped, session-missing, refused, abandoned or empty-status, each on its own
    /// server) keeps the ordinary ladder, which reads FAILING on both, so the run counts the store reads carry every status in the window.
    /// </summary>
    [Theory]
    [InlineData(PgCpu)]
    [InlineData(PgWaitInsights)]
    public async Task PerformanceInsightsCollector_OldErrorsThenExtensionMissing_OneOtherRunKeepsTheStoreReadsFailing(string collector)
    {
        var ct = TestContext.Current.CancellationToken;
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), BaseSkip);
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

        const string setup = "pi-setup";
        var setupId = await RegisterAsync(connection, setup, ct);
        await SeedOldErrorsThenExtensionMissingAsync(connection, setupId, setup, collector, ct);

        /* One run of the status after the last error, with EXTENSION_MISSING runs on both sides of it. */
        foreach (var (label, status) in OtherStatuses)
        {
            var name = $"pi-{label}";
            var id = await RegisterAsync(connection, name, ct);
            await SeedOldErrorsThenExtensionMissingAsync(connection, id, name, collector, ct);
            await RunAsync(connection, id, name, collector, status, 30, null, ct);
        }

        var fleet = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionHealth(dataSource, "*", collector_name: collector, cancellationToken: ct)).RootElement;
        var fleetRows = fleet.GetProperty("servers").EnumerateArray().ToDictionary(s => s.GetProperty("server_name").GetString()!);

        var setupOne = await OneServerRowAsync(dataSource, setup, collector, ct);
        Assert.Equal(CollectorHealthClassifier.ExtensionMissing, setupOne.GetProperty("status").GetString());
        Assert.Equal("needs_setup", fleetRows[setup].GetProperty("outcome").GetString());

        foreach (var (label, _) in OtherStatuses)
        {
            var name = $"pi-{label}";
            var oneStatus = (await OneServerRowAsync(dataSource, name, collector, ct)).GetProperty("status").GetString();
            var outcome = fleetRows[name].GetProperty("outcome").GetString();

            Assert.True(oneStatus == CollectorHealthClassifier.Failing, $"one-server row with a {label} run: expected FAILING, got {oneStatus}");
            Assert.True(outcome == "failing", $"fleet liveness form with a {label} run: expected failing, got {outcome}");
        }

        Assert.Equal(1, fleet.GetProperty("servers_needing_setup").GetInt32());
        Assert.Equal(OtherStatuses.Length, fleet.GetProperty("servers_failing").GetInt32());
    }
}
