/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10136, the shape the issue reports, through the real read and the real evaluator: an XID age that climbs
/// from under <c>autovacuum_freeze_max_age</c> and whose newest sample is just over it. That is the routine forced
/// vacuum starting, so the relative Warning stays quiet. Before the sustained-time rule the first sample over the
/// line was always the window's peak and the Warning fired at once.
///
/// <para>This class reaches only the read adapter and <see cref="PostgresAlertEvaluator.Evaluate"/>, so it also
/// compiles and runs against the code that fired, where it fails by content (the finding text it prints is the
/// Warning that fired). It owns the seeding helpers <see cref="PostgresWraparoundSustainedLiveTests"/> shares.</para>
/// </summary>
[Collection("live-postgres")]
public sealed class PostgresWraparoundFirstCrossingTests
{
    private const string ServerName = "darling-pg-wraparound-first-crossing";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);

    [Fact]
    public async Task AClimbingSeriesWhoseNewestSampleIsJustOverTheSetting_DoesNotWarn()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the wraparound read test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ServerId, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await RegisterAsync(connection, ServerId, ServerName, ct);

            const long Setting = 200_000_000L;
            const long MultiSetting = 400_000_000L;
            var newest = NewestSample();

            /* Twelve samples five minutes apart, climbing 500,000 a step: eleven of them under the setting and the
               newest one just over it. The first sample over the line is the window's peak, which is exactly what
               fired the Warning when "keeping up" meant only "latest below the peak". */
            for (var k = 11; k >= 0; k--)
            {
                var age = Setting + 100_000L - k * 500_000L;
                await PlantAsync(connection, ServerId, ServerName, newest.AddMinutes(-5 * k), "appdb", age, 1_000L, Setting, MultiSetting, ct);
            }

            var adapter = new DarlingPostgresAlertReadAdapter(postgres);
            var rows = await adapter.GetWraparoundRiskAsync(ServerId, ct);
            var row = Assert.Single(rows);
            Assert.True(row.XidAge >= Setting, "the planted newest sample is over the setting");
            Assert.True(row.XidAge >= row.WindowPeakXidAge, "the newest sample is the window's peak");

            var findings = PostgresAlertEvaluator.Evaluate(rows, null, null);

            Assert.True(
                findings.Count == 0,
                "The first sample over autovacuum_freeze_max_age raised a Wraparound finding: "
                + string.Join(" | ", findings.Select(f => $"{f.Severity} {f.CurrentValue} {f.ThresholdValue}")));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, ServerId, cleanupCt));
        }
    }

    /// <summary>The newest planted sample's time: whole minutes, a minute ago, so it is fresh and inside the read's window.</summary>
    internal static DateTime NewestSample()
    {
        var now = DateTime.UtcNow;
        var truncated = new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerMinute), DateTimeKind.Unspecified);
        return truncated.AddMinutes(-1);
    }

    internal static async Task RegisterAsync(NpgsqlConnection connection, int serverId, string serverName, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, engine_kind, postgres_major_version, created_date, modified_date)
VALUES ($1, $2, $2, TRUE, $3, 18, $4, $4)
ON CONFLICT (server_id) DO UPDATE SET is_enabled = TRUE, engine_kind = EXCLUDED.engine_kind, postgres_major_version = EXCLUDED.postgres_major_version;", connection);
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(serverName);
        command.Parameters.AddWithValue(MonitoredEngineKind.Postgres);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified));
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>One <c>pg_wraparound_stats</c> row as the collector writes it, with the settings the row carries.</summary>
    internal static async Task PlantAsync(
        NpgsqlConnection connection, int serverId, string serverName, DateTime at, string database,
        long xidAge, long multiAge, long xidSetting, long multiSetting, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO pg_wraparound_stats
    (collection_id, collection_time, server_id, server_name, database_name, frozen_xid_age, min_multixid_age,
     autovacuum_freeze_max_age, autovacuum_multixact_freeze_max_age, pct_toward_emergency_vacuum, pct_toward_wraparound,
     pct_toward_multixact_emergency, pct_toward_multixact_wraparound, xids_remaining, multixids_remaining, allows_connections)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 0, 0, 0, 0, $10, $11, TRUE)", connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(at);
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(serverName);
        command.Parameters.AddWithValue(database);
        command.Parameters.AddWithValue(xidAge);
        command.Parameters.AddWithValue(multiAge);
        command.Parameters.AddWithValue(xidSetting);
        command.Parameters.AddWithValue(multiSetting);
        command.Parameters.AddWithValue(2_147_483_648L - xidAge);
        command.Parameters.AddWithValue(2_147_483_648L - multiAge);
        await command.ExecuteNonQueryAsync(ct);
    }

    internal static async Task DeleteRowsAsync(NpgsqlConnection connection, int serverId, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM pg_wraparound_stats WHERE server_id = {serverId}; " +
            $"DELETE FROM servers WHERE server_id = {serverId};", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
