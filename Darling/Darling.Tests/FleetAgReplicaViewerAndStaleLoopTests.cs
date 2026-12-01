/* Copyright (c) 2026 Erik Darling, Darling Data LLC

   This file is part of the SQL Server Performance Monitor.

   Licensed under the MIT License. See LICENSE file in the project root for full license information. */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: this fact mints its own scratch database through ScratchPostgres and never touches another test's rows. */

/// <summary>
/// #10161: the fleet read of AG replica problems skips a server whose AG snapshot is too old to band. <see cref="DarlingAgStatesReader.GetReplicaStatesAsync"/> reads such a
/// snapshot with one point read per server, only for the fleet read to throw the rows away.
/// </summary>
public sealed class FleetAgReplicaStaleLoopLiveTests
{
    [Fact]
    public async Task TheFleetReadSendsNoPointReadForAStaleSnapshotAndBandsAsTheFullReadDid()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live fleet AG stale-loop test.");

        var ct = TestContext.Current.CancellationToken;

        await using (var probe = new NpgsqlConnection(baseConnectionString))
        {
            await probe.OpenAsync(ct);
            await using var preloadCmd = new NpgsqlCommand("SELECT current_setting('shared_preload_libraries')", probe);
            var preload = (string)(await preloadCmd.ExecuteScalarAsync(ct))!;
            Assert.SkipWhen(!preload.Split(',').Select(p => p.Trim()).Contains("pg_stat_statements"),
                $"pg_stat_statements is not in shared_preload_libraries ('{preload}') - this rig's postgresql.conf must carry it to run this pin.");
        }

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var table = new NpgsqlConnection(scratch.ConnectionString);
            await table.OpenAsync(ct);
            await PgMigrations.MigrateAsync(table, ct);
            await using (var ext = new NpgsqlCommand("CREATE EXTENSION IF NOT EXISTS pg_stat_statements", table))
            {
                await ext.ExecuteNonQueryAsync(ct);
            }

            uint dbId;
            await using (var oid = new NpgsqlCommand("SELECT oid FROM pg_database WHERE datname = current_database()", table))
            {
                dbId = (uint)(await oid.ExecuteScalarAsync(ct))!;
            }

            var now = DateTime.SpecifyKind(DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow), DateTimeKind.Utc);
            var down = await FleetAgReplicaBandLiveTests.SeedPrimaryAsync(table, "stale-loop-down", now, now.AddMinutes(-2), "DISCONNECTED", ct);
            await FleetAgReplicaBandLiveTests.SeedPrimaryAsync(table, "stale-loop-healthy", now, now.AddMinutes(-2), "CONNECTED", ct);
            /* Older than the reader's staleness horizon (a day), so the full read gives it a point read of its own. */
            await FleetAgReplicaBandLiveTests.SeedPrimaryAsync(table, "stale-loop-stale", now, now.AddDays(-3), "DISCONNECTED", ct);

            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

            var run = await PgStatementTable.RunAsync(table, ct, async pass =>
            {
                await ResetStatementCountAsync(table, dbId, ct);
                var full = await DarlingAgStatesReader.GetReplicaStatesAsync(postgres, null, now, ct);
                var fullCalls = await SnapshotReadCountAsync(scratch.ConnectionString, dbId, ct);

                await ResetStatementCountAsync(table, dbId, ct);
                var current = await DarlingAgReplicaBands.ReadAsync(postgres, null, now, ct);
                var currentCalls = await SnapshotReadCountAsync(scratch.ConnectionString, dbId, ct);

                await pass.BeforeReadAsync(ct);

                /* The full read is the control: the fresh servers' shared read plus one point read for the stale server. The fleet read has only the shared one. */
                Assert.Equal(2, fullCalls);
                Assert.Equal(1, currentCalls);

                var before = DarlingAgReplicaBands.Of(full, now);
                Assert.Equal([down], before.Keys);
                Assert.Equal([down], current.Keys);
                Assert.Equal(before[down].Problems, current[down].Problems);
                Assert.Equal(before[down].Count, current[down].Count);
                Assert.Equal(before[down].CollectedAt, current[down].CollectedAt);
            });
            PgStatementTable.AssertNoPassInside(run);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>How many times the snapshot statement (the one with the per-server newest-instant aggregate) ran, from <c>pg_stat_statements</c>.</summary>
    private static async Task<long> SnapshotReadCountAsync(string connectionString, uint dbId, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var command = new NpgsqlCommand(
            "SELECT COALESCE(SUM(calls), 0)::bigint FROM pg_stat_statements WHERE dbid = $1 AND query LIKE '%MAX(collection_time) AS max_collection_time%FROM ag_replica_states%'", connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Oid, Value = dbId });
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task ResetStatementCountAsync(NpgsqlConnection connection, uint dbId, CancellationToken ct)
    {
        await using var reset = new NpgsqlCommand("SELECT pg_stat_statements_reset(0, $1, 0)", connection);
        reset.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Oid, Value = dbId });
        await reset.ExecuteNonQueryAsync(ct);
    }
}

/* #1776 own-store: this fact mints its own scratch database through ScratchPostgres and never touches another test's rows. */

/// <summary>#10161: the WPF Viewer's card and the service's fleet card band one seeded store alike, and the Viewer's Needs attention text names the replica.</summary>
public sealed class FleetAgReplicaViewerParityLiveTests
{
    [Fact]
    public async Task TheViewerCardAndTheServiceCardBandEachSeededPrimaryAlikeAndTheViewerNamesTheReplica()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live Viewer parity test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);

            var now = DateTime.SpecifyKind(DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow), DateTimeKind.Utc);
            var down = await FleetAgReplicaBandLiveTests.SeedPrimaryAsync(connection, "parity-ag-down", now, now.AddMinutes(-2), "DISCONNECTED", ct);
            var healthy = await FleetAgReplicaBandLiveTests.SeedPrimaryAsync(connection, "parity-ag-healthy", now, now.AddMinutes(-2), "CONNECTED", ct);
            var stale = await FleetAgReplicaBandLiveTests.SeedPrimaryAsync(connection, "parity-ag-stale", now, now.AddHours(-3), "DISCONNECTED", ct);
            var noAg = await FleetAgReplicaBandLiveTests.SeedPrimaryAsync(connection, "parity-ag-none", now, null, "CONNECTED", ct);

            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            var service = await DarlingFleetReader.GetFleetOverviewAsync(postgres, now.AddHours(-1), now, now, cancellationToken: ct);

            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            foreach (var (id, name) in new[] { (down, "parity-ag-down"), (healthy, "parity-ag-healthy"), (stale, "parity-ag-stale"), (noAg, "parity-ag-none") })
            {
                var card = await viewer.GetServerSummaryAsync(id, name, cancellationToken: ct);
                card.ApplyFreshness(now);
                var serviceCard = service.Cards.Single(c => c.ServerId == id);

                Assert.Equal(serviceCard.Band, ViewerDataService.ClassifyBand(card));
                Assert.Equal(serviceCard.AgReplicaProblems?.Reason ?? "", card.AgReplicaReason);
            }

            var downCard = await viewer.GetServerSummaryAsync(down, "parity-ag-down", cancellationToken: ct);
            downCard.ApplyFreshness(now);
            Assert.Equal(FleetHealthBand.Warning, ViewerDataService.ClassifyBand(downCard));
            FleetAgReplicaBandTests.AssertNames(ViewerDataService.BuildReason(downCard), "AG1", "DR", "DISCONNECTED");

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }
}
