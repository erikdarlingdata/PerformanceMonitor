/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres and never touches another test's rows,
   so the class is deliberately NOT [Collection("live-postgres")]. */
/// <summary>The availability group reads return every stored column under its own name (#14673).</summary>
public sealed class AgStatesColumnsRowsLiveTests
{
    private const int ServerId = 886001;
    private const int DisabledServerId = 886002;

    [Fact]
    public Task EveryStoredColumn_ReachesItsOwnField_AndADisabledServerKeepsItsNewestInstant() => RunAsync(async (scratch, connection, ct) =>
    {
        var now = Now();
        var databaseAt = now.AddMinutes(-1);
        foreach (var (server, enabled) in new[] { (ServerId, true), (DisabledServerId, false) })
        {
            await StoreRowSeed.InsertAsync(connection, "servers", server, "HOST" + server, now, ct, ("is_enabled", enabled));
            await StoreRowSeed.InsertAsync(connection, "ag_replica_states", server, "HOST" + server, now, ct,
                ("ag_name", "ag"), ("replica_server_name", "replica"), ("role_desc", "role"), ("is_local", true),
                ("operational_state_desc", "operational"), ("connected_state_desc", "connected"), ("recovery_health_desc", "recovery"),
                ("synchronization_health_desc", "synchronization"), ("availability_mode_desc", "availability"),
                ("failover_mode_desc", "failover"), ("endpoint_url", "endpoint"), ("group_id", "group"), ("primary_replica", "primary"));
            await StoreRowSeed.InsertAsync(connection, "ag_database_replica_states", server, "HOST" + server, databaseAt, ct,
                ("ag_name", "ag"), ("database_name", "database"), ("replica_server_name", "replica"), ("is_local", true),
                ("synchronization_state_desc", "synchronization"), ("last_hardened_lsn", "11"), ("last_commit_lsn", "12"),
                ("log_send_queue_size", 13L), ("redo_queue_size", 14L), ("log_send_rate", 15L), ("redo_rate", 16L), ("is_suspended", true),
                ("suspend_reason_desc", "suspended"), ("availability_mode_desc", "availability"), ("secondary_lag_seconds", 17L), ("group_id", "group"));
        }

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        Assert.Equal(
            new DarlingAgStatesReader.ReplicaStateRow(ServerId, "HOST" + ServerId, now, "ag", "replica", "role", true, "operational", "connected", "recovery",
                "synchronization", "availability", "failover", "endpoint", "group", "primary"),
            Assert.Single(await DarlingAgStatesReader.GetReplicaStatesAsync(postgres, null, now, ct)));
        Assert.Equal(
            new DarlingAgStatesReader.DatabaseReplicaStateRow(ServerId, "HOST" + ServerId, databaseAt, "ag", "database", "replica", true, "synchronization", "11", "12",
                13, 14, 15, 16, true, "suspended", "availability", 17, "group"),
            Assert.Single(await DarlingAgStatesReader.GetDatabaseReplicaStatesAsync(postgres, null, now, ct)));

        foreach (var (sql, at) in new[] { (DarlingAgStatesReader.ReplicaNewestInstantSql, now), (DarlingAgStatesReader.DatabaseNewestInstantSql, databaseAt) })
        {
            Assert.Contains((DisabledServerId, at), await DarlingAgStatesReader.GetNewestInstantsAsync(postgres, sql, null, ct));
        }
    });

    private static async Task RunAsync(Func<ScratchPostgres, NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run this live test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await body(scratch, connection, ct);
    }

    private static DateTime Now()
    {
        var now = LiveClock.Now();
        return new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Unspecified);
    }
}
