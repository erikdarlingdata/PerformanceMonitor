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
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each live test mints its own scratch store database through ScratchPostgres. */

/// <summary>
/// #12021: <c>get_collector_readiness</c> leaves out a PostgreSQL collector the server's stored facts keep out, as the runner's
/// <c>CollectorCatalog.AppliesTo</c> skip does: the writer-only collectors on a read replica, and <c>pg_io_stats</c> on a PostgreSQL older
/// than 16. A skipped collector writes no log row, so before this it waited for ever and the first full cycle never came. A fact no connect has
/// reported yet (NULL) keeps the collector due, and a replica that is promoted gets them back from its next connect.
/// </summary>
public sealed class CollectorReadinessPostgresGateLiveTests
{
    private static readonly string[] WriterOnly = { "pg_autovacuum_stats", "pg_autovacuum_workers", "pg_index_bloat", "pg_index_usage_stats", "pg_table_bloat_stats", "pg_subscription_stats", "pg_cron_job_runs" };

    /* #12099: the opposite gate. A standby collects pg_standby_stats and a writer does not, so the writer's gated set holds it and the standby's does not. */
    private const string StandbyOnly = "pg_standby_stats";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static CollectorTargetInfo Target(int major, bool inRecovery) => new()
    {
        Engine = CollectorTargetEngine.PostgreSql,
        PostgresMajorVersion = major,
        PostgresVersionNum = (major * 10000) + 5,
        IsInRecovery = inRecovery,
    };

    [Fact]
    public void TheFleetGate_FollowsTheStoredRoleAndMajor_AndMakesNoClaimOnAnUnreportedFact()
    {
        HashSet<string> Gated(int major, bool? inRecovery) =>
            FleetEngineGatedCollectors.For(CollectorEngineCapability.UnknownEngineEdition, MonitoredEngineKind.Postgres, AwsRdsKind.None, null, 0, major, inRecovery);

        var reader = Gated(16, true);
        Assert.All(WriterOnly, name => Assert.Contains(name, reader));
        Assert.DoesNotContain("pg_io_stats", reader);
        Assert.DoesNotContain(StandbyOnly, reader);

        var oldWriter = Gated(15, false);
        Assert.Contains("pg_io_stats", oldWriter);
        Assert.Contains(StandbyOnly, oldWriter);
        Assert.All(WriterOnly, name => Assert.DoesNotContain(name, oldWriter));

        /* 10 to 12 are supported targets the sweep does not name: they skip what 15 skips, and nothing more. */
        foreach (var old in new[] { 10, 11, 12 })
        {
            Assert.Equal(oldWriter.OrderBy(n => n), Gated(old, false).OrderBy(n => n));
            Assert.Equal(oldWriter.Union(WriterOnly).Where(n => n != StandbyOnly).OrderBy(n => n), Gated(old, true).OrderBy(n => n));
        }

        Assert.Contains("runs PostgreSQL 12,", CollectorEngineCapability.PostgresGapMessage("srv", MonitoredEngineKind.Postgres, PgIoStatsCollector.Instance, 12, false), StringComparison.Ordinal);

        /* A major the sweep does not name is still a known role: a replica on 18 skips the writer-only ones, and a writer on 18 skips nothing. */
        Assert.Equal(reader.OrderBy(n => n), Gated(18, true).OrderBy(n => n));
        Assert.All(WriterOnly.Append("pg_io_stats"), name => Assert.DoesNotContain(name, Gated(18, false)));

        /* Nothing reported yet: the collectors stay due. */
        var unknown = Gated(0, null);
        Assert.DoesNotContain("pg_io_stats", unknown);
        Assert.DoesNotContain(StandbyOnly, unknown);
        Assert.All(WriterOnly, name => Assert.DoesNotContain(name, unknown));
    }

    [Fact]
    public async Task AReaderAndAPostgres15Writer_WithEveryApplicableCollectorDone_ReachTheFirstFullCycle()
    {
        var baseConnectionString = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live get_collector_readiness test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

            var now = DateTime.UtcNow;
            var start = now.AddMinutes(-10);
            await RegisterServerAsync(connection, 12021001, "pg-reader", 16, true, ct);
            await RegisterServerAsync(connection, 12021002, "pg-writer-15", 15, false, ct);

            /* Every collector the runner would dispatch on each server gets a good cycle since the start. The runner's own gate (AppliesTo) decides which, so
               the reader has none of the writer-only ones and the PostgreSQL 15 writer has no pg_io_stats, and neither writes a log row for them. */
            var skipped = 0;
            foreach (var (serverId, name, target) in new[] { (12021001, "pg-reader", Target(16, true)), (12021002, "pg-writer-15", Target(15, false)) })
            {
                foreach (var definition in CollectorCatalog.All)
                {
                    if (CollectorCatalog.AppliesTo(definition, target))
                    {
                        await InsertSuccessAsync(connection, serverId, name, definition.Name, start.AddMinutes(3), ct);
                    }
                    else
                    {
                        skipped++;
                    }
                }
            }

            using var doc = JsonDocument.Parse(await DarlingMcpCollectorReadinessTools.GetCollectorReadiness(postgres, null, start, now, ct));
            var root = doc.RootElement;
            Assert.Equal(0, root.GetProperty("waiting_count").GetInt32());
            Assert.StartsWith("Every due collector has a good cycle", root.GetProperty("verdict").GetString(), StringComparison.Ordinal);
            Assert.Equal("reached", root.GetProperty("first_full_cycle").GetProperty("status").GetString());
            Assert.Equal(skipped, root.GetProperty("not_collected_count").GetInt32());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task UnreportedFacts_KeepTheCollectorsDue_AndAPromotedReplicaGetsTheFourBack()
    {
        var baseConnectionString = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live get_collector_readiness test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

            var now = DateTime.UtcNow;
            var start = now.AddMinutes(-10);
            const int serverId = 12021003;

            /* A server no connect has reported the role or the version of: all five wait, none is hidden. */
            await RegisterServerAsync(connection, serverId, "pg-new", null, null, ct);
            var unreported = await WaitingCollectorsAsync(postgres, start, now, ct);
            Assert.All(WriterOnly, name => Assert.Contains(name, unreported));
            Assert.Contains("pg_io_stats", unreported);

            /* The connect reports a PostgreSQL 16 replica: the writer-only ones are not waiting, pg_io_stats is (16 has pg_stat_io). */
            await RegisterServerAsync(connection, serverId, "pg-new", 16, true, ct);
            var replica = await WaitingCollectorsAsync(postgres, start, now, ct);
            Assert.All(WriterOnly, name => Assert.DoesNotContain(name, replica));
            Assert.Contains("pg_io_stats", replica);

            /* #12875, #12844: the Patroni and PgBouncer collectors wait only on a server that has an address for them. */
            string[] patroni = ["pg_patroni_cluster", "pg_patroni_history"];
            string[] pgBouncer = ["pg_pgbouncer_pools", "pg_pgbouncer_stats", "pg_pgbouncer_clients"];
            Assert.All(patroni.Concat(pgBouncer), name => Assert.DoesNotContain(name, replica));
            using (var address = new NpgsqlCommand("INSERT INTO config_monitored_servers (server_id, name, host, patroni_urls) VALUES (12021003, 'pg-new', 'patroni.example.test', 'https://pg1:8008')", connection))
            {
                await address.ExecuteNonQueryAsync(ct);
            }

            var withAddress = await WaitingCollectorsAsync(postgres, start, now, ct);
            Assert.All(patroni, name => Assert.Contains(name, withAddress));
            Assert.All(pgBouncer, name => Assert.DoesNotContain(name, withAddress));
            using (var address = new NpgsqlCommand("UPDATE config_monitored_servers SET pgbouncer_addresses = 'pg1:6432' WHERE server_id = 12021003", connection))
            {
                await address.ExecuteNonQueryAsync(ct);
            }

            var withBoth = await WaitingCollectorsAsync(postgres, start, now, ct);
            Assert.Equal(withAddress.Count + pgBouncer.Length, withBoth.Count);
            Assert.All(pgBouncer, name => Assert.Contains(name, withBoth));

            /* A failover promotes it, and the next connect reports the writer: they are due again. */
            await RegisterServerAsync(connection, serverId, "pg-new", 16, false, ct);
            var promoted = await WaitingCollectorsAsync(postgres, start, now, ct);
            Assert.All(WriterOnly, name => Assert.Contains(name, promoted));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TheConnectUpsert_StoresTheRole_AFailoverFlipsIt_AndAProbeThatReadNoVersionKeepsIt()
    {
        var baseConnectionString = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live registry test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

            ServerRuntime Runtime(CollectorTargetInfo target) => new()
            {
                Config = new MonitoredServer { Name = "pg-flip", Host = "pg-flip-host" },
                ConnectionString = "Host=pg-flip-host",
                Target = target,
                StorageName = "pg-flip-host",
                ServerId = 12021004,
            };

            async Task<bool?> StoredAsync()
            {
                using var read = new NpgsqlCommand("SELECT is_in_recovery FROM servers WHERE server_id = 12021004", connection);
                var value = await read.ExecuteScalarAsync(ct);
                return value is bool b ? b : null;
            }

            await DarlingObservability.UpsertServerAsync(postgres, Runtime(Target(16, true)), null, ct);
            Assert.True(await StoredAsync());

            /* A failover: the next connect reports the writer. */
            await DarlingObservability.UpsertServerAsync(postgres, Runtime(Target(16, false)), null, ct);
            Assert.False(await StoredAsync());

            /* A connect whose probe read no PostgreSQL version says nothing about the role, so the stored value stays. */
            await DarlingObservability.UpsertServerAsync(postgres, Runtime(Target(0, true)), null, ct);
            Assert.False(await StoredAsync());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TheRdsEvidenceRead_StopsAtTheLookbackFloor_ASilentServerIsNotCollected_AndARecentOneIsStillWaiting()
    {
        var baseConnectionString = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live get_collector_readiness test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

            var now = DateTime.UtcNow;
            var start = now.AddMinutes(-10);
            await RegisterServerAsync(connection, 12056001, "rds-recent", 16, false, ct);
            await RegisterServerAsync(connection, 12056002, "rds-silent", 16, false, ct);
            await RegisterServerAsync(connection, 12056003, "stock-none", 16, false, ct);

            /* The RDS collector ran an hour before the start on one server (inside the two-day floor), and five days before it on the other
               (outside it), with no run since on either. A third server never ran it. */
            await InsertSuccessAsync(connection, 12056001, "rds-recent", "pg_instance_events", start.AddHours(-1), ct);
            await InsertSuccessAsync(connection, 12056002, "rds-silent", "pg_instance_events", start.AddDays(-5), ct);

            Assert.Contains("pg_instance_events", await WaitingOnAsync(postgres, "rds-recent", start, now, ct));
            Assert.DoesNotContain("pg_instance_events", await WaitingOnAsync(postgres, "rds-silent", start, now, ct));
            Assert.DoesNotContain("pg_instance_events", await WaitingOnAsync(postgres, "stock-none", start, now, ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static async Task<HashSet<string>> WaitingOnAsync(NpgsqlDataSource postgres, string server, DateTime start, DateTime now, CancellationToken ct)
    {
        using var doc = JsonDocument.Parse(await DarlingMcpCollectorReadinessTools.GetCollectorReadiness(postgres, server, start, now, ct));
        return doc.RootElement.GetProperty("waiting").EnumerateArray().Select(w => w.GetProperty("collector").GetString()!).ToHashSet(StringComparer.Ordinal);
    }

    private static async Task RegisterServerAsync(NpgsqlConnection connection, int serverId, string name, int? postgresMajor, bool? inRecovery, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, engine_kind, postgres_major_version, is_in_recovery, created_date, modified_date)
VALUES ($1, $2, $2, TRUE, 'postgres', $3, $4, $5, $5)
ON CONFLICT (server_id) DO UPDATE SET is_enabled = TRUE, engine_kind = 'postgres', postgres_major_version = EXCLUDED.postgres_major_version, is_in_recovery = EXCLUDED.is_in_recovery;", connection);
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(name);
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)postgresMajor ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer });
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)inRecovery ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Boolean });
        command.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified));
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<HashSet<string>> WaitingCollectorsAsync(NpgsqlDataSource postgres, DateTime start, DateTime now, CancellationToken ct)
    {
        var names = new HashSet<string>(StringComparer.Ordinal);
        var offset = 0;
        while (true)
        {
            using var doc = JsonDocument.Parse(await DarlingMcpCollectorReadinessTools.GetCollectorReadiness(postgres, null, start, now, ct, offset));
            var page = doc.RootElement.GetProperty("waiting").EnumerateArray().Select(w => w.GetProperty("collector").GetString()!).ToList();
            names.UnionWith(page);
            if (!doc.RootElement.GetProperty("truncated").GetBoolean() || page.Count == 0)
            {
                return names;
            }

            offset += page.Count;
        }
    }

    private static async Task InsertSuccessAsync(NpgsqlConnection connection, int serverId, string serverName, string collector, DateTime at, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO collection_log (log_id, collection_time, server_id, server_name, collector_name, status, duration_ms, rows_collected)
VALUES ($1,$2,$3,$4,$5,'SUCCESS',10,5)", connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(DateTime.SpecifyKind(at, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(serverName);
        command.Parameters.AddWithValue(collector);
        await command.ExecuteNonQueryAsync(ct);
    }
}
