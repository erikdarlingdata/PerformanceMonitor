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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the test mints its own scratch store database through ScratchPostgres. */

/// <summary>
/// #12033: the four single-collector reads of the writer-only PostgreSQL collectors (<c>get_pg_autovacuum_health</c>, <c>get_pg_index_bloat</c>,
/// <c>get_pg_index_usage</c>, <c>get_pg_table_bloat</c>) answer <c>not_collected</c> on a server whose stored role is a read replica, with no rows and
/// with rows older than the window, for each of the four collectors. A writer and a role no connect has reported (NULL) answer as before: <c>empty</c>
/// or <c>unavailable</c>. The read that names no server carries the role the same way.
/// </summary>
public sealed class ReplicaWriterOnlyReadsLiveTests
{
    private const int ReplicaId = 12_033_001;
    private const int WriterId = 12_033_002;
    private const int UnreportedId = 12_033_003;
    private const string ReplicaName = "pg-replica";
    private const string WriterName = "pg-writer";
    private const string UnreportedName = "pg-unreported";
    private const int Major = 17;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>Each read and the collector whose gate it asks.</summary>
    private static readonly (string Collector, Func<NpgsqlDataSource, string, CancellationToken, Task<string>> Read)[] Reads =
    {
        ("pg_autovacuum_stats", (postgres, server, ct) => DarlingMcpPgAutovacuumTools.GetPgAutovacuumHealth(postgres, server, 24, cancellationToken: ct)),
        ("pg_index_bloat", (postgres, server, ct) => DarlingMcpPgIndexTools.GetPgIndexBloat(postgres, server, 24, cancellationToken: ct)),
        ("pg_index_usage_stats", (postgres, server, ct) => DarlingMcpPgIndexUsageTools.GetPgIndexUsage(postgres, server, 24, cancellationToken: ct)),
        ("pg_table_bloat_stats", (postgres, server, ct) => DarlingMcpPgTableBloatTools.GetPgTableBloat(postgres, server, 24, cancellationToken: ct)),
    };

    [Fact]
    public async Task AReplicasWriterOnlyReads_AnswerNotCollected_WithAndWithoutOlderRows_AndAWriterOrAnUnreportedRoleAnswersAsBefore()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the writer-only read replica test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

            await RegisterAsync(connection, ReplicaId, ReplicaName, true, ct);
            await RegisterAsync(connection, WriterId, WriterName, false, ct);
            await RegisterAsync(connection, UnreportedId, UnreportedName, null, ct);

            /* The recovery gate is what decides: the fleet gate names the four for a replica, and for neither of the other two. */
            var replicaGated = FleetEngineGatedCollectors.For(CollectorEngineCapability.UnknownEngineEdition, MonitoredEngineKind.Postgres, AwsRdsKind.None, null, 0, Major, true);
            var writerGated = FleetEngineGatedCollectors.For(CollectorEngineCapability.UnknownEngineEdition, MonitoredEngineKind.Postgres, AwsRdsKind.None, null, 0, Major, false);
            var unreportedGated = FleetEngineGatedCollectors.For(CollectorEngineCapability.UnknownEngineEdition, MonitoredEngineKind.Postgres, AwsRdsKind.None, null, 0, 0, null);
            Assert.All(Reads, r => Assert.Contains(r.Collector, replicaGated));
            Assert.All(Reads, r => Assert.DoesNotContain(r.Collector, writerGated));
            Assert.All(Reads, r => Assert.DoesNotContain(r.Collector, unreportedGated));

            /* No rows at all, then one row older than the 24 hour window for each of the four collectors. */
            for (var phase = 0; phase < 2; phase++)
            {
                if (phase == 1)
                {
                    var old = DateTime.UtcNow.AddHours(-30);
                    foreach (var (id, name) in new[] { (ReplicaId, ReplicaName), (WriterId, WriterName), (UnreportedId, UnreportedName) })
                    {
                        await SeedOldIndexUsageAsync(connection, id, name, old, ct);
                        await SeedOldTableBloatAsync(connection, id, name, old, ct);
                        await SeedOldAutovacuumAsync(connection, id, name, old, ct);
                        await SeedOldIndexBloatAsync(connection, id, name, old, ct);
                    }
                }

                foreach (var (collector, read) in Reads)
                {
                    using var replica = JsonDocument.Parse(await read(postgres, ReplicaName, ct));
                    Assert.Equal("not_collected", replica.RootElement.GetProperty("status").GetString());
                    Assert.Equal(
                        CollectorEngineCapability.NotCollectedMessage(ReplicaName, CollectorEngineCapability.UnknownEngineEdition, MonitoredEngineKind.Postgres, collector, AwsRdsKind.None, null, 0, Major, true),
                        replica.RootElement.GetProperty("message").GetString());

                    foreach (var server in new[] { WriterName, UnreportedName })
                    {
                        using var other = JsonDocument.Parse(await read(postgres, server, ct));
                        var status = other.RootElement.GetProperty("status").GetString();
                        Assert.Contains(status, new[] { "empty", "unavailable" });
                    }
                }
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// #12033: the read that names no server asks the same gate as the per-server read. A fleet of one read replica answers each writer-only collector's
    /// not_collected message, and a writer or a server whose role no connect has reported in the fleet leaves the answer null, so the caller keeps its own
    /// empty answer.
    /// </summary>
    [Fact]
    public async Task TheUnnamedFleetRead_CarriesTheRole_AReplicaOnlyFleetIsNotCollected_AndAnyOtherServerInTheFleetIsNot()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the writer-only read replica test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

            await RegisterAsync(connection, ReplicaId, ReplicaName, true, ct);
            foreach (var (collector, _) in Reads)
            {
                Assert.Equal(
                    DarlingEngineCapability.NotCollectedMessage(ReplicaName, CollectorEngineCapability.UnknownEngineEdition, MonitoredEngineKind.Postgres, collector, AwsRdsKind.None, null, 0, Major, true),
                    await DarlingEngineCapability.FleetNotCollectedMessageAsync(postgres, collector, ct));
            }

            await RegisterAsync(connection, UnreportedId, UnreportedName, null, ct);
            foreach (var (collector, _) in Reads)
            {
                Assert.Null(await DarlingEngineCapability.FleetNotCollectedMessageAsync(postgres, collector, ct));
            }

            await RegisterAsync(connection, WriterId, WriterName, false, ct);
            foreach (var (collector, _) in Reads)
            {
                Assert.Null(await DarlingEngineCapability.FleetNotCollectedMessageAsync(postgres, collector, ct));
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static async Task RegisterAsync(NpgsqlConnection connection, int serverId, string name, bool? inRecovery, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(
            """
            INSERT INTO servers (server_id, server_name, display_name, is_enabled, engine_kind, postgres_major_version, is_in_recovery, created_date, modified_date)
            VALUES ($1, $2, $2, TRUE, 'postgres', 17, $3, $4, $4)
            """, connection);
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(name);
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)inRecovery ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Boolean });
        command.Parameters.AddWithValue(DarlingMcpTestData.Naive(DateTime.UtcNow));
        await command.ExecuteNonQueryAsync(ct);
    }

    private static Task SeedOldIndexUsageAsync(NpgsqlConnection connection, int serverId, string serverName, DateTime at, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO pg_index_usage_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, index_name, index_scans,
     tuples_read, tuples_fetched, blocks_read, blocks_hit, index_bytes, table_bytes, is_unique, is_primary_key, is_valid, is_ready,
     is_replica_identity, is_partial, is_expression, supports_constraint, index_method, column_count, index_definition, stats_reset)
VALUES ($1,$2,$3,$4,'postgres','public','widget','widget_ix', 0, 0,0,0,5000, 1000000, 20000000, false,false,true,true, false,false,false,false, 'btree', 1,
        'CREATE INDEX x ON public.widget USING btree (grp)', NULL)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), serverId, serverName);

    private static Task SeedOldAutovacuumAsync(NpgsqlConnection connection, int serverId, string serverName, DateTime at, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO pg_autovacuum_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, live_tuples, dead_tuples, vacuum_threshold,
     mods_since_analyze, analyze_threshold, inserts_since_vacuum, insert_vacuum_threshold, autovacuum_disabled, total_bytes, autovacuum_count)
VALUES ($1,$2,$3,$4,'postgres','public','widget', 10000, 5000, 1000, 0, 500, 0, 1000, FALSE, 1000000, 1)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), serverId, serverName);

    private static Task SeedOldIndexBloatAsync(NpgsqlConnection connection, int serverId, string serverName, DateTime at, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO pg_index_bloat
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, index_name, index_bytes, skipped_reason,
     index_pages, table_rows, fillfactor, est_tuple_bytes, est_leaf_pages, est_bloat_pct, est_reclaimable_bytes, pgstattuple_available)
VALUES ($1,$2,$3,$4,'postgres','public','widget','widget_ix', 8192000, NULL, 1000, 5000000, 90, 40, 900, 10, 819200, TRUE)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), serverId, serverName);

    private static Task SeedOldTableBloatAsync(NpgsqlConnection connection, int serverId, string serverName, DateTime at, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO pg_table_bloat_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, heap_bytes, heap_pages, toast_bytes,
     index_bytes, live_tuples, dead_tuples, mods_since_analyze, last_analyzed, estimated_tuple_bytes, estimated_heap_pages, fillfactor,
     bloat_bytes_estimate, bloat_pct_estimate, estimate_unavailable, alignment_bytes, pgstattuple_available)
VALUES ($1,$2,$3,$4,'postgres','public','widget', 1000000000,122070,0, 0, 1000,0,0, $5, 100,100, 100, 3145728, 50.00, false, 8, false)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), serverId, serverName, DarlingMcpTestData.Naive(at.AddHours(-2)));
}
