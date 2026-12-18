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
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12055: since the sampler arm runs on Aurora, an Aurora target holds rows in BOTH <c>pg_wait_stats</c> (the engine's
/// server-level counters) and <c>pg_wait_sampling</c> (by statement, from the sampler). The readers that combine waits for one
/// target take the server-level figure from one source and never the sum, and the by-statement read answers from the sampler
/// rows. The planting is the heavy shape of <c>PgTargetWaitLiveTests</c> in one set-based statement per table: the engine side
/// holds 12 s of Lock:Relation wait a minute (0.20 of a backend), the sampler side a very different 20 s of Lock:relation per 30 s
/// watched (0.67), so a fact built from the sampler or from a blend of the two cannot equal 0.20.
///
/// <para>Gated on <c>DARLING_TEST_PG</c>; <c>[Collection("live-postgres")]</c>; cleanup through <see cref="LiveStoreCleanup"/>.</para>
/// </summary>
[Collection("live-postgres")]
public sealed class PgAuroraWaitSamplerLiveTests
{
    private const string AuroraName = "darling-pg-aurora-wait-sampler-e2e";
    private static readonly int AuroraId = ServerIdHelper.GetDeterministicHashCode(AuroraName);

    [Fact]
    public async Task AnAuroraTargetWithBothWaitSources_TakesItsServerLevelWaitsFromTheEngineCountersAlone_AndNamesStatementsFromTheSampler()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the Aurora wait sampler e2e.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, AuroraId, AuroraName, MonitoredEngineKind.AuroraPostgres, 17, ct);

            var windowEnd = TruncateToMinutes(DateTime.UtcNow).AddMinutes(-1);
            var windowStart = windowEnd.AddHours(-4);

            /* The gate and the coverage witness: 25 h of span, one row a minute across the window. */
            await PgTargetFactCollectorTests.PlantDatabaseStatsAsync(connection, AuroraId, AuroraName, windowEnd.AddHours(-25), ct);
            await PlantAsync(connection, @"
INSERT INTO pg_database_stats
    (collection_id, collection_time, server_id, server_name, database_name,
     xact_commit, xact_rollback, blks_read, blks_hit, temp_files, temp_bytes, deadlocks, stats_reset)
SELECT $1 + n, $2 + (n * interval '1 minute'), $3, $4, 'appdb', 1000, 10, 100, 9000, 0, 0, 0, NULL
FROM generate_series(-1, 240) AS n", ct, CollectionIdGenerator.Next() + 4_000_000L, windowStart, AuroraId, AuroraName);

            /* The engine counters: 241 collections a minute apart, each carrying its 60 s interval. Lock:Relation 12 s of wait,
               IO:DataFileRead 30 s. The relation fact is 12 / 60 = 0.20 of a backend. */
            await PlantAsync(connection, @"
INSERT INTO pg_wait_stats
    (collection_id, collection_time, server_id, server_name, wait_type_id, wait_event_id, wait_type, wait_event,
     waits, wait_time_us, delta_waits, delta_wait_time_us, sample_interval_seconds)
SELECT $1 + n, $2 + (n * interval '1 minute'), $3, $4, e.type_id, e.event_id, e.wait_type, e.wait_event,
       1000000, 1000000000000, e.delta_waits, e.delta_us, 60
FROM generate_series(0, 240) AS n
CROSS JOIN (VALUES (3, 3 << 24 | 1, 'Lock', 'Relation', 12::bigint, 12000000::bigint),
                   (10, 10 << 24 | 2, 'IO', 'DataFileRead', 3000::bigint, 30000000::bigint)) AS e(type_id, event_id, wait_type, wait_event, delta_waits, delta_us)",
                ct, CollectionIdGenerator.Next() + 5_000_000L, windowStart, AuroraId, AuroraName);

            /* The sampler's rows on the same target: a collection every five minutes, 30 s watched each (sampled_ms), one-second
               period, cumulative counts. Lock:relation gains 20 samples a cycle under statement 1001 (20 s in 30 s watched = 0.67),
               IO:DataFileRead 6 under statement 1003. */
            await PlantAsync(connection, @"
INSERT INTO pg_wait_sampling
    (collection_id, collection_time, server_id, server_name, event_type, event, query_id, sample_count, profile_period_ms, backend_count, sampled_ms)
SELECT $1 + n, $2 + (n * interval '5 minutes'), $3, $4, s.event_type, s.event, s.query_id,
       100000 + (n * s.per_cycle), 1000, 3, 30000
FROM generate_series(0, 48) AS n
CROSS JOIN (VALUES ('Lock', 'relation', 1001::bigint, 20), ('IO', 'DataFileRead', 1003::bigint, 6)) AS s(event_type, event, query_id, per_cycle)",
                ct, CollectionIdGenerator.Next() + 6_000_000L, windowStart, AuroraId, AuroraName);

            /* Analysis wait facts: the engine's profile wins, says it suppressed the sampled one, and carries no sampled grade. */
            var collector = new PgTargetFactCollector(postgres);
            var facts = await collector.CollectFactsAsync(new AnalysisContext
            {
                ServerId = AuroraId,
                ServerName = AuroraName,
                TimeRangeStart = windowStart,
                TimeRangeEnd = windowEnd,
                ServerUtcOffset = TimeSpan.Zero,
            });
            var waits = facts.Where(f => f.Source == PgTargetSources.WaitsSource).ToList();
            var relation = Assert.Single(waits, f => f.Key == PgTargetFactKeys.WaitKey("Lock", "relation"));
            Assert.Equal(0.20, relation.Value, precision: 6);
            Assert.Equal(1, relation.Metadata[PgTargetScorer.WaitSampledSuppressedByExactKey]);
            Assert.False(relation.Metadata.ContainsKey(PgTargetScorer.WaitIsSampledKey));
            Assert.All(waits, f => Assert.Equal(1, f.Metadata[PgTargetScorer.WaitSampledSuppressedByExactKey]));

            /* The by-statement read answers from the sampler rows on Aurora. */
            var page = await DarlingPgWaitSamplingReader.GetPgWaitSamplingPageAsync(postgres, AuroraId, windowStart, windowEnd, 20, ct);
            var statement = Assert.Single(page.Rows, r => r.QueryId == 1001);
            Assert.Equal("Lock", statement.EventType);
            Assert.Equal(48 * 20, statement.SampleCount);

            /* And the trend stays on the engine's counters for an Aurora target, not the sampler's table. */
            Assert.Equal(DarlingPgTrendReader.PgWaitTrendArm.EngineCumulative,
                await DarlingPgTrendReader.GetWaitTrendArmAsync(postgres, AuroraId, ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static DateTime TruncateToMinutes(DateTime value) =>
        DateTime.SpecifyKind(new DateTime(value.Ticks - (value.Ticks % TimeSpan.TicksPerMinute)), DateTimeKind.Unspecified);

    private static async Task PlantAsync(NpgsqlConnection connection, string sql, CancellationToken ct, long collectionIdBase, DateTime start, int serverId, string serverName)
    {
        using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddWithValue(collectionIdBase);
        command.Parameters.AddWithValue(start);
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(serverName);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM pg_database_stats WHERE server_id = {AuroraId}; " +
            $"DELETE FROM pg_wait_stats WHERE server_id = {AuroraId}; " +
            $"DELETE FROM pg_wait_sampling WHERE server_id = {AuroraId}; " +
            $"DELETE FROM analysis_findings WHERE server_id = {AuroraId}; " +
            $"DELETE FROM analysis_muted WHERE server_id = {AuroraId}; " +
            $"DELETE FROM servers WHERE server_id = {AuroraId};", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
