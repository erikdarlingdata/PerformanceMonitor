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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12055 review fixes: every reader of the sampled wait profile applies the one rule for a series with no row at the window's first
/// collection. The window read, its tile twin, the contributors, the baseline arm and the Poison Wait statements read all difference it
/// from its first reading when the first collection is a sampler capture (it holds a series only when the series moved, or in a full
/// capture). They count that first reading in full only when the first collection is an extension-arm capture holding fewer than
/// <see cref="PgWaitSamplingCollector.SamplerTallyCap"/> keys, and none does when it holds that many (a series below the cut may return
/// with a history the window did not see). Gated on <c>DARLING_TEST_PG</c>.
/// </summary>
[Collection("live-postgres")]
public sealed class PgSampledWaitFirstSightingReadersLiveTests
{
    private const string ServerName = "darling-pg-sampled-first-sighting-readers";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);

    private const string CapServerName = "darling-pg-sampled-first-sighting-cap";
    private static readonly int CapServerId = ServerIdHelper.GetDeterministicHashCode(CapServerName);

    /// <summary>Four collections five minutes apart. Lock:relation (query 1) is in all four, 10 samples a step, and alone in the first.
    /// IO:DataFileRead (query 2) is first seen at the second with 60, then 70 and 80. IO:DataFileRead for query 4 is seen once, at the last,
    /// with 5. Each collection has sampled_ms 30000 and a 1000 ms period, so a collection's rate is its samples moved times 1000 over 30 s.</summary>
    private static readonly (int Collection, string Type, string Event, long QueryId, long Count)[] Readings =
    [
        (0, "Lock", "relation", 1, 100), (1, "Lock", "relation", 1, 110), (2, "Lock", "relation", 1, 120), (3, "Lock", "relation", 1, 130),
        (1, "IO", "DataFileRead", 2, 60), (2, "IO", "DataFileRead", 2, 70), (3, "IO", "DataFileRead", 2, 80),
        (3, "IO", "DataFileRead", 4, 5),
    ];

    [Fact]
    public async Task ASeriesFirstSeenAfterASamplerFirstCollection_IsDifferencedFromItsFirstReading_InTheAnomalyBaselineAndPoisonReads()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the first-sighting readers test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, MonitoredEngineKind.Postgres, 17, ct);

            var t0 = DateTime.SpecifyKind(DateTime.UtcNow.AddDays(-2), DateTimeKind.Unspecified);
            t0 = new DateTime(t0.Ticks - (t0.Ticks % TimeSpan.TicksPerHour), DateTimeKind.Unspecified);
            foreach (var (collection, type, waitEvent, queryId, count) in Readings)
            {
                await InsertAsync(connection, ServerId, ServerName, t0.AddMinutes(5 * collection), type, waitEvent, queryId, count, ct);
            }

            var windowEnd = t0.AddMinutes(16);

            /* The window read: per collection (samples moved x 1000 / 30 s): 333.3 (Lock 10; query 2's first reading, 60, is its base), 666.7 (10 + 10),
               666.7 (10 + 10; query 4's lone reading has nothing to difference), a total of 50,000 and a peak of 666.7. */
            await using (var window = postgres.CreateCommand(PgTargetAnomalyDetector.SampledWaitRateWindowSql))
            {
                BindWindow(window, ServerId, t0, windowEnd);
                await using var reader = await window.ExecuteReaderAsync(ct);
                Assert.True(await reader.ReadAsync(ct));
                Assert.Equal(666.6667, Convert.ToDouble(reader.GetValue(0)), precision: 3);
                Assert.Equal(50_000.0, Convert.ToDouble(reader.GetValue(2)), precision: 3);
            }

            /* The tile twin sums to the same total. */
            await using (var tile = postgres.CreateCommand(PgTargetAnomalyDetector.SampledWaitRateTileWindowSql))
            {
                BindWindow(tile, ServerId, t0, windowEnd);
                tile.Parameters.AddWithValue(DateTime.SpecifyKind(new DateTime(2000, 1, 1), DateTimeKind.Unspecified));
                tile.Parameters.AddWithValue(0);
                tile.Parameters.AddWithValue(0);
                await using var reader = await tile.ExecuteReaderAsync(ct);
                var total = 0.0;
                while (await reader.ReadAsync(ct))
                {
                    total += reader.IsDBNull(3) ? 0.0 : Convert.ToDouble(reader.GetValue(3));
                }

                Assert.Equal(50_000.0, total, precision: 3);
            }

            /* The contributors: IO:DataFileRead is query 2's 10 + 10 = 20 samples, in ms; query 4's lone reading adds none. */
            var contributors = new Dictionary<string, double>();
            await using (var contrib = postgres.CreateCommand(PgTargetAnomalyDetector.SampledWaitContribWindowSql))
            {
                BindWindow(contrib, ServerId, t0, windowEnd);
                await using var reader = await contrib.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    contributors[reader.GetString(0) + ":" + reader.GetString(1)] = Convert.ToDouble(reader.GetValue(2));
                }
            }

            Assert.Equal(20_000.0, contributors["IO:DataFileRead"], precision: 3);
            Assert.Equal(30_000.0, contributors["Lock:relation"], precision: 3);

            /* The baseline arm reads the same rows the same way: three rated collections at 333.3, 666.7 and 666.7. */
            var baselines = new PgTargetBaselineProvider(postgres);
            var bucket = await baselines.GetBaselineAsync(ServerId, MetricNames.PgSampledWaitMsPerSec, DateTime.UtcNow, ct);
            Assert.Equal(3, bucket.SampleCount);
            Assert.Equal((333.3333 + 666.6667 + 666.6667) / 3.0, bucket.Mean, precision: 2);

            /* The Poison Wait statements: query 2 is 20 samples (80 less its first reading, 60); query 4, read once, has none and is left out. */
            await using var poison = postgres.CreateCommand(DarlingPostgresAlertReadAdapter.PoisonStatementsSampledSql);
            poison.Parameters.AddWithValue(ServerId);
            poison.Parameters.AddWithValue(t0);
            poison.Parameters.AddWithValue("IO");
            poison.Parameters.AddWithValue("DataFileRead");
            var statements = new List<(long QueryId, long Samples)>();
            await using (var reader = await poison.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    statements.Add((reader.GetInt64(0), reader.GetInt64(1)));
                }
            }

            Assert.Equal(new[] { (2L, 20L) }, statements.ToArray());
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// The 500-key guard: a first collection holding <see cref="PgWaitSamplingCollector.SamplerTallyCap"/> keys may have cut a series
    /// that returns later, so its first reading in the window (200, a count with history) is not a count made inside it. With one
    /// key fewer in that first collection the same series is counted in full. The first collection is an extension-arm capture
    /// (sampled_ms NULL), the only first collection whose absent series count from 0. Read through the paged tool read, the statement
    /// waits read, the facts read and the anomaly window read, so a guard dropped from any one of them fails here.
    /// </summary>
    [Fact]
    public async Task AFirstCollectionAtTheKeyCap_DoesNotCountAReturningSeriesInFull_AndOneKeyFewerDoes()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the key cap test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, CapServerId, CapServerName, MonitoredEngineKind.Postgres, 17, ct);

            var t0 = DateTime.SpecifyKind(DateTime.UtcNow.AddHours(-2), DateTimeKind.Unspecified);
            t0 = new DateTime(t0.Ticks - (t0.Ticks % TimeSpan.TicksPerMinute), DateTimeKind.Unspecified);
            await using (var witness = new NpgsqlCommand(@"
INSERT INTO pg_database_stats
    (collection_id, collection_time, server_id, server_name, database_name,
     xact_commit, xact_rollback, blks_read, blks_hit, temp_files, temp_bytes, deadlocks, stats_reset)
SELECT $1 + n, $2 + (n * interval '1 minute'), $3, $4, 'appdb', 1000, 10, 100, 9000, 0, 0, 0, NULL
FROM generate_series(0, 6) AS n", connection))
            {
                witness.Parameters.AddWithValue(CollectionIdGenerator.Next() + 2_000_000L);
                witness.Parameters.AddWithValue(t0);
                witness.Parameters.AddWithValue(CapServerId);
                witness.Parameters.AddWithValue(CapServerName);
                await witness.ExecuteNonQueryAsync(ct);
            }


            var t1 = t0.AddMinutes(5);
            var windowEnd = t0.AddMinutes(6);
            const long Returning = 99_999;

            async Task<(long Reader, long Facts, double Anomaly, long StatementWaits)> ReadAllAsync()
            {
                var page = await DarlingPgWaitSamplingReader.GetPgWaitSamplingPageAsync(postgres, CapServerId, t0, windowEnd, 1_000, ct);
                var readerSamples = page.Rows.Where(r => r.QueryId == Returning).Sum(r => r.SampleCount);

                var statementWaits = await DarlingPgWaitSamplingReader.GetStatementWaitsAsync(postgres, CapServerId, t0, windowEnd, [Returning], ct);
                var statementSamples = statementWaits.TryGetValue(Returning, out var waits) ? waits.Sum(w => w.SampleCount) : 0;

                var context = new AnalysisContext
                {
                    ServerId = CapServerId,
                    ServerName = CapServerName,
                    TimeRangeStart = t0,
                    TimeRangeEnd = windowEnd,
                    ServerUtcOffset = TimeSpan.Zero,
                    Coverage = new WindowCoverage { NominalMs = 6 * 60_000, ObservedMs = 6 * 60_000, SampleCount = 6 },
                };
                var facts = await new PgTargetFactCollector(postgres).CollectFactsAsync(context);
                var factSamples = facts.Where(f => f.Source == PgTargetSources.WaitsSource && f.Key == PgTargetFactKeys.WaitKey("IO", "DataFileRead"))
                    .Sum(f => Convert.ToInt64(f.Metadata[PgTargetScorer.WaitDeltaSamplesKey]));

                double total;
                await using (var window = postgres.CreateCommand(PgTargetAnomalyDetector.SampledWaitRateWindowSql))
                {
                    BindWindow(window, CapServerId, t0, windowEnd);
                    await using var reader = await window.ExecuteReaderAsync(ct);
                    Assert.True(await reader.ReadAsync(ct));
                    total = reader.IsDBNull(2) ? 0.0 : Convert.ToDouble(reader.GetValue(2));
                }

                return (readerSamples, factSamples, total, statementSamples);
            }

            /* First collection: SamplerTallyCap keys, query ids 1..cap, on Lock:relation, 10 samples each. Second: the same keys with
               the first one moved to 20, plus a series (IO:DataFileRead, 99,999) that was not in the first collection. */
            await InsertKeysAsync(connection, t0, 1, PgWaitSamplingCollector.SamplerTallyCap, 10, sampledMs: null, ct);
            await InsertKeysAsync(connection, t1, 1, PgWaitSamplingCollector.SamplerTallyCap, 10, sampledMs: 30000, ct);
            await InsertAsync(connection, CapServerId, CapServerName, t1, "Lock", "relation", 1, 20, ct, replace: true);
            await InsertAsync(connection, CapServerId, CapServerName, t1, "IO", "DataFileRead", Returning, 200, ct);
            /* One instrument wrote both collections: a change of instrument would start the window at the second one (#13412). */
            await using (var extension = new NpgsqlCommand("UPDATE pg_wait_sampling SET sampled_ms = NULL WHERE server_id = $1", connection))
            {
                extension.Parameters.AddWithValue(CapServerId);
                await extension.ExecuteNonQueryAsync(ct);
            }

            /* At the cap: not counted in full. Its 200 are the base and nothing moved, so it is absent from the tool read and the fact. */
            var atCap = await ReadAllAsync();
            Assert.Equal(0, atCap.Reader);
            Assert.Equal(0, atCap.StatementWaits);
            Assert.Equal(0, atCap.Facts);
            Assert.Equal(10_000.0, atCap.Anomaly, precision: 3);

            /* One key fewer in the first collection (key 2 removed from it): the series is now counted in full by every read, and so is key 2's
               own first sighting at the second collection (10 samples, 10,000 ms, in the anomaly total). */
            await using (var remove = new NpgsqlCommand(
                "DELETE FROM pg_wait_sampling WHERE server_id = $1 AND collection_time = $2 AND query_id = 2", connection))
            {
                remove.Parameters.AddWithValue(CapServerId);
                remove.Parameters.AddWithValue(t0);
                Assert.Equal(1, await remove.ExecuteNonQueryAsync(ct));
            }

            var belowCap = await ReadAllAsync();
            Assert.Equal(200, belowCap.Reader);
            Assert.Equal(200, belowCap.StatementWaits);
            Assert.Equal(200, belowCap.Facts);
            Assert.Equal(10_000.0 + 10_000.0 + 200_000.0, belowCap.Anomaly, precision: 3);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static void BindWindow(NpgsqlCommand command, int serverId, DateTime start, DateTime end)
    {
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
    }

    private static async Task InsertKeysAsync(NpgsqlConnection connection, DateTime at, long firstQueryId, int count, long sampleCount, long? sampledMs, CancellationToken ct)
    {
        await using var insert = new NpgsqlCommand(@"
INSERT INTO pg_wait_sampling
    (collection_id, collection_time, server_id, server_name, event_type, event, query_id, sample_count, profile_period_ms, backend_count, sampled_ms)
SELECT $1 + n, $2, $3, $4, 'Lock', 'relation', $5 + n, $6, 1000, 1, $8
FROM generate_series(0, $7 - 1) AS n", connection);
        insert.Parameters.AddWithValue(CollectionIdGenerator.Next());
        insert.Parameters.AddWithValue(at);
        insert.Parameters.AddWithValue(CapServerId);
        insert.Parameters.AddWithValue(CapServerName);
        insert.Parameters.AddWithValue(firstQueryId);
        insert.Parameters.AddWithValue(sampleCount);
        insert.Parameters.AddWithValue(count);
        insert.Parameters.Add(new NpgsqlParameter { Value = (object?)sampledMs ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bigint });
        await insert.ExecuteNonQueryAsync(ct);
    }

    private static async Task InsertAsync(
        NpgsqlConnection connection, int serverId, string serverName, DateTime at, string type, string waitEvent, long queryId, long count,
        CancellationToken ct, bool replace = false)
    {
        if (replace)
        {
            await using var delete = new NpgsqlCommand(
                "DELETE FROM pg_wait_sampling WHERE server_id = $1 AND collection_time = $2 AND query_id = $3", connection);
            delete.Parameters.AddWithValue(serverId);
            delete.Parameters.AddWithValue(at);
            delete.Parameters.AddWithValue(queryId);
            await delete.ExecuteNonQueryAsync(ct);
        }

        await using var insert = new NpgsqlCommand(@"
INSERT INTO pg_wait_sampling
    (collection_id, collection_time, server_id, server_name, event_type, event, query_id, sample_count, profile_period_ms, backend_count, sampled_ms)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 1000, 1, 30000)", connection);
        insert.Parameters.AddWithValue(CollectionIdGenerator.Next());
        insert.Parameters.AddWithValue(at);
        insert.Parameters.AddWithValue(serverId);
        insert.Parameters.AddWithValue(serverName);
        insert.Parameters.AddWithValue(type);
        insert.Parameters.AddWithValue(waitEvent);
        insert.Parameters.AddWithValue(queryId);
        insert.Parameters.AddWithValue(count);
        await insert.ExecuteNonQueryAsync(ct);
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var cleanup = new NpgsqlCommand(
            $"DELETE FROM pg_database_stats WHERE server_id IN ({ServerId}, {CapServerId}); " +
            $"DELETE FROM pg_wait_sampling WHERE server_id IN ({ServerId}, {CapServerId}); " +
            $"DELETE FROM servers WHERE server_id IN ({ServerId}, {CapServerId});", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
