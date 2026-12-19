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
/// #12055: the analysis facts' sampled wait read (<c>PgTargetFactCollector.PgWaitSamplingSql</c>) counts a series first
/// seen after the window's first collection from 0, as <c>get_pg_wait_sampling</c> does, so <c>analyze_server</c> and the
/// tool agree. Five collections five minutes apart, the first holding one series only (under the 500-key cut):
/// <c>Lock:relation</c> in all five (100 to 140, 40 in the window), <c>IO:DataFileRead</c> first seen at the third
/// with 7 and 27 at the fourth (27 in the window, 20 when its first reading is lost), <c>LWLock:WALWrite</c> seen once, at
/// the last, with 5 (5 in the window, nothing when a lone reading reads 0). Gated on <c>DARLING_TEST_PG</c>.
/// </summary>
[Collection("live-postgres")]
public sealed class PgTargetSampledWaitFirstSeenLiveTests
{
    private const string ServerName = "darling-pg-target-sampled-wait-first-seen";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);

    [Fact]
    public async Task ASeriesFirstSeenMidWindow_KeepsItsFirstReading_InTheSampledWaitFacts()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the first-seen sampled-wait test.");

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

            var t0 = DateTime.SpecifyKind(DateTime.UtcNow.AddHours(-2), DateTimeKind.Unspecified);
            t0 = new DateTime(t0.Ticks - (t0.Ticks % TimeSpan.TicksPerMinute), DateTimeKind.Unspecified);

            /* The coverage witness the pass stamps first (one pg_database_stats row a minute): without it the window reads as unobserved. */
            using (var witness = new NpgsqlCommand(@"
INSERT INTO pg_database_stats
    (collection_id, collection_time, server_id, server_name, database_name,
     xact_commit, xact_rollback, blks_read, blks_hit, temp_files, temp_bytes, deadlocks, stats_reset)
SELECT $1 + n, $2 + (n * interval '1 minute'), $3, $4, 'appdb', 1000, 10, 100, 9000, 0, 0, 0, NULL
FROM generate_series(0, 21) AS n", connection))
            {
                witness.Parameters.AddWithValue(CollectionIdGenerator.Next() + 2_000_000L);
                witness.Parameters.AddWithValue(t0);
                witness.Parameters.AddWithValue(ServerId);
                witness.Parameters.AddWithValue(ServerName);
                await witness.ExecuteNonQueryAsync(ct);
            }

            /* (collection index, event type, event, query id, cumulative count). Every collection carries sampled_ms 30000. */
            var readings = new (int Collection, string Type, string Event, long QueryId, long Count)[]
            {
                (0, "Lock", "relation", 1, 100), (1, "Lock", "relation", 1, 110), (2, "Lock", "relation", 1, 120),
                (3, "Lock", "relation", 1, 130), (4, "Lock", "relation", 1, 140),
                (2, "IO", "DataFileRead", 2, 7), (3, "IO", "DataFileRead", 2, 27),
                (4, "LWLock", "WALWrite", 3, 5),
            };
            foreach (var (collection, type, waitEvent, queryId, count) in readings)
            {
                using var insert = new NpgsqlCommand(@"
INSERT INTO pg_wait_sampling
    (collection_id, collection_time, server_id, server_name, event_type, event, query_id, sample_count, profile_period_ms, backend_count, sampled_ms)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 1000, 1, 30000)", connection);
                insert.Parameters.AddWithValue(CollectionIdGenerator.Next());
                insert.Parameters.AddWithValue(t0.AddMinutes(5 * collection));
                insert.Parameters.AddWithValue(ServerId);
                insert.Parameters.AddWithValue(ServerName);
                insert.Parameters.AddWithValue(type);
                insert.Parameters.AddWithValue(waitEvent);
                insert.Parameters.AddWithValue(queryId);
                insert.Parameters.AddWithValue(count);
                await insert.ExecuteNonQueryAsync(ct);
            }

            var context = new AnalysisContext
            {
                ServerId = ServerId,
                ServerName = ServerName,
                TimeRangeStart = t0,
                TimeRangeEnd = t0.AddMinutes(21),
                ServerUtcOffset = TimeSpan.Zero,
                Coverage = new WindowCoverage { NominalMs = 21 * 60_000, ObservedMs = 21 * 60_000, SampleCount = 21 },
            };
            var facts = await new PgTargetFactCollector(postgres).CollectFactsAsync(context);
            var waits = facts.Where(f => f.Source == PgTargetSources.WaitsSource).ToList();

            var relation = Assert.Single(waits, f => f.Key == PgTargetFactKeys.WaitKey("Lock", "relation"));
            Assert.Equal(40, relation.Metadata[PgTargetScorer.WaitDeltaSamplesKey]);

            /* First seen at the third collection: its 7 are a count made inside the window, plus the 20 after. */
            var read = Assert.Single(waits, f => f.Key == PgTargetFactKeys.WaitKey("IO", "DataFileRead"));
            Assert.Equal(27, read.Metadata[PgTargetScorer.WaitDeltaSamplesKey]);

            /* One reading, at the last collection: 5, not 0 and absent. */
            var walWrite = Assert.Single(waits, f => f.Key == PgTargetFactKeys.WaitKey("LWLock", "WALWrite"));
            Assert.Equal(5, walWrite.Metadata[PgTargetScorer.WaitDeltaSamplesKey]);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM pg_database_stats WHERE server_id = {ServerId}; " +
            $"DELETE FROM pg_wait_sampling WHERE server_id = {ServerId}; " +
            $"DELETE FROM servers WHERE server_id = {ServerId};", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
