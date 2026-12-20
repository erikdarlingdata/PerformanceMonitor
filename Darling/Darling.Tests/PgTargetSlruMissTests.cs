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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12136: <c>PG_SLRU_MISS</c>. The fact collector differences planted <c>pg_slru_stats</c> rows over a four-hour window, the scorer grades the fact it
/// returns and the advice composes from it. Each fires-test fails on the old code, which had no such key, and the reset test fails with the reset guard removed.
/// </summary>
[Collection("live-postgres")]
public sealed class PgTargetSlruMissTests
{
    private const string BusyName = "darling-pg-slru-busy";
    private static readonly int BusyId = ServerIdHelper.GetDeterministicHashCode(BusyName);
    private const string IdleName = "darling-pg-slru-idle";
    private static readonly int IdleId = ServerIdHelper.GetDeterministicHashCode(IdleName);
    private const string ResetName = "darling-pg-slru-reset";
    private static readonly int ResetId = ServerIdHelper.GetDeterministicHashCode(ResetName);
    private const string ModernName = "darling-pg-slru-modern";
    private static readonly int ModernId = ServerIdHelper.GetDeterministicHashCode(ModernName);
    private const string LiveName = "darling-pg-slru-live";
    private static readonly int LiveId = ServerIdHelper.GetDeterministicHashCode(LiveName);

    private const string MovedName = "darling-pg-slru-moved";
    private static readonly int MovedId = ServerIdHelper.GetDeterministicHashCode(MovedName);
    private const string MovedReadName = "darling-pg-slru-moved-read";
    private static readonly int MovedReadId = ServerIdHelper.GetDeterministicHashCode(MovedReadName);

    private static readonly int[] AllIds = [BusyId, IdleId, ResetId, ModernId, LiveId, MovedId, MovedReadId];

    [Fact]
    public async Task HighSubtransReadShare_IsAFinding_WithTheSubtransactionCauseAndNoSettingBefore17()
    {
        /* PostgreSQL 16, five-minute samples over four hours: Subtrans reads 500 of every 2,500 block accesses (20 percent), Xact is healthy (0 percent). */
        var facts = await CollectAsync(BusyId, BusyName, major: 16,
            [("Subtrans", 2000, 500, int.MaxValue, 0, 0), ("Xact", 5000, 0, int.MaxValue, 0, 0)]);

        var fact = Assert.Single(facts, f => f.Key == PgTargetFactKeys.SlruMiss);
        Assert.Equal(PgTargetSources.WriteSource, fact.Source);
        Assert.Equal(20.0, fact.Value, precision: 6);
        Assert.Equal(20.0, fact.Metadata["subtrans_read_pct"], precision: 6);
        Assert.Equal(0.0, fact.Metadata["xact_read_pct"], precision: 6);
        Assert.Equal(48 * 2500, fact.Metadata["subtrans_blocks"]);
        Assert.InRange(PgTargetScorer.ScoreBase(fact), 0.5, 1.0);

        var block = PgTargetAdvice.Compose(PgTargetFactKeys.SlruMiss, new Dictionary<string, Fact> { [PgTargetFactKeys.SlruMiss] = fact })!;
        Assert.Contains("Subtrans cache is reading 20 percent", block.Headline, StringComparison.Ordinal);
        Assert.Contains("more than 64 subtransactions", block.Investigation, StringComparison.Ordinal);
        Assert.Contains("SAVEPOINT", block.Investigation, StringComparison.Ordinal);
        Assert.Contains("pg_stat_get_backend_subxact", block.Remediation, StringComparison.Ordinal);
        Assert.Contains("compile time", block.Remediation, StringComparison.Ordinal);
        Assert.DoesNotContain("ALTER SYSTEM", block.Remediation, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AnIdleServer_UnderTheBlockFloor_EmitsNothing_EvenAtAHighReadShare()
    {
        /* Subtrans reads half of its accesses, but 48 intervals of 150 accesses is 7,200 blocks, under the 10,000 floor. */
        var facts = await CollectAsync(IdleId, IdleName, major: 16, [("Subtrans", 75, 75, int.MaxValue, 0, 0)]);

        Assert.DoesNotContain(facts, f => f.Key == PgTargetFactKeys.SlruMiss);
    }

    [Fact]
    public async Task AStatsResetBetweenSamples_IsLeftOut_SoItNeverReadsAsMisses()
    {
        /* Healthy counters (10 hits a step, no reads), then a reset at step 20: the post-reset counters carry 60,000 reads and 50,000 hits that
           accrued since the reset, a 54 percent share and over the floor if that interval were differenced. The guard leaves it out, so the 47
           healthy intervals (470 blocks) are all that counts and nothing is measured. */
        var facts = await CollectAsync(ResetId, ResetName, major: 16, [("Subtrans", 10, 0, 20, 50_000, 60_000)]);

        Assert.DoesNotContain(facts, f => f.Key == PgTargetFactKeys.SlruMiss);
    }

    [Fact]
    public async Task AMoveToAnotherInstance_WithEqualStatsReset_IsLeftOut_SoTheDifferenceBetweenInstancesNeverReadsAsMisses()
    {
        /* A failover or a re-point of the same target: stats_reset is NULL-equal on both sides (it never moves in this test), the second instance's counters are higher by
           60,000 reads and 50,000 hits, and only postmaster_start_time differs. Differenced as one interval that would be a 54 percent share over the floor. */
        var facts = await CollectAsync(MovedId, MovedName, major: 16, [("Subtrans", 10, 0, 20, 50_000, 60_000)], moveInstance: true);

        Assert.DoesNotContain(facts, f => f.Key == PgTargetFactKeys.SlruMiss);
    }

    [Fact]
    public async Task TheReader_LeavesOutAnIntervalWhereThePostmasterStartTimeMoved_AndReportsNoSampleYetUntilTwoSamplesExist()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the SLRU live test.");
        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            await DeleteRowsAsync(connection, ct);
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, MovedReadId, MovedReadName, MonitoredEngineKind.Postgres, 16, ct);
            var start = DateTime.UtcNow.AddMinutes(-30);
            await InsertSampleAsync(connection, ct, start, hit: 100, read: 10, postmasterStart: new DateTime(2020, 2, 1, 0, 0, 0, DateTimeKind.Unspecified));

            await using var postgres = NpgsqlDataSource.Create(cs!);
            var one = await DarlingPgWriteStatsReader.GetPgSlruAsync(postgres, MovedReadId, start.AddMinutes(-1), DateTime.UtcNow, ct);
            Assert.Equal(1, Assert.Single(one).Samples);
            Assert.False(DarlingPgWriteStatsReader.HasDifferencedSample(one));

            /* The second sample is another instance: stats_reset NULL on both, counters higher, postmaster_start_time moved. */
            await InsertSampleAsync(connection, ct, start.AddMinutes(5), hit: 70_000, read: 60_000, postmasterStart: new DateTime(2020, 3, 1, 0, 0, 0, DateTimeKind.Unspecified));
            var moved = Assert.Single(await DarlingPgWriteStatsReader.GetPgSlruAsync(postgres, MovedReadId, start.AddMinutes(-1), DateTime.UtcNow, ct));
            Assert.Equal(2, moved.Samples);
            Assert.True(DarlingPgWriteStatsReader.HasDifferencedSample([moved]));
            Assert.True(moved.ResetDuringWindow);
            Assert.Equal(0, moved.BlksHit);
            Assert.Equal(0, moved.BlksRead);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static Task InsertSampleAsync(NpgsqlConnection connection, CancellationToken ct, DateTime at, long hit, long read, DateTime postmasterStart) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_slru_stats (collection_id, collection_time, server_id, server_name, name, blks_zeroed, blks_hit, blks_read, blks_written, blks_exists, flushes, truncates, stats_reset, postmaster_start_time)
VALUES ($1, $2, $3, $4, 'Xact', 0, $5, $6, 0, 0, 0, 0, NULL, $7)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), MovedReadId, MovedReadName, hit, read, postmasterStart);

    [Fact]
    public async Task OnPostgres17_TheLongerNamesAreRead_AndTheAdviceGivesTheSettingLineFromTheSnapshot()
    {
        /* PostgreSQL 17 names the cache subtransaction. subtransaction_buffers is 1,024 blocks in the snapshot, so the line is a step to 4,096. */
        var facts = await CollectAsync(ModernId, ModernName, major: 17, [("subtransaction", 2000, 500, int.MaxValue, 0, 0)],
            config: [("subtransaction_buffers", "1024")]);

        var fact = Assert.Single(facts, f => f.Key == PgTargetFactKeys.SlruMiss);
        Assert.Equal(1024, fact.Metadata["subtrans_buffers_setting"]);
        var block = PgTargetAdvice.Compose(PgTargetFactKeys.SlruMiss, new Dictionary<string, Fact> { [PgTargetFactKeys.SlruMiss] = fact })!;
        Assert.Contains("now 1,024 blocks of 8 kB", block.Remediation, StringComparison.Ordinal);
        Assert.Contains("ALTER SYSTEM SET subtransaction_buffers = 4096", block.Remediation, StringComparison.Ordinal);
        Assert.Contains("restart", block.Remediation, StringComparison.Ordinal);
    }

    [Fact]
    public void MultiXactAdvice_NamesRowLocking_AndTheCeilingCaseNamesNoSettingLine()
    {
        var multi = new Fact
        {
            Source = PgTargetSources.WriteSource, Key = PgTargetFactKeys.SlruMiss, Value = 30,
            Metadata =
            {
                ["pg_major"] = 17, ["multixact_member_read_pct"] = 30, ["multixact_member_blocks"] = 50_000, ["multixact_member_reads"] = 15_000,
                ["multixact_member_buffers_setting"] = 131072,
            },
        };
        var block = PgTargetAdvice.Compose(PgTargetFactKeys.SlruMiss, new Dictionary<string, Fact> { [PgTargetFactKeys.SlruMiss] = multi })!;
        Assert.Contains("FOR KEY SHARE", block.Investigation, StringComparison.Ordinal);
        Assert.Contains("foreign key", block.Remediation, StringComparison.Ordinal);
        Assert.DoesNotContain("ALTER SYSTEM", block.Remediation, StringComparison.Ordinal);
        Assert.Contains("ceiling", block.Remediation, StringComparison.Ordinal);

        /* Below the concerning line the fact scores nothing, so it is not "fired". */
        Assert.Equal(0.0, PgTargetScorer.ScoreBase(new Fact { Source = PgTargetSources.WriteSource, Key = PgTargetFactKeys.SlruMiss, Value = 9.9 }));
    }

    [Fact]
    public async Task TheCollectorQuery_RunsOnTheTestServer_AndTheStoredRowsAreDifferencedByTheReader()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the SLRU live test.");
        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.SkipWhen(connection.PostgreSqlVersion.Major < PgSlruStatsCollector.FirstMajor, "pg_stat_slru needs PostgreSQL 13.");

        var bodySucceeded = false;
        try
        {
            await DeleteRowsAsync(connection, ct);
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, LiveId, LiveName, MonitoredEngineKind.Postgres, connection.PostgreSqlVersion.Major, ct);

            var start = DateTime.UtcNow.AddMinutes(-30);
            var perSample = 0;
            for (var sample = 0; sample < 2; sample++)
            {
                List<PgSlruStatsCollector.Row> rows;
                await using (var command = new NpgsqlCommand(PgSlruStatsCollector.BuildQueryText(), connection))
                await using (var reader = await command.ExecuteReaderAsync(ct))
                    rows = await PgSlruStatsCollector.Instance.ReadAsync(reader, null!, ct);
                Assert.Contains(rows, r => string.Equals(r.Name, "Xact", StringComparison.OrdinalIgnoreCase) || string.Equals(r.Name, "transaction", StringComparison.OrdinalIgnoreCase));
                perSample = rows.Count;
                Assert.All(rows, r => Assert.NotNull(r.PostmasterStartTime));
                foreach (var row in rows)
                {
                    await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_slru_stats (collection_id, collection_time, server_id, server_name, name, blks_zeroed, blks_hit, blks_read, blks_written, blks_exists, flushes, truncates, stats_reset, postmaster_start_time)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)",
                        CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(start.AddMinutes(sample * 5)), LiveId, LiveName, row.Name, row.BlksZeroed, row.BlksHit,
                        row.BlksRead, row.BlksWritten, row.BlksExists, row.Flushes, row.Truncates, row.StatsReset, row.PostmasterStartTime);
                }
            }

            await using var postgres = NpgsqlDataSource.Create(cs!);
            var read = await DarlingPgWriteStatsReader.GetPgSlruAsync(postgres, LiveId, start.AddMinutes(-1), DateTime.UtcNow, ct);
            Assert.Equal(perSample, read.Count);
            Assert.All(read, r => Assert.True(r.Samples == 2 && r.BlksHit >= 0 && r.BlksRead >= 0));
            Assert.True(DarlingPgWriteStatsReader.HasDifferencedSample(read));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>Plants five-minute cumulative rows for each cache over a four-hour window and returns the facts the collector builds. A cache tuple is
    /// (name, hits a step, reads a step, step at which the reset happens, hits and reads that accrued since the reset by the first post-reset row).</summary>
    private static async Task<List<Fact>> CollectAsync(
        int serverId, string serverName, int major, (string Name, long Hit, long Read, int ResetAt, long ResetHit, long ResetRead)[] caches,
        (string Name, string Setting)[]? config = null, bool moveInstance = false)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the SLRU e2e.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, serverId, serverName, MonitoredEngineKind.Postgres, major, ct);
            var windowEnd = DateTime.UtcNow;
            windowEnd = new DateTime(windowEnd.Year, windowEnd.Month, windowEnd.Day, windowEnd.Hour, windowEnd.Minute, 0, DateTimeKind.Unspecified).AddMinutes(-1);
            var windowStart = windowEnd.AddHours(-4);

            foreach (var (name, hit, read, resetAt, resetHit, resetRead) in caches)
            {
                using var command = new NpgsqlCommand(@"
INSERT INTO pg_slru_stats (collection_id, collection_time, server_id, server_name, name, blks_zeroed, blks_hit, blks_read, blks_written, blks_exists, flushes, truncates, stats_reset, postmaster_start_time)
SELECT $1 + n, $2 + (n * interval '5 minutes'), $3, $4, $5, 0,
       n * $6::bigint + CASE WHEN n >= $8 THEN $9::bigint ELSE 0 END,
       n * $7::bigint + CASE WHEN n >= $8 THEN $10::bigint ELSE 0 END,
       0, 0, 0, 0,
       CASE WHEN n >= $8 AND NOT $11 THEN timestamp '2020-01-02' ELSE timestamp '2020-01-01' END,
       CASE WHEN n >= $8 AND $11 THEN timestamp '2020-03-01' ELSE timestamp '2020-02-01' END
FROM generate_series(0, 48) AS n", connection);
                command.Parameters.AddWithValue(CollectionIdGenerator.Next() + 6_000_000L);
                command.Parameters.AddWithValue(windowStart);
                command.Parameters.AddWithValue(serverId);
                command.Parameters.AddWithValue(serverName);
                command.Parameters.AddWithValue(name);
                command.Parameters.AddWithValue(hit);
                command.Parameters.AddWithValue(read);
                command.Parameters.AddWithValue(resetAt);
                command.Parameters.AddWithValue(resetHit);
                command.Parameters.AddWithValue(resetRead);
                command.Parameters.AddWithValue(moveInstance);
                await command.ExecuteNonQueryAsync(ct);
            }

            foreach (var (name, setting) in config ?? [])
            {
                using var insert = new NpgsqlCommand(@"
INSERT INTO pg_server_config
    (collection_id, collection_time, server_id, server_name, name, setting, unit, category, context, vartype,
     source, boot_val, reset_val, sourcefile, sourceline, pending_restart, short_desc)
VALUES ($1, $2, $3, $4, $5, $6, '8kB', 'Resource Usage / Memory', 'postmaster', 'integer', 'configuration file', NULL, $6, NULL, 0, false, NULL)", connection);
                insert.Parameters.AddWithValue(CollectionIdGenerator.Next());
                insert.Parameters.AddWithValue(windowEnd);
                insert.Parameters.AddWithValue(serverId);
                insert.Parameters.AddWithValue(serverName);
                insert.Parameters.AddWithValue(name);
                insert.Parameters.AddWithValue(setting);
                await insert.ExecuteNonQueryAsync(ct);
            }

            /* The fact collector reads the window's database-stats samples for its coverage, as the WAL pressure tests plant them. */
            for (var minute = 0; minute <= 4 * 60 + 1; minute += 1)
                await PgTargetFactCollectorTests.PlantDatabaseStatsAsync(connection, serverId, serverName, windowStart.AddMinutes(minute - 1), ct);

            var facts = await new PgTargetFactCollector(postgres).CollectFactsAsync(new AnalysisContext
            {
                ServerId = serverId, ServerName = serverName, TimeRangeStart = windowStart, TimeRangeEnd = windowEnd, ServerUtcOffset = TimeSpan.Zero,
                Coverage = new WindowCoverage { NominalMs = 4 * 3_600_000, ObservedMs = 4 * 3_600_000, SampleCount = 48 },
            });

            bodySucceeded = true;
            return facts.ToList();
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var ids = string.Join(", ", AllIds);
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM pg_database_stats WHERE server_id IN ({ids}); " +
            $"DELETE FROM pg_slru_stats WHERE server_id IN ({ids}); " +
            $"DELETE FROM pg_server_config WHERE server_id IN ({ids}); " +
            $"DELETE FROM servers WHERE server_id IN ({ids});", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
