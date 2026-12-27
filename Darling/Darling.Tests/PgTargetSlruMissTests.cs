/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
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

    private const string SparseName = "darling-pg-slru-sparse";
    private static readonly int SparseId = ServerIdHelper.GetDeterministicHashCode(SparseName);
    private const string SparseFactName = "darling-pg-slru-sparse-fact";
    private static readonly int SparseFactId = ServerIdHelper.GetDeterministicHashCode(SparseFactName);

    private const string OnChangeName = "darling-pg-slru-on-change";
    private static readonly int OnChangeId = ServerIdHelper.GetDeterministicHashCode(OnChangeName);
    private const string DenseName = "darling-pg-slru-dense";
    private static readonly int DenseId = ServerIdHelper.GetDeterministicHashCode(DenseName);
    private const string RunnerName = "darling-pg-slru-runner";
    private static readonly int RunnerId = ServerIdHelper.GetDeterministicHashCode(RunnerName);
    private const string ZeroRowName = "darling-pg-slru-zero-row";
    private static readonly int ZeroRowId = ServerIdHelper.GetDeterministicHashCode(ZeroRowName);

    private static readonly int[] AllIds = [BusyId, IdleId, ResetId, ModernId, LiveId, MovedId, MovedReadId, SparseId, SparseFactId, OnChangeId, DenseId, RunnerId, ZeroRowId];

    /* #13483: from stored wait rows to the raised finding. Each event waits a tenth of the window, so only the two of one cache together pass the 15 percent bar. */
    [Theory]
    [InlineData("SubtransBuffer", "SubtransSLRU", true)]
    [InlineData("SubtransBuffer", "MultiXactOffsetSLRU", false)]
    [InlineData("MultiXactOffsetBuffer", "MultiXactOffsetSLRU", false)]
    public async Task StoredWaitsOnTheMissingCache_RaiseTheFinding_AndWaitsOnAnotherCacheDoNot(string first, string second, bool raised)
    {
        var facts = await CollectAsync(BusyId, BusyName, major: 16, [("Subtrans", 2000, 500, int.MaxValue, 0, 0)],
            plantRows: (connection, start, _, ct) => DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_wait_stats
    (collection_id, collection_time, server_id, server_name, wait_type_id, wait_event_id, wait_type, wait_event,
     waits, wait_time_us, delta_waits, delta_wait_time_us, sample_interval_seconds)
SELECT $1 + n * 10 + w.id, $2 + n * interval '5 minutes', $3, $4, 1, w.id, 'LWLock', w.event, 1000000, 1000000000000, 100, 30000000, 300
FROM generate_series(0, 48) AS n CROSS JOIN (VALUES (1, $5::text), (2, $6::text)) AS w(id, event)",
                CollectionIdGenerator.Next() + 9_000_000L, start, BusyId, BusyName, first, second));

        new FactScorer().ScoreAll(facts);

        var fact = Assert.Single(facts, f => f.Key == PgTargetFactKeys.SlruMiss);
        Assert.Contains(facts, f => f.Key == PgTargetFactKeys.WaitKey("LWLock", null));
        Assert.True(fact.BaseSeverity > 0);
        Assert.Equal(raised, fact.Severity > fact.BaseSeverity);
    }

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
                    rows = await PgSlruStatsCollector.Instance.ReadAsync(reader, new CollectorContext { ServerId = LiveId, ServerName = LiveName, CollectionTime = start, Deltas = new CollectorDeltaCalculator(), State = new Dictionary<string, string>() }, ct);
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

    /* #12302: rows stored only when a counter moves. A cache's base is its newest row at or before the window's start inside the 24 hour lookback, and a
       successful pg_slru_stats run in collection_log says the collector looked. Rows are placed relative to the current minute, so no test depends on the hour of day. */

    private static (DateTime Start, DateTime End) HourWindow()
    {
        var now = DateTime.UtcNow;
        var end = new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerMinute), DateTimeKind.Unspecified);
        return (end.AddHours(-1), end);
    }

    private static string AsOf(DateTime end) => end.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);

    private static Task InsertCacheAsync(
        NpgsqlConnection connection, CancellationToken ct, int serverId, string serverName, string name, DateTime at, long hit, long read, DateTime? statsReset = null, DateTime? postmasterStart = null) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_slru_stats (collection_id, collection_time, server_id, server_name, name, blks_zeroed, blks_hit, blks_read, blks_written, blks_exists, flushes, truncates, stats_reset, postmaster_start_time)
VALUES ($1, $2, $3, $4, $5, 0, $6, $7, 0, 0, 0, 0, $8, coalesce($9, timestamp '2020-02-01'))",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), serverId, serverName, name, hit, read, statsReset, postmasterStart);

    /// <summary>Successful pg_slru_stats runs every five minutes from <paramref name="from"/> to <paramref name="to"/>, rows the collector stored or not.</summary>
    private static Task PlantRunsAsync(NpgsqlConnection connection, CancellationToken ct, int serverId, string serverName, DateTime from, DateTime to) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms)
SELECT $1 + n, $2, $3, 'pg_slru_stats', $4::timestamp + (n * interval '5 minutes'), 120, 'SUCCESS', NULL, 0, 90, 30
FROM generate_series(0, CAST(floor(extract(epoch FROM ($5::timestamp - $4::timestamp)) / 300) AS integer)) AS n",
            CollectionIdGenerator.Next() + 7_000_000L, serverId, serverName, DarlingMcpTestData.Naive(from), DarlingMcpTestData.Naive(to));

    /// <summary>Two checkpoint samples inside the window, the least get_pg_write_stats needs to answer.</summary>
    private static async Task PlantWriteStatsAsync(NpgsqlConnection connection, CancellationToken ct, int serverId, string serverName, DateTime first, DateTime second)
    {
        var at = first;
        foreach (var n in new[] { 100, 101 })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO pg_write_stats (collection_id, collection_time, server_id, server_name, num_timed, num_requested, num_done, postmaster_start_time)
VALUES ($1, $2, $3, $4, $5, 0, $5, timestamp '2020-02-01')",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), serverId, serverName, n);
            at = second;
        }
    }

    private static async Task<JsonDocument> WriteStatsToolAsync(NpgsqlDataSource postgres, string serverName, DateTime end, int hoursBack = 1) =>
        JsonDocument.Parse(await DarlingMcpPgServerStateTools.GetPgWriteStats(postgres, serverName, hoursBack, as_of: AsOf(end)));

    private static async Task<List<DarlingPgWriteStatsReader.PgSlruRow>> ReadAsync(NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, CancellationToken ct) =>
        await DarlingPgWriteStatsReader.GetPgSlruAsync(postgres, serverId, start, end, ct);

    private static async Task RunSparseAsync(string engineKind, Func<NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task> body)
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
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, SparseId, SparseName, engineKind, 16, ct);
            await using var postgres = NpgsqlDataSource.Create(cs!);
            await body(connection, postgres, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public Task ACacheWithABaseBeforeTheWindowAndNoRowInIt_ReadsNoMovement_AndTheToolSaysNoChangeOnlyWhenTheCollectorLooked() =>
        RunSparseAsync(MonitoredEngineKind.Postgres, async (connection, postgres, ct) =>
        {
            var (start, end) = HourWindow();
            await InsertCacheAsync(connection, ct, SparseId, SparseName, "Subtrans", start.AddMinutes(-30), hit: 9_000, read: 1_000);
            await InsertCacheAsync(connection, ct, SparseId, SparseName, "Xact", start.AddMinutes(-30), hit: 5_000, read: 0);
            await PlantWriteStatsAsync(connection, ct, SparseId, SparseName, start.AddMinutes(10), start.AddMinutes(40));

            /* No run is logged in the window: the bases alone are no answer. */
            var unlooked = await ReadAsync(postgres, SparseId, start, end, ct);
            Assert.Equal("Subtrans,Xact", string.Join(",", unlooked.Select(r => r.Name)));
            Assert.All(unlooked, r => { Assert.Equal(0, r.Samples); Assert.True(r.HasBase); Assert.Equal(0, r.BlksHit + r.BlksRead); });
            using (var before = await WriteStatsToolAsync(postgres, SparseName, end))
                Assert.Equal("no_sample_yet", before.RootElement.GetProperty("slru_status").GetString());

            await PlantRunsAsync(connection, ct, SparseId, SparseName, start.AddMinutes(5), end);
            using var doc = await WriteStatsToolAsync(postgres, SparseName, end);
            Assert.Equal("no_change", doc.RootElement.GetProperty("slru_status").GetString());
            var list = doc.RootElement.GetProperty("slru").EnumerateArray().ToList();
            Assert.Equal(2, list.Count);
            Assert.All(list, c => { Assert.Equal(0, c.GetProperty("blocks_hit").GetInt64()); Assert.Equal(0, c.GetProperty("blocks_read").GetInt64()); });
        });

    [Fact]
    public Task AFirstRowAfterAnUnloggedGap_WithCountersThatDifferFromTheBase_AndQuietLoggedRunsAfterIt_IsNotNoChange() =>
        RunSparseAsync(MonitoredEngineKind.Postgres, async (connection, postgres, ct) =>
        {
            var (start, end) = HourWindow();
            /* The base is three hours before the window and the first row 10 minutes into it, with no run logged in the hour before that row: the interval, and whatever moved in it, is left out.
               Runs are logged from 15 minutes in and nothing is stored after the row, so the counters read 0 although the cache did move. */
            await InsertCacheAsync(connection, ct, SparseId, SparseName, "Xact", start.AddHours(-3), hit: 1_000, read: 100);
            await InsertCacheAsync(connection, ct, SparseId, SparseName, "Xact", start.AddMinutes(10), hit: 9_000, read: 900);
            await PlantRunsAsync(connection, ct, SparseId, SparseName, start.AddMinutes(15), end);
            await PlantWriteStatsAsync(connection, ct, SparseId, SparseName, start.AddMinutes(10), start.AddMinutes(40));

            using var doc = await WriteStatsToolAsync(postgres, SparseName, end);
            Assert.Equal("ok", doc.RootElement.GetProperty("slru_status").GetString());
            var cache = Assert.Single(doc.RootElement.GetProperty("slru").EnumerateArray());
            Assert.Equal(1, cache.GetProperty("samples").GetInt32());
            Assert.Equal(0, cache.GetProperty("blocks_hit").GetInt64());
            Assert.Equal(0, cache.GetProperty("blocks_read").GetInt64());
        });

    [Fact]
    public Task AWindowWhoseOnlyRowIsAResetRow_IsNotNoChange() =>
        RunSparseAsync(MonitoredEngineKind.Postgres, async (connection, postgres, ct) =>
        {
            var (start, end) = HourWindow();
            /* The base is before a stats reset and the one row in the window is after it, with a run logged every five minutes: the reset interval adds nothing, so the counters read 0 although the cache did move. */
            await InsertCacheAsync(connection, ct, SparseId, SparseName, "Xact", start.AddMinutes(-30), hit: 5_000_000, read: 4_000_000, statsReset: new DateTime(2020, 1, 1, 0, 0, 0, DateTimeKind.Unspecified));
            await InsertCacheAsync(connection, ct, SparseId, SparseName, "Xact", start.AddMinutes(10), hit: 100, read: 50, statsReset: new DateTime(2020, 1, 2, 0, 0, 0, DateTimeKind.Unspecified));
            await PlantRunsAsync(connection, ct, SparseId, SparseName, start.AddMinutes(-30), end);
            await PlantWriteStatsAsync(connection, ct, SparseId, SparseName, start.AddMinutes(10), start.AddMinutes(40));

            using var doc = await WriteStatsToolAsync(postgres, SparseName, end);
            Assert.Equal("ok", doc.RootElement.GetProperty("slru_status").GetString());
            var cache = Assert.Single(doc.RootElement.GetProperty("slru").EnumerateArray());
            Assert.True(cache.GetProperty("counter_reset").GetBoolean());
            Assert.Equal(0, cache.GetProperty("blocks_hit").GetInt64());
            Assert.Equal(0, cache.GetProperty("blocks_read").GetInt64());
        });

    [Fact]
    public Task AWindowWhoseOnlyQuietRunsAreInItsFirstMinutes_WithNoRunInTheLastGapPolicySpan_IsNotNoChange() =>
        RunSparseAsync(MonitoredEngineKind.Postgres, async (connection, postgres, ct) =>
        {
            /* A six hour window with a base before it. Three quiet runs are logged in its first fifteen minutes and none after, so the tail after the newest run was never looked at. */
            var end = HourWindow().End;
            var start = end.AddHours(-6);
            await InsertCacheAsync(connection, ct, SparseId, SparseName, "Xact", start.AddMinutes(-30), hit: 5_000, read: 0);
            await PlantRunsAsync(connection, ct, SparseId, SparseName, start.AddMinutes(5), start.AddMinutes(15));
            await PlantWriteStatsAsync(connection, ct, SparseId, SparseName, start.AddMinutes(10), start.AddMinutes(40));

            using var doc = await WriteStatsToolAsync(postgres, SparseName, end, hoursBack: 6);
            Assert.Equal("no_sample_yet", doc.RootElement.GetProperty("slru_status").GetString());
            var cache = Assert.Single(doc.RootElement.GetProperty("slru").EnumerateArray());
            Assert.Equal(0, cache.GetProperty("samples").GetInt32());
            Assert.Equal(0, cache.GetProperty("blocks_hit").GetInt64());
        });

    [Fact]
    public Task CachesWithOneRowInTheWindowAndNoBase_AndQuietRunsToItsEnd_AreNoChange_ObservedFromTheLatestFirstRow() =>
        RunSparseAsync(MonitoredEngineKind.Postgres, async (connection, postgres, ct) =>
        {
            var (start, end) = HourWindow();
            /* Each cache stored one row in the window and none before it, and the collector logged a run every five minutes to the window's end without storing another, so the counters equal the row from then on (#12327). */
            await InsertCacheAsync(connection, ct, SparseId, SparseName, "Subtrans", start.AddMinutes(10), hit: 9_000, read: 1_000);
            await InsertCacheAsync(connection, ct, SparseId, SparseName, "Xact", start.AddMinutes(20), hit: 5_000, read: 0);
            await PlantRunsAsync(connection, ct, SparseId, SparseName, start.AddMinutes(5), end);
            await PlantWriteStatsAsync(connection, ct, SparseId, SparseName, start.AddMinutes(10), start.AddMinutes(40));

            using var doc = await WriteStatsToolAsync(postgres, SparseName, end);
            Assert.Equal("no_change", doc.RootElement.GetProperty("slru_status").GetString());
            Assert.Equal(start.AddMinutes(20), doc.RootElement.GetProperty("slru_observed_from").GetDateTime());
            var list = doc.RootElement.GetProperty("slru").EnumerateArray().ToList();
            Assert.Equal(2, list.Count);
            Assert.All(list, c =>
            {
                Assert.Equal(1, c.GetProperty("samples").GetInt32());
                Assert.False(c.GetProperty("has_base").GetBoolean());
                Assert.Equal(0, c.GetProperty("blocks_hit").GetInt64());
                Assert.Equal(0, c.GetProperty("blocks_read").GetInt64());
            });
        });

    [Fact]
    public Task ACacheWithABaseBesideACacheWithOneRowInTheWindow_AndQuietRunsToItsEnd_IsNoChange_ObservedFromTheSingleRow() =>
        RunSparseAsync(MonitoredEngineKind.Postgres, async (connection, postgres, ct) =>
        {
            var (start, end) = HourWindow();
            await InsertCacheAsync(connection, ct, SparseId, SparseName, "Xact", start.AddMinutes(-30), hit: 5_000, read: 0);
            await InsertCacheAsync(connection, ct, SparseId, SparseName, "Subtrans", start.AddMinutes(20), hit: 9_000, read: 1_000);
            await PlantRunsAsync(connection, ct, SparseId, SparseName, start.AddMinutes(-30), end);
            await PlantWriteStatsAsync(connection, ct, SparseId, SparseName, start.AddMinutes(10), start.AddMinutes(40));

            using var doc = await WriteStatsToolAsync(postgres, SparseName, end);
            Assert.Equal("no_change", doc.RootElement.GetProperty("slru_status").GetString());
            Assert.Equal(start.AddMinutes(20), doc.RootElement.GetProperty("slru_observed_from").GetDateTime());
            var caches = doc.RootElement.GetProperty("slru").EnumerateArray().ToDictionary(c => c.GetProperty("name").GetString()!);
            Assert.True(caches["Xact"].GetProperty("has_base").GetBoolean());
            Assert.Equal(0, caches["Xact"].GetProperty("samples").GetInt32());
            Assert.False(caches["Subtrans"].GetProperty("has_base").GetBoolean());
            Assert.Equal(1, caches["Subtrans"].GetProperty("samples").GetInt32());
        });

    [Fact]
    public Task EveryCacheWithABase_AndQuietRunsToTheEnd_IsNoChangeWithNoObservedFrom_AndABaseOnlyCacheReadsZeroSamples() =>
        RunSparseAsync(MonitoredEngineKind.Postgres, async (connection, postgres, ct) =>
        {
            var (start, end) = HourWindow();
            await InsertCacheAsync(connection, ct, SparseId, SparseName, "Subtrans", start.AddMinutes(-30), hit: 9_000, read: 1_000);
            await InsertCacheAsync(connection, ct, SparseId, SparseName, "Xact", start.AddMinutes(-30), hit: 5_000, read: 0);
            await PlantRunsAsync(connection, ct, SparseId, SparseName, start.AddMinutes(-30), end);
            await PlantWriteStatsAsync(connection, ct, SparseId, SparseName, start.AddMinutes(10), start.AddMinutes(40));

            using var doc = await WriteStatsToolAsync(postgres, SparseName, end);
            Assert.Equal("no_change", doc.RootElement.GetProperty("slru_status").GetString());
            Assert.Equal(JsonValueKind.Null, doc.RootElement.GetProperty("slru_observed_from").ValueKind);
            var list = doc.RootElement.GetProperty("slru").EnumerateArray().ToList();
            Assert.Equal(2, list.Count);
            Assert.All(list, c =>
            {
                Assert.Equal(0, c.GetProperty("samples").GetInt32());
                Assert.True(c.GetProperty("has_base").GetBoolean());
            });
        });

    [Fact]
    public Task ASingleRowInTheWindow_WithNoRunNearItsEnd_IsNoSampleYet_WithNoObservedFrom() =>
        RunSparseAsync(MonitoredEngineKind.Postgres, async (connection, postgres, ct) =>
        {
            /* A six hour window with one row 10 minutes in and no base. Quiet runs are logged only around that row, so nothing says the counters still equal it at the window's end. */
            var end = HourWindow().End;
            var start = end.AddHours(-6);
            await InsertCacheAsync(connection, ct, SparseId, SparseName, "Xact", start.AddMinutes(10), hit: 5_000, read: 0);
            await PlantRunsAsync(connection, ct, SparseId, SparseName, start.AddMinutes(5), start.AddMinutes(15));
            await PlantWriteStatsAsync(connection, ct, SparseId, SparseName, start.AddMinutes(10), start.AddMinutes(40));

            using var doc = await WriteStatsToolAsync(postgres, SparseName, end, hoursBack: 6);
            Assert.Equal("no_sample_yet", doc.RootElement.GetProperty("slru_status").GetString());
            Assert.Equal(JsonValueKind.Null, doc.RootElement.GetProperty("slru_observed_from").ValueKind);
            var cache = Assert.Single(doc.RootElement.GetProperty("slru").EnumerateArray());
            Assert.Equal(1, cache.GetProperty("samples").GetInt32());
        });

    [Fact]
    public Task ACacheNameThatIsOnlyABase_WithAnOlderPostmasterStartTime_IsNotListed_AndIsListedWhenItsStartTimeIsUnknown() =>
        RunSparseAsync(MonitoredEngineKind.Postgres, async (connection, postgres, ct) =>
        {
            var (start, end) = HourWindow();
            /* A restart before the window moved postmaster_start_time, and the caches the server reports stored a row under the new one. The old name has only a base from before the restart (#12327). */
            await InsertCacheAsync(connection, ct, SparseId, SparseName, "OldName", start.AddHours(-3), hit: 1_000, read: 100, postmasterStart: new DateTime(2020, 1, 1, 0, 0, 0, DateTimeKind.Unspecified));
            await InsertCacheAsync(connection, ct, SparseId, SparseName, "Subtrans", start.AddMinutes(-20), hit: 100, read: 10);
            await InsertCacheAsync(connection, ct, SparseId, SparseName, "Xact", start.AddMinutes(-20), hit: 100, read: 10);
            await InsertCacheAsync(connection, ct, SparseId, SparseName, "Xact", start.AddMinutes(10), hit: 400, read: 10);

            var listed = await ReadAsync(postgres, SparseId, start, end, ct);
            Assert.Equal("Subtrans,Xact", string.Join(",", listed.Select(r => r.Name)));

            /* A base with no known start time cannot be told from a name the server still reports, so it stays. */
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE pg_slru_stats SET postmaster_start_time = NULL WHERE server_id = $1 AND name = 'OldName'", SparseId);
            var kept = await ReadAsync(postgres, SparseId, start, end, ct);
            Assert.Equal("OldName,Subtrans,Xact", string.Join(",", kept.Select(r => r.Name)));
        });

    [Fact]
    public Task AnIntervalWithNoLoggedRun_IsFlaggedOnItsCacheOnly_AndTheBaseOnTheCachesThatHaveOne() =>
        RunSparseAsync(MonitoredEngineKind.Postgres, async (connection, postgres, ct) =>
        {
            var (start, end) = HourWindow();
            /* Xact: a base three hours before the window and a first row 10 minutes in, with no run logged in the hour before that row, so the interval is left out.
               Subtrans: a base 30 minutes before the window and a row 20 minutes in, 50 minutes apart, so the interval is within the gap policy.
               MultiXactOffset: one row in the window and no base. */
            await InsertCacheAsync(connection, ct, SparseId, SparseName, "Xact", start.AddHours(-3), hit: 1_000, read: 100);
            await InsertCacheAsync(connection, ct, SparseId, SparseName, "Xact", start.AddMinutes(10), hit: 9_000, read: 900);
            await InsertCacheAsync(connection, ct, SparseId, SparseName, "Subtrans", start.AddMinutes(-30), hit: 1_000, read: 100);
            await InsertCacheAsync(connection, ct, SparseId, SparseName, "Subtrans", start.AddMinutes(20), hit: 1_900, read: 300);
            await InsertCacheAsync(connection, ct, SparseId, SparseName, "MultiXactOffset", start.AddMinutes(20), hit: 500, read: 50);
            await PlantRunsAsync(connection, ct, SparseId, SparseName, start.AddMinutes(15), end);
            await PlantWriteStatsAsync(connection, ct, SparseId, SparseName, start.AddMinutes(10), start.AddMinutes(40));

            using var doc = await WriteStatsToolAsync(postgres, SparseName, end);
            var caches = doc.RootElement.GetProperty("slru").EnumerateArray().ToDictionary(c => c.GetProperty("name").GetString()!);

            var xact = caches["Xact"];
            Assert.True(xact.GetProperty("interval_left_out").GetBoolean());
            Assert.True(xact.GetProperty("has_base").GetBoolean());
            Assert.Equal(0, xact.GetProperty("blocks_hit").GetInt64());

            var subtrans = caches["Subtrans"];
            Assert.False(subtrans.GetProperty("interval_left_out").GetBoolean());
            Assert.True(subtrans.GetProperty("has_base").GetBoolean());
            Assert.Equal(900, subtrans.GetProperty("blocks_hit").GetInt64());

            var multixact = caches["MultiXactOffset"];
            Assert.False(multixact.GetProperty("interval_left_out").GetBoolean());
            Assert.False(multixact.GetProperty("has_base").GetBoolean());
            Assert.Equal(1, multixact.GetProperty("samples").GetInt32());
        });

    [Fact]
    public Task ACacheWithABaseAndOneChangedRowInTheWindow_IsDifferencedFromTheBase_AndTheToolListsItWithBothNames() =>
        RunSparseAsync(MonitoredEngineKind.Postgres, async (connection, postgres, ct) =>
        {
            var (start, end) = HourWindow();
            /* The base is two hours before the window and the row 20 minutes into it: far apart, with the collector logging a look every five minutes between. */
            await InsertCacheAsync(connection, ct, SparseId, SparseName, "Subtrans", start.AddHours(-2), hit: 1_000, read: 100);
            await InsertCacheAsync(connection, ct, SparseId, SparseName, "Subtrans", start.AddMinutes(20), hit: 1_900, read: 300);
            await PlantRunsAsync(connection, ct, SparseId, SparseName, start.AddHours(-2), end);
            await PlantWriteStatsAsync(connection, ct, SparseId, SparseName, start.AddMinutes(10), start.AddMinutes(40));

            var row = Assert.Single(await ReadAsync(postgres, SparseId, start, end, ct));
            Assert.Equal(1, row.Samples);
            Assert.False(row.ResetDuringWindow);
            Assert.Equal(900, row.BlksHit);
            Assert.Equal(200, row.BlksRead);

            using var doc = await WriteStatsToolAsync(postgres, SparseName, end);
            Assert.Equal("ok", doc.RootElement.GetProperty("slru_status").GetString());
            var listed = Assert.Single(doc.RootElement.GetProperty("slru").EnumerateArray());
            Assert.Equal("Subtrans", listed.GetProperty("name").GetString());
            Assert.Equal(900, listed.GetProperty("blocks_hit").GetInt64());
            Assert.Equal(200, listed.GetProperty("blocks_read").GetInt64());
            Assert.Equal(1, listed.GetProperty("samples").GetInt32());
            Assert.False(listed.GetProperty("counter_reset").GetBoolean());
        });

    [Fact]
    public Task AStatsResetBetweenTheBaseAndTheWindowsFirstRow_NeverReadsNegative_AndTheFirstRowIsTheBase() =>
        RunSparseAsync(MonitoredEngineKind.Postgres, async (connection, postgres, ct) =>
        {
            var (start, end) = HourWindow();
            /* The base carries 5,000,000 hits from before the reset. The first window row is after it, with counters lower and a later stats_reset. */
            await InsertCacheAsync(connection, ct, SparseId, SparseName, "Xact", start.AddMinutes(-30), hit: 5_000_000, read: 4_000_000, statsReset: new DateTime(2020, 1, 1, 0, 0, 0, DateTimeKind.Unspecified));
            await InsertCacheAsync(connection, ct, SparseId, SparseName, "Xact", start.AddMinutes(10), hit: 100, read: 50, statsReset: new DateTime(2020, 1, 2, 0, 0, 0, DateTimeKind.Unspecified));
            await InsertCacheAsync(connection, ct, SparseId, SparseName, "Xact", start.AddMinutes(20), hit: 300, read: 80, statsReset: new DateTime(2020, 1, 2, 0, 0, 0, DateTimeKind.Unspecified));

            var row = Assert.Single(await ReadAsync(postgres, SparseId, start, end, ct));
            Assert.True(row.ResetDuringWindow);
            Assert.Equal(2, row.Samples);
            Assert.Equal(200, row.BlksHit);
            Assert.Equal(30, row.BlksRead);
        });

    [Fact]
    public Task ABaseOlderThanTheLookback_IsNotUsed_AndOneInsideItIs() =>
        RunSparseAsync(MonitoredEngineKind.Postgres, async (connection, postgres, ct) =>
        {
            var (start, end) = HourWindow();
            /* Subtrans' newest row before the window is 25 hours back, past the 24 hour lookback. Xact's is 23 hours back, inside it. */
            await InsertCacheAsync(connection, ct, SparseId, SparseName, "Subtrans", start.AddHours(-25), hit: 1_000, read: 100);
            await InsertCacheAsync(connection, ct, SparseId, SparseName, "Subtrans", start.AddMinutes(20), hit: 1_900, read: 300);
            await InsertCacheAsync(connection, ct, SparseId, SparseName, "Xact", start.AddHours(-23), hit: 1_000, read: 100);
            await InsertCacheAsync(connection, ct, SparseId, SparseName, "Xact", start.AddMinutes(20), hit: 1_900, read: 300);
            await PlantRunsAsync(connection, ct, SparseId, SparseName, start.AddHours(-25), end);

            var rows = await ReadAsync(postgres, SparseId, start, end, ct);
            var subtrans = Assert.Single(rows, r => r.Name == "Subtrans");
            Assert.Equal(1, subtrans.Samples);
            Assert.Equal(0, subtrans.BlksHit);
            var xact = Assert.Single(rows, r => r.Name == "Xact");
            Assert.Equal(1, xact.Samples);
            Assert.Equal(900, xact.BlksHit);
        });

    [Fact]
    public Task AnIntervalOverTheGapPolicy_WithNoRunLoggedInIt_IsLeftOut_AndTheBaseStillCounts() =>
        RunSparseAsync(MonitoredEngineKind.Postgres, async (connection, postgres, ct) =>
        {
            var (start, end) = HourWindow();
            /* Dense rows three hours apart with no run logged between: the collector was not looking, so the interval is left out and the series still has its base. */
            await InsertCacheAsync(connection, ct, SparseId, SparseName, "Xact", start.AddHours(-3), hit: 1_000, read: 100);
            await InsertCacheAsync(connection, ct, SparseId, SparseName, "Xact", start.AddMinutes(10), hit: 9_000, read: 900);

            var row = Assert.Single(await ReadAsync(postgres, SparseId, start, end, ct));
            Assert.Equal(1, row.Samples);
            Assert.Equal(0, row.BlksHit);
            Assert.Equal(0, row.BlksRead);
        });

    [Fact]
    public async Task SparseRows_WithMovementOverTheFloor_EmitTheFactDenseRowsDo_AndUnchangedSparseRowsEmitNone()
    {
        /* Subtrans moved 96,000 hits and 24,000 reads over the window (20 percent, 120,000 blocks, the dense test's figures), stored as a base before the window and one row in it. */
        var facts = await CollectAsync(SparseFactId, SparseFactName, major: 16, [], plantRows: async (connection, windowStart, windowEnd, ct) =>
        {
            await InsertCacheAsync(connection, ct, SparseFactId, SparseFactName, "Subtrans", windowStart.AddMinutes(-10), hit: 5_000, read: 1_000);
            await InsertCacheAsync(connection, ct, SparseFactId, SparseFactName, "Subtrans", windowStart.AddHours(3), hit: 101_000, read: 25_000);
            await PlantRunsAsync(connection, ct, SparseFactId, SparseFactName, windowStart.AddMinutes(-10), windowEnd);
        });

        var fact = Assert.Single(facts, f => f.Key == PgTargetFactKeys.SlruMiss);
        Assert.Equal(20.0, fact.Value, precision: 6);
        Assert.Equal(48 * 2500, fact.Metadata["subtrans_blocks"]);

        /* The same base and no row in the window: the collector looked and nothing moved, so nothing is measured. */
        var quiet = await CollectAsync(SparseFactId, SparseFactName, major: 16, [], plantRows: async (connection, windowStart, windowEnd, ct) =>
        {
            await InsertCacheAsync(connection, ct, SparseFactId, SparseFactName, "Subtrans", windowStart.AddMinutes(-10), hit: 5_000_000, read: 1_000_000);
            await PlantRunsAsync(connection, ct, SparseFactId, SparseFactName, windowStart.AddMinutes(-10), windowEnd);
        });

        Assert.DoesNotContain(quiet, f => f.Key == PgTargetFactKeys.SlruMiss);
    }

    [Fact]
    public async Task OnAnAuroraTarget_TheToolSaysWhatTheEngineDoesNotKeep_AndOnAStockOneItDoesNot()
    {
        foreach (var (kind, aurora) in new[] { (MonitoredEngineKind.AuroraPostgres, true), (MonitoredEngineKind.Postgres, false) })
        {
            await RunSparseAsync(kind, async (connection, postgres, ct) =>
            {
                var (start, end) = HourWindow();
                await InsertCacheAsync(connection, ct, SparseId, SparseName, "Subtrans", start.AddMinutes(-30), hit: 0, read: 0);
                await PlantRunsAsync(connection, ct, SparseId, SparseName, start.AddMinutes(5), end);
                await PlantWriteStatsAsync(connection, ct, SparseId, SparseName, start.AddMinutes(10), start.AddMinutes(40));

                using var doc = await WriteStatsToolAsync(postgres, SparseName, end);
                /* Rows are collected on Aurora, so the status is not not_collected whatever the engine keeps. */
                Assert.Equal("no_change", doc.RootElement.GetProperty("slru_status").GetString());
                var note = doc.RootElement.TryGetProperty("slru_engine_note", out var engine) ? engine : default;
                if (aurora)
                {
                    var text = note.GetString()!;
                    Assert.Contains("Aurora", text, StringComparison.Ordinal);
                    Assert.Contains("subtransaction", text, StringComparison.Ordinal);
                    Assert.Contains("multixact_member", text, StringComparison.Ordinal);
                    Assert.Contains("get_pg_wait_stats", text, StringComparison.Ordinal);
                }
                else
                {
                    Assert.True(note.ValueKind is JsonValueKind.Null or JsonValueKind.Undefined);
                }
            });
        }
    }

    /// <summary>Plants five-minute cumulative rows for each cache over a four-hour window and returns the facts the collector builds. A cache tuple is
    /// (name, hits a step, reads a step, step at which the reset happens, hits and reads that accrued since the reset by the first post-reset row).</summary>
    private static async Task<List<Fact>> CollectAsync(
        int serverId, string serverName, int major, (string Name, long Hit, long Read, int ResetAt, long ResetHit, long ResetRead)[] caches,
        (string Name, string Setting)[]? config = null, bool moveInstance = false,
        Func<NpgsqlConnection, DateTime, DateTime, CancellationToken, Task>? plantRows = null)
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

            if (plantRows is not null) await plantRows(connection, windowStart, windowEnd, ct);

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

    /* #12302: rows stored on change. The samples go through the collector's own read with the state the host would save, the rows it selects are
       inserted as the writer would, and the same samples inserted densely on another server are the control. */

    private static DbDataReader SlruReader(params (string Name, long Hit, long Read)[] caches)
    {
        var table = new DataTable();
        table.Columns.Add("name", typeof(string));
        foreach (var counter in new[] { "blks_zeroed", "blks_hit", "blks_read", "blks_written", "blks_exists", "flushes", "truncates" })
        {
            table.Columns.Add(counter, typeof(long));
        }

        table.Columns.Add("stats_reset", typeof(DateTime));
        table.Columns.Add("postmaster_start_time", typeof(DateTime));
        foreach (var (name, hit, read) in caches)
        {
            table.Rows.Add(name, 0L, hit, read, 0L, 0L, 0L, 0L, DBNull.Value, new DateTime(2020, 2, 1, 0, 0, 0, DateTimeKind.Unspecified));
        }

        return table.CreateDataReader();
    }

    /// <summary>One collection of the collector at <paramref name="at"/>: the rows it stores, and the state the host saves once they are written.</summary>
    private static async Task<(List<PgSlruStatsCollector.Row> Rows, Dictionary<string, string> State)> SelectAsync(
        Dictionary<string, string> state, int serverId, string serverName, DateTime at, params (string Name, long Hit, long Read)[] caches)
    {
        var context = new CollectorContext
        {
            ServerId = serverId,
            ServerName = serverName,
            CollectionTime = at,
            Deltas = new CollectorDeltaCalculator(),
            State = state,
        };
        await using var reader = SlruReader(caches);
        var rows = await PgSlruStatsCollector.Instance.ReadAsync(reader, context, CancellationToken.None);
        var saved = new Dictionary<string, string>(state);
        foreach (var (key, value) in context.PendingState)
        {
            saved[key] = value;
        }

        return (rows, saved);
    }

    [Fact]
    public async Task RowsStoredOnChange_ForAQuietAndABusyCache_ReadLikeTheSameSamplesStoredDensely()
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
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, OnChangeId, OnChangeName, MonitoredEngineKind.Postgres, 16, ct);
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, DenseId, DenseName, MonitoredEngineKind.Postgres, 16, ct);
            await using var postgres = NpgsqlDataSource.Create(cs!);

            /* Three hours of five-minute samples, the last at the window's end. Subtrans moves on every third sample, Xact never does. */
            var (start, end) = HourWindow();
            var first = start.AddHours(-2);
            await PlantRunsAsync(connection, ct, OnChangeId, OnChangeName, first, end);

            var state = new Dictionary<string, string>();
            var onChangeRows = 0;
            var denseRows = 0;
            var subtransRows = 0;
            for (var sample = 0; sample <= 36; sample++)
            {
                var at = first.AddMinutes(5 * sample);
                (string Name, long Hit, long Read)[] caches = [("Subtrans", 1_000 + (100 * (sample / 3)), 100 + (10 * (sample / 3))), ("Xact", 5_000, 0)];

                var (rows, next) = await SelectAsync(state, OnChangeId, OnChangeName, at, caches);
                state = next;
                foreach (var row in rows)
                {
                    await InsertCacheAsync(connection, ct, OnChangeId, OnChangeName, row.Name, at, row.BlksHit!.Value, row.BlksRead!.Value);
                }

                foreach (var cache in caches)
                {
                    await InsertCacheAsync(connection, ct, DenseId, DenseName, cache.Name, at, cache.Hit, cache.Read);
                }

                onChangeRows += rows.Count;
                denseRows += caches.Length;
                subtransRows += rows.Count(r => r.Name == "Subtrans");
            }

            /* The busy cache is stored at each of its 13 moves and the quiet cache far less often than every sample. */
            Assert.Equal(13, subtransRows);
            Assert.True(onChangeRows < denseRows, $"on change stored {onChangeRows} rows and dense {denseRows}");

            var onChange = await ReadAsync(postgres, OnChangeId, start, end, ct);
            var dense = await ReadAsync(postgres, DenseId, start, end, ct);
            Assert.Equal("Subtrans,Xact", string.Join(",", onChange.Select(r => r.Name)));
            Assert.True(onChange.Single(r => r.Name == "Subtrans").BlksHit > 0, "the busy cache must move over the window or equal zeroes prove nothing");

            static (string, long, long, long, long, long, long, bool, bool) Differences(DarlingPgWriteStatsReader.PgSlruRow row) =>
                (row.Name, row.BlksHit, row.BlksRead, row.BlksZeroed, row.BlksWritten, row.Flushes, row.Truncates, row.ResetDuringWindow, row.LeftOut);
            Assert.Equal(dense.Select(Differences), onChange.Select(Differences));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task ARunThatStoresNoRow_IsLoggedAsASuccessRunWithZeroRows()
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
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, ZeroRowId, ZeroRowName, MonitoredEngineKind.Postgres, 16, ct);
            await using var postgres = NpgsqlDataSource.Create(cs!);

            var at = DateTime.UtcNow.AddMinutes(-10);
            (string Name, long Hit, long Read)[] caches = [("Subtrans", 9_000, 1_000), ("Xact", 5_000, 0)];
            var firstRun = await SelectAsync(new Dictionary<string, string>(), ZeroRowId, ZeroRowName, at, caches);
            var secondRun = await SelectAsync(firstRun.State, ZeroRowId, ZeroRowName, at.AddMinutes(5), caches);
            Assert.Equal(2, firstRun.Rows.Count);
            Assert.Empty(secondRun.Rows);

            /* What the runner hands back for the run (no row written, not abandoned) and what the worker logs for a returned run. */
            var result = new PerformanceMonitor.Darling.Service.CollectorRunResult(secondRun.Rows.Count, 0, 0, CollectorContext.NoMeasurements);
            var status = EnumeratedCollectorDriver.ClassifyReturnedRun(result.Abandoned);
            var runtime = new PerformanceMonitor.Darling.Service.ServerRuntime
            {
                Config = new PerformanceMonitor.Darling.Service.MonitoredServer { Name = ZeroRowName, Host = "localhost", Engine = "postgres" },
                ConnectionString = string.Empty,
                Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = 16, PostgresVersionNum = 160000 },
                StorageName = ZeroRowName,
                ServerId = ZeroRowId,
            };
            await PerformanceMonitor.Darling.Service.DarlingObservability.LogCollectionAsync(
                postgres, runtime, PgSlruStatsCollector.Instance.Name, status, result.Rows, 0, 0, null, null, null, null, null, null, null, ct);

            await using var read = new NpgsqlCommand(
                "SELECT status, rows_collected FROM collection_log WHERE server_id = $1 AND collector_name = 'pg_slru_stats'", connection);
            read.Parameters.AddWithValue(ZeroRowId);
            await using var reader = await read.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct));
            Assert.Equal("SUCCESS", reader.GetString(0));
            Assert.Equal(0, reader.GetInt32(1));
            Assert.False(await reader.ReadAsync(ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task TheRunner_StoresACacheAgainOnlyWhenItChanged_AndSavesTheStateTheNextRunReads()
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
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, RunnerId, RunnerName, MonitoredEngineKind.Postgres, connection.PostgreSqlVersion.Major, ct);
            await using var postgres = NpgsqlDataSource.Create(cs!);

            /* The target is the store's own instance. Some of its caches move between two runs and some do not. */
            var targetBuilder = new NpgsqlConnectionStringBuilder(cs) { ApplicationName = "pm12302-target", Pooling = false };
            var runtime = new PerformanceMonitor.Darling.Service.ServerRuntime
            {
                Config = new PerformanceMonitor.Darling.Service.MonitoredServer { Name = RunnerName, Host = targetBuilder.Host ?? "localhost", Engine = "postgres" },
                ConnectionString = targetBuilder.ConnectionString,
                Target = new CollectorTargetInfo
                {
                    Engine = CollectorTargetEngine.PostgreSql,
                    PostgresMajorVersion = connection.PostgreSqlVersion.Major,
                    PostgresVersionNum = connection.PostgreSqlVersion.Major * 10000,
                },
                StorageName = RunnerName,
                ServerId = RunnerId,
            };
            var runner = new PerformanceMonitor.Darling.Service.DarlingCollectorRunner(
                postgres, new CollectorDeltaCalculator(), NullLogger<PerformanceMonitor.Darling.Service.DarlingCollectorRunner>.Instance);

            var firstRun = await runner.RunAsync(PgSlruStatsCollector.Instance, runtime, ct);
            var secondRun = await runner.RunAsync(PgSlruStatsCollector.Instance, runtime, ct);
            Assert.True(firstRun.Rows > 0, $"the first run stored nothing, note={firstRun.HostNote}");
            Assert.True(secondRun.Rows <= firstRun.Rows);

            /* A cache's second stored row is never a copy of its first: it is stored because it moved. */
            var byCache = new Dictionary<string, List<string>>(StringComparer.Ordinal);
            await using (var read = new NpgsqlCommand(
                @"SELECT name, row(blks_zeroed, blks_hit, blks_read, blks_written, blks_exists, flushes, truncates, stats_reset, postmaster_start_time)::text
FROM pg_slru_stats WHERE server_id = $1 ORDER BY name, collection_time", connection))
            {
                read.Parameters.AddWithValue(RunnerId);
                await using var reader = await read.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    if (!byCache.TryGetValue(reader.GetString(0), out var rows))
                    {
                        byCache[reader.GetString(0)] = rows = [];
                    }

                    rows.Add(reader.GetString(1));
                }
            }

            Assert.Equal(firstRun.Rows, byCache.Count);
            foreach (var (name, rows) in byCache)
            {
                Assert.True(rows.Count <= 2, $"{name} stored {rows.Count} rows from two runs");
                if (rows.Count == 2)
                {
                    Assert.NotEqual(rows[0], rows[1]);
                }
            }

            await using var state = new NpgsqlCommand("SELECT count(*) FROM collector_state WHERE server_id = $1 AND collector_name = 'pg_slru_stats'", connection);
            state.Parameters.AddWithValue(RunnerId);
            Assert.True(Convert.ToInt32(await state.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture) > 0, "the run saved no collector state");
            bodySucceeded = true;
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
            $"DELETE FROM pg_wait_stats WHERE server_id IN ({ids}); " +
            $"DELETE FROM collector_state WHERE server_id IN ({ids}); " +
            $"DELETE FROM collection_log WHERE server_id IN ({ids}); " +
            $"DELETE FROM pg_write_stats WHERE server_id IN ({ids}); " +
            $"DELETE FROM pg_server_config WHERE server_id IN ({ids}); " +
            $"DELETE FROM servers WHERE server_id IN ({ids});", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
