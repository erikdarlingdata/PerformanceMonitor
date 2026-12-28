/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres, so none shares a table with another class. */

/// <summary>
/// Darling rung V353 (#11206): <c>(server_id, query_hash, bucket DESC) INCLUDE (database_name, worker_time_sum)</c> on the io hourly's and the io daily's
/// materializations. The facts read the keys and INCLUDE columns from <c>pg_index</c> on a store the ensure sweep builds (the fresh-store path) and on a
/// migrated store (the rung rebuilds what a rewind dropped, and run again changes nothing), and on a store without TimescaleDB (the rung does nothing).
/// They also check that the plan_risk rank returns the same rows with the indexes and without them, over rollups that hold compressed and uncompressed chunks.
/// </summary>
[Collection("live-postgres")]
public sealed class IoHashBucketCoveringIndexesLiveTests
{
    private const int RungVersion = 353;
    private const int ServerId = -1120602;
    private const string ServerName = "a11206-index";
    private const int Limit = 8;
    private const string IoHourly = "collect." + TimescaleSupport.QueryStatsIoHourlyView + " AS f";
    private const string KeyColumns = "server_id, query_hash, bucket DESC";
    private const string IncludeColumns = "database_name, worker_time_sum";

    private static readonly DateTime Start = new(2026, 11, 20, 10, 30, 0, DateTimeKind.Unspecified);
    private static readonly DateTime End = new(2026, 11, 27, 15, 30, 0, DateTimeKind.Unspecified);
    private static readonly DateTime HourlyFloor = new(2026, 11, 20, 0, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime HourlyCeiling = new(2026, 11, 27, 12, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime RollupFrom = new(2026, 11, 20, 11, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime DailyCeiling = new(2026, 11, 26, 0, 0, 0, DateTimeKind.Unspecified);

    private static readonly DateTime[] Hours = Enumerable.Range(0, (int)(new DateTime(2026, 11, 27, 16, 0, 0) - new DateTime(2026, 11, 20, 10, 0, 0)).TotalHours)
        .Select(h => new DateTime(2026, 11, 20, 10, 0, 0, DateTimeKind.Unspecified).AddHours(h))
        .ToArray();

    private static string RequireLivePostgres()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live V353 tests (each mints its own scratch database).");
        return cs!;
    }

    [Fact]
    public void TheRungIsRegisteredAtItsVersion()
    {
        var rung = PgMigrations.Scripts.Single(m => m.Version == RungVersion);
        Assert.Equal("io-hash-bucket-covering-indexes", rung.Name);
        Assert.Equal(IoHashBucketCoveringIndexes.MigrationSql, rung.Sql);
    }

    /// <summary>
    /// The sweep builds both indexes with their views (a fresh store). A store rewound one rung loses them, the climb builds them again with the key and
    /// INCLUDE columns, the rung run again keeps the same indexes, and the V331 hourly index is never touched.
    /// </summary>
    [Fact]
    public async Task BothMaterializationsHoldTheIndexes_FromTheSweep_AndFromTheRung_AndTheRungRunAgainChangesNothing()
    {
        await WithStoreAsync(seed: false, async (c, scratch, hourly, daily, ct) =>
        {
            await AssertIndexesAsync(c, hourly, daily, ct);
            var oldIndex = await IndexNameAsync(c, hourly, TimescaleSupport.QueryStatsIoHourlyHashCoveringIndexName, ct);
            Assert.NotNull(oldIndex);

            await RungRewindArtifacts.DropSentinelsAboveAsync(c, RungVersion - 1, ct);
            await DarlingMcpTestData.ExecAsync(c, ct, $"DELETE FROM darling_schema_version WHERE version >= {RungVersion}");
            Assert.Null(await IndexNameAsync(c, hourly, TimescaleSupport.QueryStatsIoHourlyHashBucketCoveringIndexName, ct));
            Assert.Null(await IndexNameAsync(c, daily, TimescaleSupport.QueryStatsIoDailyHashBucketCoveringIndexName, ct));

            Assert.Equal(PgMigrations.Scripts.Count(m => m.Version >= RungVersion), await PgMigrations.MigrateAsync(c, ct));
            await AssertIndexesAsync(c, hourly, daily, ct);
            var builtHourly = await IndexOidAsync(c, hourly, TimescaleSupport.QueryStatsIoHourlyHashBucketCoveringIndexName, ct);
            var builtDaily = await IndexOidAsync(c, daily, TimescaleSupport.QueryStatsIoDailyHashBucketCoveringIndexName, ct);

            await RunRungAsync(c, ct);
            Assert.Equal(builtHourly, await IndexOidAsync(c, hourly, TimescaleSupport.QueryStatsIoHourlyHashBucketCoveringIndexName, ct));
            Assert.Equal(builtDaily, await IndexOidAsync(c, daily, TimescaleSupport.QueryStatsIoDailyHashBucketCoveringIndexName, ct));
            Assert.Equal(oldIndex, await IndexNameAsync(c, hourly, TimescaleSupport.QueryStatsIoHourlyHashCoveringIndexName, ct));
            await AssertIndexesAsync(c, hourly, daily, ct);
        });
    }

    /// <summary>The plan_risk rank over rollups with compressed and uncompressed chunks returns the same rows with the indexes and with both dropped.</summary>
    [Fact]
    public async Task ThePlanRiskRank_ReturnsTheSameRowsWithTheIndexesAndWithout_OverCompressedAndUncompressedChunks()
    {
        await WithStoreAsync(seed: true, async (c, scratch, hourly, daily, ct) =>
        {
            foreach (var relation in new[] { hourly, daily })
            {
                Assert.True(await CountAsync(c, ChunkCountSql(relation, compressed: true), ct) > 0, relation + " must hold a compressed chunk");
                Assert.True(await CountAsync(c, ChunkCountSql(relation, compressed: false), ct) > 0, relation + " must hold an uncompressed chunk");
            }

            var coverage = Coverage();
            Assert.NotNull(DarlingHeadroomReader.PlanRiskDayRange(coverage, IoHourly, RollupFrom, HourlyCeiling));
            await AssertIndexesAsync(c, hourly, daily, ct);
            await using var postgres = NpgsqlDataSource.Create(scratch);
            var withIndexes = await RankAsync(postgres, coverage, ct);
            Assert.Equal(Limit, withIndexes.Count);

            await DarlingMcpTestData.ExecAsync(c, ct, $"DROP INDEX {await IndexNameAsync(c, hourly, TimescaleSupport.QueryStatsIoHourlyHashBucketCoveringIndexName, ct)}");
            await DarlingMcpTestData.ExecAsync(c, ct, $"DROP INDEX {await IndexNameAsync(c, daily, TimescaleSupport.QueryStatsIoDailyHashBucketCoveringIndexName, ct)}");
            Assert.Null(await IndexNameAsync(c, hourly, TimescaleSupport.QueryStatsIoHourlyHashBucketCoveringIndexName, ct));
            Assert.Null(await IndexNameAsync(c, daily, TimescaleSupport.QueryStatsIoDailyHashBucketCoveringIndexName, ct));
            await DarlingMcpTestData.ExecAsync(c, ct, $"ANALYZE {hourly}");
            await DarlingMcpTestData.ExecAsync(c, ct, $"ANALYZE {daily}");
            var withoutIndexes = await RankAsync(postgres, coverage, ct);

            Assert.Equal(withoutIndexes, withIndexes);
        });
    }

    /// <summary>A store without TimescaleDB has no io rollup to index: the ladder reaches the top rung and builds neither index.</summary>
    [Fact]
    public async Task APlainPostgresStore_ReachesTheRung_AndBuildsNoIndex()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(c, ct);
            Assert.Equal(0L, await CountAsync(c, "SELECT count(*) FROM pg_extension WHERE extname = 'timescaledb'", ct));
            Assert.Equal(StorageVersion.SchemaVersion, (int)await CountAsync(c, "SELECT max(version) FROM darling_schema_version", ct));
            await RunRungAsync(c, ct);
            Assert.Equal(0L, await CountAsync(c,
                $"SELECT count(*) FROM pg_class WHERE relkind = 'i' AND relname IN ('{TimescaleSupport.QueryStatsIoHourlyHashBucketCoveringIndexName}', '{TimescaleSupport.QueryStatsIoDailyHashBucketCoveringIndexName}')", ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// A TimescaleDB store the sweep has built the rollups on. With <paramref name="seed"/>, one-day chunks of raw rows refreshed into both rollups, the raw
    /// rows inside the rollup's whole hours deleted (so only a rollup answers for them), and the chunks that end by 11-24 compressed and the later ones not.
    /// </summary>
    private static async Task WithStoreAsync(bool seed, Func<NpgsqlConnection, string, string, string, CancellationToken, Task> body)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(c, ct);
            Assert.SkipUnless(await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct), "The V353 tests index continuous aggregates, which need TimescaleDB.");
            await TimescaleSupport.ConvertToHypertablesAsync(c, null, ct);
            await DarlingMcpTestData.ExecAsync(c, ct, "SELECT _timescaledb_functions.stop_background_workers()");
            await TimescaleSupport.EnsureContinuousAggregatesAsync(c, null, ct);
            await TimescaleSupport.EnsureAggregateCompressionAsync(c, null, ct);
            await DarlingMcpTestData.ExecAsync(c, ct, "SELECT _timescaledb_functions.stop_background_workers()");
            var hourly = await MaterializationAsync(c, TimescaleSupport.QueryStatsIoHourlyView, ct);
            var daily = await MaterializationAsync(c, TimescaleSupport.QueryStatsIoDailyView, ct);
            if (seed)
            {
                foreach (var relation in new[] { hourly, daily })
                {
                    await DarlingMcpTestData.ExecAsync(c, ct, $"SELECT set_chunk_time_interval('{relation}'::regclass, INTERVAL '1 day')");
                }

                await DarlingMcpTestData.RegisterServerAsync(c, ServerId, ServerName, ct);
                await SeedRawAsync(c, ct);
                await DarlingMcpTestData.ExecAsync(c, ct,
                    $"CALL refresh_continuous_aggregate('collect.{TimescaleSupport.QueryStatsIoHourlyView}', TIMESTAMP '2026-11-20 00:00:00', TIMESTAMP '2026-11-28 00:00:00')");
                await DarlingMcpTestData.ExecAsync(c, ct,
                    $"CALL refresh_continuous_aggregate('collect.{TimescaleSupport.QueryStatsIoDailyView}', TIMESTAMP '2026-11-20 00:00:00', TIMESTAMP '2026-11-26 00:00:00')");
                await DarlingMcpTestData.ExecAsync(c, ct,
                    "DELETE FROM collect.query_stats WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3", ServerId, RollupFrom, HourlyCeiling);
                foreach (var relation in new[] { hourly, daily })
                {
                    Assert.True(await CountAsync(c, $"SELECT count(compress_chunk(k, if_not_compressed => true)) FROM show_chunks('{relation}'::regclass, older_than => TIMESTAMP '2026-11-24 00:00:00') AS k", ct) > 0,
                        $"{relation} must have a chunk to compress");
                    await DarlingMcpTestData.ExecAsync(c, ct, $"ANALYZE {relation}");
                }

                await DarlingMcpTestData.ExecAsync(c, ct, "ANALYZE collect.query_stats");
            }

            await body(c, scratch.ConnectionString, hourly, daily, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>Raw rows every hour of [11-20, 11-28): ties, a database split and a cut at the limit, so the rank has more to order than one winner.</summary>
    private static async Task SeedRawAsync(NpgsqlConnection c, CancellationToken ct)
    {
        const string columns = "(collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, statement_start_offset, statement_end_offset, delta_worker_time, delta_elapsed_time, delta_execution_count, delta_logical_reads, plan_generation_num, max_dop)";
        await DarlingMcpTestData.ExecAsync(c, ct,
            $@"INSERT INTO collect.query_stats {columns}
SELECT extract(epoch FROM t)::bigint * 100 + p.n, t + interval '30 minutes', $1, $2, p.db, p.hash, p.hash || '_SQL', 0, 400,
       p.cpu + ((extract(hour FROM t)::bigint * 7 + extract(day FROM t)::bigint * 13) % 50) * 1001, 1000, 10, 0, 3600, 1024
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t
CROSS JOIN (VALUES
    (1, 'Sales', '0xA01', 2000000::bigint), (2, 'App', '0xA01', 500000::bigint), (3, 'Sales', '0xA02', 1800000::bigint),
    (4, 'Ops', '0xA03', 1200000::bigint), (5, 'Zulu', '0xA04', 1200000::bigint), (6, 'App', '0xA05', 900000::bigint), (7, 'Ops', '0xA05', 900000::bigint),
    (8, 'Kilo', '0xB01', 300000::bigint), (9, 'Kilo', '0xB02', 300000::bigint), (10, 'Kilo', '0xB03', 300000::bigint),
    (11, 'Kilo', '0xB04', 300000::bigint), (12, 'Kilo', '0xB05', 300000::bigint)) AS p(n, db, hash, cpu)",
            ServerId, ServerName, HourlyFloor, new DateTime(2026, 11, 28, 0, 0, 0, DateTimeKind.Unspecified));
    }

    private static RollupCoverage Coverage()
    {
        var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal)
        {
            [TimescaleSupport.QueryStatsIntervalHourlyView] = HourlyFloor,
            [TimescaleSupport.QueryStatsIoHourlyView] = HourlyFloor,
            [TimescaleSupport.QueryStatsIoDailyView] = HourlyFloor,
        };
        var ceilings = new Dictionary<string, DateTime>(StringComparer.Ordinal)
        {
            [TimescaleSupport.QueryStatsIntervalHourlyView] = HourlyCeiling,
            [TimescaleSupport.QueryStatsIoHourlyView] = HourlyCeiling,
            [TimescaleSupport.QueryStatsIoDailyView] = DailyCeiling,
        };
        return new RollupCoverage(floors, new Dictionary<string, DateTime>(StringComparer.Ordinal), RollupAvailability.All, ceilings)
        {
            IoDailyUnsettled = new Dictionary<string, IReadOnlyList<(DateTime From, DateTime To)>>(StringComparer.Ordinal) { [TimescaleSupport.QueryStatsIoDailyView] = [] },
        };
    }

    private static async Task<List<string>> RankAsync(NpgsqlDataSource postgres, RollupCoverage coverage, CancellationToken ct) =>
        (await DarlingHeadroomReader.ReadPlanRiskCandidatesOverCpuHoursAsync(
            postgres, ServerId, Start, End, Hours, Limit, 120, (_, _) => ValueTask.FromResult(coverage), ct))
        .Select(r => string.Join("|", r.QueryHash, r.CpuMs.ToString("R", CultureInfo.InvariantCulture), r.DatabaseName ?? "",
            r.OtherDatabases.ToString(CultureInfo.InvariantCulture), r.UnnamedCpu.ToString()))
        .ToList();

    private static string ChunkCountSql(string relation, bool compressed) =>
        $"SELECT count(*) FROM timescaledb_information.chunks WHERE format('%I.%I', hypertable_schema, hypertable_name)::regclass = '{relation}'::regclass AND {(compressed ? "" : "NOT ")}is_compressed";

    private static async Task AssertIndexesAsync(NpgsqlConnection c, string hourly, string daily, CancellationToken ct)
    {
        foreach (var (relation, name) in new[]
        {
            (hourly, TimescaleSupport.QueryStatsIoHourlyHashBucketCoveringIndexName),
            (daily, TimescaleSupport.QueryStatsIoDailyHashBucketCoveringIndexName),
        })
        {
            await using var command = new NpgsqlCommand(
                @"SELECT (SELECT string_agg(a.attname || CASE WHEN (i.indoption[k.n - 1] & 1) = 1 THEN ' DESC' ELSE '' END, ', ' ORDER BY k.n)
                          FROM generate_series(1, i.indnkeyatts::int) AS k(n) JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[k.n - 1]),
                         (SELECT string_agg(a.attname, ', ' ORDER BY k.n)
                          FROM generate_series(i.indnkeyatts::int + 1, i.indnatts::int) AS k(n) JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[k.n - 1])
                  FROM pg_index i JOIN pg_class ic ON ic.oid = i.indexrelid
                  WHERE i.indrelid = $1::regclass AND ic.relname = $2", c);
            command.Parameters.AddWithValue(relation);
            command.Parameters.AddWithValue(name);
            await using var reader = await command.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct), $"{relation} has no {name}");
            Assert.Equal(KeyColumns, reader.GetString(0));
            Assert.Equal(IncludeColumns, reader.GetString(1));
        }
    }

    /// <summary>The index's schema-qualified name when <paramref name="relation"/> has an index called <paramref name="name"/>, else null.</summary>
    private static async Task<string?> IndexNameAsync(NpgsqlConnection c, string relation, string name, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT i.indexrelid::regclass::text FROM pg_index i JOIN pg_class ic ON ic.oid = i.indexrelid WHERE i.indrelid = $1::regclass AND ic.relname = $2", c);
        command.Parameters.AddWithValue(relation);
        command.Parameters.AddWithValue(name);
        return await command.ExecuteScalarAsync(ct) as string;
    }

    /// <summary>The index's oid, which a rebuild changes.</summary>
    private static async Task<uint?> IndexOidAsync(NpgsqlConnection c, string relation, string name, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT i.indexrelid FROM pg_index i JOIN pg_class ic ON ic.oid = i.indexrelid WHERE i.indrelid = $1::regclass AND ic.relname = $2", c);
        command.Parameters.AddWithValue(relation);
        command.Parameters.AddWithValue(name);
        return await command.ExecuteScalarAsync(ct) as uint?;
    }

    private static async Task RunRungAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await using var tx = await c.BeginTransactionAsync(ct);
        await using (var command = new NpgsqlCommand(IoHashBucketCoveringIndexes.MigrationSql, c, tx))
        {
            await command.ExecuteNonQueryAsync(ct);
        }

        await tx.CommitAsync(ct);
    }

    private static async Task<string> MaterializationAsync(NpgsqlConnection c, string view, CancellationToken ct)
    {
        var materialization = await TimescaleSupport.ResolveMaterializationAsync(c, view, ct);
        Assert.NotNull(materialization);
        return $"\"{materialization.Value.Schema}\".\"{materialization.Value.Name}\"";
    }

    private static async Task<long> CountAsync(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, c);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }
}
