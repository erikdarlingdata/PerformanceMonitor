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
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres, so none shares a table with another class. */

/// <summary>
/// Darling rung V354 (#11213): <c>collect.query_stats_grant_hourly</c>, the grant-only hourly continuous aggregate. The facts check that each
/// row's <c>grant_pick</c> is the newest raw row of its (server, hash, hour) under the reader's pick order, that the rung and the ensure sweep give a
/// migrated store the aggregate with its policy and retention (and a second run changes nothing, and a rewound store builds it again), and that a store
/// without TimescaleDB gets nothing.
/// </summary>
[Collection("live-postgres")]
public sealed class GrantHourlyRollupLiveTests
{
    private const int RungVersion = 354;
    private const int ServerA = -1121301;
    private const int ServerB = -1121302;
    private const string View = "collect." + GrantHourlyRollup.View;

    private static readonly DateTime Base = new(2026, 11, 20, 10, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime CreationBase = new(2026, 11, 1, 0, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime Epoch = new(1970, 1, 1, 0, 0, 0, DateTimeKind.Unspecified);

    /// <summary>One raw row: the hour and minute it lands in, a plan creation time as minutes past a base (null for none), a CPU delta, a grant, an execution count and the sample interval.</summary>
    private sealed record Raw(int Server, string Hash, int Hour, int Minute, int? Creation, long? Cpu, long? Grant, int Executions = 1, int? Interval = 60);

    private static readonly Raw[] Seed =
    {
        // The newest row of the hour wins, whatever the older row's grant.
        new(ServerA, "0xH1", 0, 10, 100, 5, 100), new(ServerA, "0xH1", 0, 20, 100, 5, 200),
        // A tie on collection time, creation time and CPU: the larger grant is the array's maximum.
        new(ServerA, "0xH1", 1, 15, 100, 5, 300), new(ServerA, "0xH1", 1, 15, 100, 5, 50),
        // A tie on collection time: a missing creation time sorts below a real one, so the real one wins even with the smaller CPU and grant.
        new(ServerA, "0xH1", 2, 30, null, 9, 400), new(ServerA, "0xH1", 2, 30, 200, 1, 11),
        // A tie on time and creation: a missing CPU delta sorts below a real one.
        new(ServerA, "0xH1", 3, 40, 300, null, 500), new(ServerA, "0xH1", 3, 40, 300, 3, 22),
        // A NULL grant alone reads as -1.
        new(ServerA, "0xH1", 4, 5, 1, 1, null),
        // The newest row has no grant while an older row does: the newest row is the pick, so the grant is -1.
        new(ServerA, "0xH1", 5, 10, 1, 1, 80), new(ServerA, "0xH1", 5, 50, 1, 1, null),
        // A zero-execution row is dropped, so the older row answers.
        new(ServerA, "0xH2", 0, 10, 1, 1, 7), new(ServerA, "0xH2", 0, 50, 1, 1, 999, Executions: 0),
        // An hour of zero-execution rows alone holds no aggregate row.
        new(ServerA, "0xH2", 1, 30, 1, 1, 5, Executions: 0),
        // A row the honest-source filter drops (sample interval 0) is skipped, so the older row answers.
        new(ServerA, "0xH2", 2, 10, 1, 1, 5), new(ServerA, "0xH2", 2, 55, 1, 1, 999, Interval: 0),
        // A missing sample interval is kept (IS DISTINCT FROM 0).
        new(ServerA, "0xH3", 0, 10, 1, 1, 33, Interval: null),
        // An empty hash is dropped.
        new(ServerA, "", 0, 10, 1, 1, 9),
        // Another server's rows with the same hash and hour pick on their own: the newest time wins over the larger grant.
        new(ServerB, "0xH1", 0, 10, 100, 5, 1000), new(ServerB, "0xH1", 0, 5, 100, 5, 2000),
        new(ServerB, "0xH2", 0, 10, 1, 1, 6),
    };

    private static string RequireLivePostgres()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live V354 tests (each mints its own scratch database).");
        return cs!;
    }

    [Fact]
    public void TheRungIsRegisteredAtItsVersion()
    {
        var rung = PgMigrations.Scripts.Single(m => m.Version == RungVersion);
        Assert.Equal("grant-hourly-rollup", rung.Name);
        Assert.Equal(GrantHourlyRollup.MigrationSql, rung.Sql);
    }

    /// <summary>
    /// After a refresh over a seed with ties, a NULL creation time, a NULL CPU delta, a NULL grant, a zero-execution row and a row the honest filter
    /// drops, each aggregate row's <c>grant_pick</c> equals the newest raw row of its (server, hash, hour) under the reader's pick order, and the
    /// aggregate holds a row for exactly the groups that have one.
    /// </summary>
    [Fact]
    public async Task EachRowsGrantPick_IsTheNewestRawRowOfItsServerHashAndHour_UnderTheReadersPickOrder()
    {
        await WithTimescaleStoreAsync(async (c, ct) =>
        {
            await DarlingMcpTestData.RegisterServerAsync(c, ServerA, "a11213-a", ct);
            await DarlingMcpTestData.RegisterServerAsync(c, ServerB, "a11213-b", ct);
            await InsertSeedAsync(c, ct);
            await DarlingMcpTestData.ExecAsync(c, ct,
                $"CALL refresh_continuous_aggregate('{View}', TIMESTAMP '2026-11-20 00:00:00', TIMESTAMP '2026-11-21 00:00:00')");

            var actual = new Dictionary<(int, string, DateTime), long[]>();
            await using (var command = new NpgsqlCommand($"SELECT server_id, query_hash, bucket, grant_pick FROM {View}", c))
            await using (var reader = await command.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    actual[(reader.GetInt32(0), reader.GetString(1), reader.GetDateTime(2))] = reader.GetFieldValue<long[]>(3);
                }
            }

            var expected = Seed
                .Where(r => r.Executions > 0 && r.Interval != 0 && r.Hash.Length > 0)
                .GroupBy(r => (r.Server, r.Hash, Base.AddHours(r.Hour)))
                .ToDictionary(g => g.Key, g => g.Select(Pick).Aggregate((a, b) => a.CompareTo(b) >= 0 ? a : b).Array);

            Assert.Equal(expected.Count, actual.Count);
            foreach (var (key, pick) in expected)
            {
                Assert.True(actual.TryGetValue(key, out var got), $"no aggregate row for {key}");
                Assert.Equal(pick, got);
            }

            // Spot checks that do not lean on the oracle above.
            Assert.Equal(200, actual[(ServerA, "0xH1", Base.AddHours(0))][3]);
            Assert.Equal(300, actual[(ServerA, "0xH1", Base.AddHours(1))][3]);
            Assert.Equal(11, actual[(ServerA, "0xH1", Base.AddHours(2))][3]);
            Assert.Equal(22, actual[(ServerA, "0xH1", Base.AddHours(3))][3]);
            Assert.Equal(-1, actual[(ServerA, "0xH1", Base.AddHours(4))][3]);
            Assert.Equal(-1, actual[(ServerA, "0xH1", Base.AddHours(5))][3]);
            Assert.Equal(7, actual[(ServerA, "0xH2", Base.AddHours(0))][3]);
            Assert.False(actual.ContainsKey((ServerA, "0xH2", Base.AddHours(1))));
            Assert.Equal(5, actual[(ServerA, "0xH2", Base.AddHours(2))][3]);
            Assert.Equal(1000, actual[(ServerB, "0xH1", Base.AddHours(0))][3]);
        });
    }

    /// <summary>
    /// On a store migrated before TimescaleDB, the rung (run once the table is a hypertable) creates the aggregate materialized only with no data. The sweep adds the
    /// io hourly's refresh policy and the 3 day retention, a second run of the rung and the sweep changes nothing, and a rewound store builds it again.
    /// </summary>
    [Fact]
    public async Task TheRung_CreatesTheAggregateWithItsPolicyAndRetention_ASecondRunChangesNothing_AndARewindBuildsItAgain()
    {
        await WithTimescaleStoreAsync(async (c, ct) =>
        {
            // WithTimescaleStoreAsync has swept already: start from a store that never had the aggregate, as a store migrated before TimescaleDB is.
            await DarlingMcpTestData.ExecAsync(c, ct, $"DROP MATERIALIZED VIEW {View}");
            Assert.Null(await ScalarAsync<string>(c, $"SELECT to_regclass('{View}')::text", ct));

            await RunRungAsync(c, ct);
            Assert.NotNull(await ScalarAsync<string>(c, $"SELECT to_regclass('{View}')::text", ct));
            Assert.True(await ScalarAsync<bool>(c,
                $"SELECT materialized_only FROM timescaledb_information.continuous_aggregates WHERE view_schema = 'collect' AND view_name = '{GrantHourlyRollup.View}'", ct));
            Assert.Equal(0L, await ScalarAsync<long>(c, $"SELECT count(*) FROM {View}", ct));
            Assert.Equal(0L, await ScalarAsync<long>(c, JobCountSql("policy_refresh_continuous_aggregate"), ct));

            await TimescaleSupport.EnsureContinuousAggregatesAsync(c, null, ct);
            await TimescaleSupport.EnsureRetentionPoliciesAsync(c, null, TimescaleSupport.RetentionSweepPass.Startup, ct);
            var first = await PolicyShapeAsync(c, ct);

            await using (var refresh = new NpgsqlCommand(
                "SELECT schedule_interval::text, config->>'start_offset', config->>'end_offset' FROM timescaledb_information.jobs " +
                $"WHERE hypertable_schema = 'collect' AND hypertable_name = '{GrantHourlyRollup.View}' AND proc_name = 'policy_refresh_continuous_aggregate'", c))
            await using (var reader = await refresh.ExecuteReaderAsync(ct))
            {
                Assert.True(await reader.ReadAsync(ct), "the aggregate has its refresh policy");
                Assert.Equal("01:00:00", reader.GetString(0));
                Assert.Equal("1 day", reader.GetString(1));
                Assert.Equal("01:00:00", reader.GetString(2));
            }

            Assert.True(await ScalarAsync<bool>(c,
                "SELECT (config->>'drop_after')::interval = interval '3 days' FROM timescaledb_information.jobs " +
                $"WHERE hypertable_schema = 'collect' AND hypertable_name = '{GrantHourlyRollup.View}' AND proc_name = 'policy_retention'", ct), "retention is 3 days");
            Assert.Contains(TimescaleSupport.RetentionPolicies, p => p.Relation == GrantHourlyRollup.View && p.Coverage.SequenceEqual(new[] { GrantHourlyRollup.View }));
            Assert.Equal(0L, await ScalarAsync<long>(c, $"SELECT count(*) FROM timescaledb_information.jobs WHERE hypertable_name = '{GrantHourlyRollup.View}' AND proc_name = 'policy_compression'", ct));

            // A second run of the rung and the sweep changes nothing: the same relation, the same jobs.
            var relationOid = await ScalarAsync<long>(c, $"SELECT '{View}'::regclass::oid::bigint", ct);
            await RunRungAsync(c, ct);
            await TimescaleSupport.EnsureContinuousAggregatesAsync(c, null, ct);
            await TimescaleSupport.EnsureRetentionPoliciesAsync(c, null, TimescaleSupport.RetentionSweepPass.Startup, ct);
            Assert.Equal(relationOid, await ScalarAsync<long>(c, $"SELECT '{View}'::regclass::oid::bigint", ct));
            Assert.Equal(first, await PolicyShapeAsync(c, ct));

            // A rewind drops it, and the climb builds it again.
            await RungRewindArtifacts.DropSentinelsAboveAsync(c, RungVersion - 1, ct);
            await DarlingMcpTestData.ExecAsync(c, ct, $"DELETE FROM darling_schema_version WHERE version >= {RungVersion}");
            Assert.Null(await ScalarAsync<string>(c, $"SELECT to_regclass('{View}')::text", ct));
            Assert.Equal(PgMigrations.Scripts.Count(m => m.Version >= RungVersion), await PgMigrations.MigrateAsync(c, ct));
            Assert.NotNull(await ScalarAsync<string>(c, $"SELECT to_regclass('{View}')::text", ct));
        });
    }

    /// <summary>A store without TimescaleDB: the rung and the sweep create nothing and raise nothing.</summary>
    [Fact]
    public async Task APlainPostgresStore_GetsNoAggregate_FromTheRungOrTheSweep_AndRaisesNothing()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(c, ct);
            Assert.Equal(0L, await ScalarAsync<long>(c, "SELECT count(*) FROM pg_extension WHERE extname = 'timescaledb'", ct));
            Assert.True(await ScalarAsync<long>(c, "SELECT max(version) FROM darling_schema_version", ct) >= RungVersion, "the ladder ran the rung");
            Assert.Null(await ScalarAsync<string>(c, $"SELECT to_regclass('{View}')::text", ct));

            await RunRungAsync(c, ct);
            Assert.Equal(0, await TimescaleSupport.EnsureContinuousAggregatesAsync(c, null, ct));
            Assert.Null(await ScalarAsync<string>(c, $"SELECT to_regclass('{View}')::text", ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// #11213: a store that has the timescaledb extension but a plain <c>query_stats</c> (never converted) builds no aggregate, because the rung builds it only
    /// on a hypertable. The viewer's V354 sentinel reads done for that shape, so the store does not read as V353 forever. The sentinel is found by its distance from the probe's last column, one column per rung above it.
    /// </summary>
    [Fact]
    public async Task AStoreWithTheExtensionAndAPlainQueryStats_ReadsV354AsDone_AndAHypertableWithoutTheAggregateDoesNot()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, emptyStore: true);
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(c, ct);
            Assert.SkipUnless(await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct), "The V354 sentinel test needs the TimescaleDB extension.");
            Assert.Equal(1L, await ScalarAsync<long>(c, "SELECT count(*) FROM pg_extension WHERE extname = 'timescaledb'", ct));
            Assert.Equal(0L, await ScalarAsync<long>(c, "SELECT count(*) FROM pg_inherits WHERE inhparent = to_regclass('collect.query_stats')", ct));
            Assert.Null(await ScalarAsync<string>(c, $"SELECT to_regclass('{View}')::text", ct));
            Assert.True(await V354SentinelAsync(c, ct), "extension installed, query_stats plain: the rung builds nothing, so the sentinel reads done");

            /* A hypertable whose aggregate is missing is a store the rung has not run on: the sentinel reads not done. Chunks are what make a hypertable inherit, so one row. */
            await TimescaleSupport.ConvertToHypertablesAsync(c, null, ct);
            await DarlingMcpTestData.ExecAsync(c, ct, "SELECT _timescaledb_functions.stop_background_workers()");
            await DarlingMcpTestData.RegisterServerAsync(c, ServerA, "a11213-a", ct);
            await InsertSeedAsync(c, ct);
            Assert.Equal(1L, await ScalarAsync<long>(c, "SELECT (count(*) > 0)::int FROM pg_inherits WHERE inhparent = to_regclass('collect.query_stats')", ct));
            Assert.False(await V354SentinelAsync(c, ct), "a hypertable with chunks and no aggregate is not at V354");
            await TimescaleSupport.EnsureContinuousAggregatesAsync(c, null, ct);
            Assert.True(await V354SentinelAsync(c, ct), "the aggregate exists");
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static async Task<bool> V354SentinelAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(ViewerDataService.StoreSchemaProbeSql, c);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        /* The probe's sentinels run in rung order, so this rung's is found by its distance from the newest: each rung added above it moves it one column in, up to V385. The probe is frozen
           there (#12180), so a rung after V385 has no column and is not counted (#12192: counting it read V353's column, which is done on a store without the aggregate). */
        return reader.GetBoolean(reader.FieldCount - 1 - LadderCounts.ProbedAbove(RungVersion));
    }

    /// <summary>A TimescaleDB store the ensure sweep has built every aggregate on, with the background workers stopped so only the test refreshes.</summary>
    private static async Task WithTimescaleStoreAsync(Func<NpgsqlConnection, CancellationToken, Task> body)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, emptyStore: true);
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(c, ct);
            Assert.SkipUnless(await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct), "The V354 tests build a continuous aggregate, which needs TimescaleDB.");
            await TimescaleSupport.ConvertToHypertablesAsync(c, null, ct);
            await DarlingMcpTestData.ExecAsync(c, ct, "SELECT _timescaledb_functions.stop_background_workers()");
            await TimescaleSupport.EnsureContinuousAggregatesAsync(c, null, ct);
            await DarlingMcpTestData.ExecAsync(c, ct, "SELECT _timescaledb_functions.stop_background_workers()");
            Assert.NotNull(await ScalarAsync<string>(c, $"SELECT to_regclass('{View}')::text", ct));
            await body(c, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static string Literal(DateTime? t) => t is null ? "NULL" : "TIMESTAMP '" + t.Value.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) + "'";

    private static string Literal(long? v) => v is null ? "NULL" : v.Value.ToString(CultureInfo.InvariantCulture);

    private static async Task InsertSeedAsync(NpgsqlConnection c, CancellationToken ct)
    {
        var id = 0;
        var values = string.Join(",\n", Seed.Select(r =>
        {
            id++;
            var time = Base.AddHours(r.Hour).AddMinutes(r.Minute);
            return $"({id}, {Literal(time)}, {r.Server}, '{(r.Server == ServerA ? "a11213-a" : "a11213-b")}', 'Sales', '{r.Hash}', '{r.Hash}_SQL', 0, 400, " +
                   $"{Literal(r.Cpu)}, 1000, {r.Executions}, 0, 1, 1024, {Literal(Creation(r))}, {Literal(r.Grant)}, {Literal(r.Interval)})";
        }));
        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, statement_start_offset, statement_end_offset, " +
            "delta_worker_time, delta_elapsed_time, delta_execution_count, delta_logical_reads, plan_generation_num, max_dop, creation_time, max_grant_kb, sample_interval_seconds) VALUES\n" + values);
    }

    private static DateTime? Creation(Raw r) => r.Creation is int m ? CreationBase.AddMinutes(m) : null;

    private static long Micros(DateTime t) => (t - Epoch).Ticks / 10;

    /// <summary>The raw row's pick under the reader's order, stated from the order itself: collection time, then creation time (none last), then CPU delta (none last), then the grant (none as -1).</summary>
    private static Ordered Pick(Raw r)
    {
        const long Lowest = -9223372036854775807;
        var time = Base.AddHours(r.Hour).AddMinutes(r.Minute);
        return new Ordered(new[]
        {
            Micros(time),
            Creation(r) is DateTime created ? Micros(created) : Lowest,
            r.Cpu ?? Lowest,
            r.Grant ?? -1,
        });
    }

    private readonly record struct Ordered(long[] Array)
    {
        public int CompareTo(Ordered other)
        {
            for (var i = 0; i < Array.Length; i++)
            {
                var c = Array[i].CompareTo(other.Array[i]);
                if (c != 0)
                {
                    return c;
                }
            }

            return 0;
        }
    }

    private static string JobCountSql(string proc) =>
        $"SELECT count(*) FROM timescaledb_information.jobs WHERE hypertable_schema = 'collect' AND hypertable_name = '{GrantHourlyRollup.View}' AND proc_name = '{proc}'";

    /// <summary>The aggregate's jobs by proc, schedule and config, in a stable order: what a second run must leave as it is.</summary>
    private static async Task<string> PolicyShapeAsync(NpgsqlConnection c, CancellationToken ct) =>
        await ScalarAsync<string>(c,
            "SELECT coalesce(string_agg(job_id || ':' || proc_name || ':' || schedule_interval::text || ':' || config::text, ';' ORDER BY job_id), '') FROM timescaledb_information.jobs " +
            $"WHERE hypertable_schema = 'collect' AND hypertable_name = '{GrantHourlyRollup.View}'", ct);

    private static async Task RunRungAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await using var tx = await c.BeginTransactionAsync(ct);
        await using (var command = new NpgsqlCommand(GrantHourlyRollup.MigrationSql, c, tx))
        {
            await command.ExecuteNonQueryAsync(ct);
        }

        await tx.CommitAsync(ct);
    }

    private static async Task<T> ScalarAsync<T>(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, c);
        var value = await command.ExecuteScalarAsync(ct);
        return value is null or DBNull ? default! : (T)Convert.ChangeType(value, typeof(T), CultureInfo.InvariantCulture);
    }
}
