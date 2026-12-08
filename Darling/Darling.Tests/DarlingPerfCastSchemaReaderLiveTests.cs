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
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10539: the PerfCast schema read on seeded procedure stats, query stats and index_object_stats rows. Each schema's module CPU per UTC
/// hour from raw, trimmed at an edge hour, from the procedure io hourly alone and stitched across the rollup's edges, the statement CPU
/// per hour as the floor's denominator, and each schema's daily size with its growth. #1776 own-store: each test mints its own scratch
/// database through <see cref="ScratchPostgres"/>.
/// </summary>
[Collection("live-postgres")]
public sealed class DarlingPerfCastSchemaReaderLiveTests
{
    private const string Server = "darling-perfcast-schema";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(Server);

    /* The clock: 2026-11-30 05:30 UTC, a 5 hour lookback, so the window is (00:30, 05:30] and touches hours 00:00 to 05:00. */
    private static readonly DateTime AsOf = new(2026, 11, 30, 5, 30, 0, DateTimeKind.Utc);
    private static readonly TimeSpan Lookback = TimeSpan.FromHours(5);
    private static readonly DateTime Day = new(2026, 11, 30, 0, 0, 0, DateTimeKind.Unspecified);
    private static readonly TimeSpan Deadline = TimeSpan.FromSeconds(30);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task WithStoreAsync(
        Func<NpgsqlConnection, CancellationToken, Task> seed, Func<NpgsqlDataSource, string, CancellationToken, Task> body)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the PerfCast schema read live tests (they mint their own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, Server, ct);
            await seed(connection, ct);
        }

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(postgres, scratch.ConnectionString, ct);
    }

    private static long _id = 5000;

    private static Task ProcedureAsync(
        NpgsqlConnection c, CancellationToken ct, string database, string? schema, DateTime at, long workerUs, int intervalSeconds = 300, string name = "p_tenant") =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
VALUES ($1, $2, $3, $4, $5, $6, $7, '0x0b', $8, $8, 1, $9)",
            Interlocked.Increment(ref _id), DarlingMcpTestData.Naive(at), ServerId, Server, database, (object?)schema ?? DBNull.Value, name, workerUs, intervalSeconds);

    private static Task StatementAsync(NpgsqlConnection c, CancellationToken ct, string database, DateTime at, long workerUs, string hash = "0x01") =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
VALUES ($1, $2, $3, $4, $5, $6, '0x0a', $7, $7, 1, 300)",
            Interlocked.Increment(ref _id), DarlingMcpTestData.Naive(at), ServerId, Server, database, hash, workerUs);

    private static Task IndexAsync(
        NpgsqlConnection c, CancellationToken ct, string database, string schema, int objectId, int indexId, DateTime at, double reservedMb, double usedMb) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.index_object_stats (collection_id, collection_time, server_id, server_name, database_name, database_id, schema_name, object_id, table_name, index_id, reserved_mb, used_mb, row_lock_wait_in_ms, index_lock_promotion_count)
VALUES ($1, $2, $3, $4, $5, 5, $6, $7, 't', $8, $9, $10, 0, 0)",
            Interlocked.Increment(ref _id), DarlingMcpTestData.Naive(at), ServerId, Server, database, schema, objectId, indexId, (decimal)reservedMb, (decimal)usedMb);

    private static ValueTask<RollupCoverage> Unmeasured(NpgsqlDataSource _, CancellationToken __) =>
        ValueTask.FromResult(new RollupCoverage(
            new Dictionary<string, DateTime>(StringComparer.Ordinal), new Dictionary<string, DateTime>(StringComparer.Ordinal),
            RollupAvailability.None, new Dictionary<string, DateTime>(StringComparer.Ordinal)));

    /// <summary>Coverage for the procedure rollups alone: the statement CPU read finds no query stats rollup in it and reads raw, so the
    /// store needs only the procedure io hourly the test builds.</summary>
    private static Func<NpgsqlDataSource, CancellationToken, ValueTask<RollupCoverage>> Measured(DateTime floor, DateTime ceiling)
    {
        string[] views = [TimescaleSupport.ProcedureStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView];
        var coverage = new RollupCoverage(
            views.ToDictionary(v => v, _ => DarlingMcpTestData.Naive(floor), StringComparer.Ordinal),
            new Dictionary<string, DateTime>(StringComparer.Ordinal),
            RollupAvailability.All,
            views.ToDictionary(v => v, _ => DarlingMcpTestData.Naive(ceiling), StringComparer.Ordinal));
        return (_, _) => ValueTask.FromResult(coverage);
    }

    /// <summary>The procedure io hourly, built from the raw rows as a table, so a store without TimescaleDB holds the relation the read names.</summary>
    private static string MaterializedProcedureIoHourly() =>
        TimescaleSupport.CreateProcedureStatsIoHourlySql
            .Replace("CREATE MATERIALIZED VIEW IF NOT EXISTS", "CREATE TABLE", StringComparison.Ordinal)
            .Replace("WITH (timescaledb.continuous) AS", "AS", StringComparison.Ordinal)
            .Replace("WITH NO DATA", "", StringComparison.Ordinal)
            .Replace("time_bucket('1 hour', collection_time)", "date_trunc('hour', collection_time)", StringComparison.Ordinal);

    private static Task<PerfCastSchemaRead> ReadAsync(
        NpgsqlDataSource postgres, CancellationToken ct, Func<NpgsqlDataSource, CancellationToken, ValueTask<RollupCoverage>>? coverage = null) =>
        DarlingPerfCastSchemaReader.ReadAsync(postgres, ServerId, Lookback, AsOf, Deadline, coverage ?? Unmeasured, ct);

    private static IReadOnlyList<double?> CpuOf(PerfCastSchemaRead read, string database, string schema) =>
        read.SchemaCpu.Single(s => s.DatabaseName == database && s.SchemaName == schema).ProcedureCpuMs;

    /// <summary>One procedure stats run inside the window that read <paramref name="drainRows"/> rows and stored all of them.</summary>
    private static Task ProcedureRunAsync(NpgsqlConnection c, CancellationToken ct, long drainRows) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, drain_rows_read)
VALUES (1, $1, $2, 'procedure_stats', $3, 5, 'SUCCESS', $4, $4)",
            ServerId, Server, DarlingMcpTestData.Naive(Day.AddHours(2)), drainRows);

    [Theory]
    [InlineData(3000L, 0L)]
    [InlineData(5000L, 1L)]
    public async Task A_procedure_stats_run_is_at_its_candidate_cap_only_at_that_collector_s_own_cap(long drainRows, long atCap)
    {
        // The procedure stats collector reads at most 5,000 candidates a run, the query stats collector 2,000: 3,000 is under the cap.
        await WithStoreAsync((c, ct) => ProcedureRunAsync(c, ct, drainRows), async (postgres, _, ct) =>
        {
            var read = await ReadAsync(postgres, ct);
            Assert.Equal(atCap, read.Collector.RunsAtCandidateCap);
        });
    }

    [Fact]
    public async Task Raw_only_reads_each_schema_per_hour_with_nulls_where_no_row_counts_and_leaves_out_the_baseline_rows()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await ProcedureAsync(c, ct, "app", "t1", Day.AddHours(1).AddMinutes(10), 3_000_000);
            await ProcedureAsync(c, ct, "app", "t1", Day.AddHours(1).AddMinutes(40), 1_000_000, name: "p_two");
            await ProcedureAsync(c, ct, "app", "t1", Day.AddHours(1).AddMinutes(50), 9_000_000, intervalSeconds: 0);
            await ProcedureAsync(c, ct, "app", "t2", Day.AddHours(3).AddMinutes(20), 2_000_000);
            /* A module whose schema did not resolve is read in dbo. */
            await ProcedureAsync(c, ct, "app", null, Day.AddHours(2).AddMinutes(20), 500_000);
            await StatementAsync(c, ct, "app", Day.AddHours(1).AddMinutes(10), 6_000_000);
            await StatementAsync(c, ct, "other", Day.AddHours(1).AddMinutes(20), 2_000_000, hash: "0x02");
        }, async (postgres, _, ct) =>
        {
            var read = await ReadAsync(postgres, ct);
            Assert.Equal(Enumerable.Range(0, 6).Select(h => DateTime.SpecifyKind(Day.AddHours(h), DateTimeKind.Utc)), read.HoursUtc);
            Assert.Equal(new double?[] { null, 4000, null, null, null, null }, CpuOf(read, "app", "t1"));
            Assert.Equal(new double?[] { null, null, null, 2000, null, null }, CpuOf(read, "app", "t2"));
            Assert.Equal(new double?[] { null, null, 500, null, null, null }, CpuOf(read, "app", "dbo"));
            Assert.Equal("procedure_stats", read.CpuSource);
            Assert.Equal(1, read.Collector.BaselineRows);
            /* The statement CPU sums every database's: the floor's denominator. */
            Assert.Equal(new double?[] { null, 8000, null, null, null, null }, read.StatementCpuMs);

            var (units, statement) = read.ToEngineInputs();
            var t1 = units.Single(u => u.DatabaseName == "app.t1");
            Assert.Equal("app", t1.HostDatabaseName);
            Assert.Equal("t1", t1.SchemaName);
            Assert.Equal(6, statement.Count);
        });
    }

    [Fact]
    public async Task The_first_hour_counts_only_the_part_of_a_row_s_interval_after_the_window_start()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            /* The window starts at 00:30. Collected at 00:35 over 900 s, so its interval is (00:20, 00:35]: 5 of its 15 minutes are inside. */
            await ProcedureAsync(c, ct, "app", "t1", Day.AddMinutes(35), 9_000_000, intervalSeconds: 900);
            await ProcedureAsync(c, ct, "app", "t2", Day.AddMinutes(50), 3_000_000, intervalSeconds: 300);
        }, async (postgres, _, ct) =>
        {
            var read = await ReadAsync(postgres, ct);
            Assert.Equal(3000, CpuOf(read, "app", "t1")[0]!.Value, 6);
            Assert.Equal(3000, CpuOf(read, "app", "t2")[0]!.Value, 6);
        });
    }

    [Fact]
    public async Task A_stitched_read_takes_each_hour_from_one_tier_and_counts_an_hour_on_the_ceiling_once()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            foreach (var hour in new[] { 1, 2, 4 })
            {
                await ProcedureAsync(c, ct, "app", "t1", Day.AddHours(hour).AddMinutes(10), 1_000_000L * hour);
                await ProcedureAsync(c, ct, "app", "t1", Day.AddHours(hour).AddMinutes(40), 100_000L * hour, name: "p_two");
            }
        }, async (postgres, connectionString, ct) =>
        {
            var raw = await ReadAsync(postgres, ct);
            Assert.Equal(new double?[] { null, 1100, 2200, null, 4400, null }, CpuOf(raw, "app", "t1"));

            /* The rollup's floor is 02:00 and its ceiling 04:30, so it serves 02:00 and 03:00 and leaves 04:00 to raw. Hour 02:00's raw rows
               are deleted, so only a read of the rollup there answers. */
            await using (var owner = new NpgsqlConnection(connectionString))
            {
                await owner.OpenAsync(ct);
                await DarlingMcpTestData.ExecAsync(owner, ct, MaterializedProcedureIoHourly());
                await DarlingMcpTestData.ExecAsync(owner, ct,
                    "DELETE FROM collect.procedure_stats WHERE collection_time >= $1 AND collection_time < $2",
                    DarlingMcpTestData.Naive(Day.AddHours(2)), DarlingMcpTestData.Naive(Day.AddHours(3)));
            }

            var stitched = await ReadAsync(postgres, ct, Measured(Day.AddHours(2), Day.AddHours(4).AddMinutes(30)));
            Assert.Equal("procedure_stats+" + TimescaleSupport.ProcedureStatsIoHourlyView, stitched.CpuSource);
            Assert.Equal(CpuOf(raw, "app", "t1"), CpuOf(stitched, "app", "t1"));
            Assert.Equal(2, stitched.Collector.RollupHours);
            Assert.Equal(4, stitched.Collector.RawHours);
        });
    }

    [Fact]
    public async Task The_rollup_alone_with_an_as_of_inside_an_hour_never_reads_that_hour_s_bucket()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await ProcedureAsync(c, ct, "app", "t1", Day.AddHours(3).AddMinutes(20), 2_000_000);
            await ProcedureAsync(c, ct, "app", "t1", Day.AddHours(5).AddMinutes(45), 9_000_000);
        }, async (postgres, connectionString, ct) =>
        {
            await using (var owner = new NpgsqlConnection(connectionString))
            {
                await owner.OpenAsync(ct);
                await DarlingMcpTestData.ExecAsync(owner, ct, MaterializedProcedureIoHourly());
                await DarlingMcpTestData.ExecAsync(owner, ct, "DELETE FROM collect.procedure_stats");
            }

            var rollup = await ReadAsync(postgres, ct);
            Assert.Equal(TimescaleSupport.ProcedureStatsIoHourlyView, rollup.CpuSource);
            Assert.Equal(new double?[] { null, null, null, 2000, null, null }, CpuOf(rollup, "app", "t1"));
            Assert.Equal(4, rollup.Collector.RollupHours);
        });
    }

    /// <summary>#11026: with the coverage not measured the procedure io hourly alone answers, and a start one tick past 01:00 is 01:00 to
    /// the SQL, so it reads the 01:00 bucket. The served count takes the same cut start: over (01:00, 06:00] the rollup serves 01:00 to
    /// 05:00 at an as_of on the hour and one tick past it, 5 hours both times.</summary>
    [Fact]
    public async Task An_unmeasured_rollup_read_counts_the_first_bucket_it_reads_at_a_start_one_tick_past_the_hour()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await ProcedureAsync(c, ct, "app", "t1", Day.AddHours(1).AddMinutes(10), 1_000_000);
            await ProcedureAsync(c, ct, "app", "t1", Day.AddHours(3).AddMinutes(20), 2_000_000);
        }, async (postgres, connectionString, ct) =>
        {
            await using (var owner = new NpgsqlConnection(connectionString))
            {
                await owner.OpenAsync(ct);
                await DarlingMcpTestData.ExecAsync(owner, ct, MaterializedProcedureIoHourly());
                await DarlingMcpTestData.ExecAsync(owner, ct, "DELETE FROM collect.procedure_stats");
            }

            var asOf = DateTime.SpecifyKind(Day.AddHours(6), DateTimeKind.Utc);
            var onHour = await DarlingPerfCastSchemaReader.ReadAsync(postgres, ServerId, TimeSpan.FromHours(5), asOf, Deadline, Unmeasured, ct);
            var past = await DarlingPerfCastSchemaReader.ReadAsync(postgres, ServerId, TimeSpan.FromHours(5), asOf.AddTicks(1), Deadline, Unmeasured, ct);
            Assert.Equal(TimescaleSupport.ProcedureStatsIoHourlyView, past.CpuSource);
            Assert.Equal(new double?[] { 1000, null, 2000, null, null, null }, CpuOf(past, "app", "t1"));
            Assert.Equal(CpuOf(onHour, "app", "t1"), CpuOf(past, "app", "t1"));
            Assert.Equal(5, onHour.Collector.RollupHours);
            Assert.Equal(5, past.Collector.RollupHours);
        });
    }

    [Fact]
    public async Task A_rollup_bucket_of_only_negative_deltas_counts_no_cpu_hour_and_makes_no_unit()
    {
        // #10998: the io hourly keeps negative deltas, so neg.dbo's only bucket sums below 0. The raw arm counts no CPU for that hour.
        await WithStoreAsync(async (c, ct) =>
        {
            await ProcedureAsync(c, ct, "app", "t1", Day.AddHours(3).AddMinutes(20), 2_000_000);
            await ProcedureAsync(c, ct, "neg", "dbo", Day.AddHours(3).AddMinutes(20), -4_000_000);
        }, async (postgres, connectionString, ct) =>
        {
            await using (var owner = new NpgsqlConnection(connectionString))
            {
                await owner.OpenAsync(ct);
                await DarlingMcpTestData.ExecAsync(owner, ct, MaterializedProcedureIoHourly());
                await DarlingMcpTestData.ExecAsync(owner, ct, "DELETE FROM collect.procedure_stats");
            }

            var read = await ReadAsync(postgres, ct);
            Assert.Equal(TimescaleSupport.ProcedureStatsIoHourlyView, read.CpuSource);
            Assert.Equal(new double?[] { null, null, null, 2000, null, null }, CpuOf(read, "app", "t1"));
            Assert.DoesNotContain(read.SchemaCpu, s => s.DatabaseName == "neg");
            Assert.Contains("neg", read.ObservedDatabases);
        });
    }

    [Fact]
    public async Task A_rollup_bucket_whose_largest_measured_delta_is_zero_counts_zero_as_the_raw_arm_does()
    {
        /* #10998: the io hourly leaves baseline rows out, so each of its rows is measured. zero.dbo's one row has a delta of 0, and
           mix.dbo's object has a delta of 0 and a negative delta in the same hour. The raw arm counts 0 for each hour, and so does the
           rollup: not null, and not mix.dbo's sum below 0. */
        await WithStoreAsync(async (c, ct) =>
        {
            await ProcedureAsync(c, ct, "app", "t1", Day.AddHours(3).AddMinutes(20), 2_000_000);
            await ProcedureAsync(c, ct, "zero", "dbo", Day.AddHours(3).AddMinutes(20), 0);
            await ProcedureAsync(c, ct, "mix", "dbo", Day.AddHours(3).AddMinutes(10), 0);
            await ProcedureAsync(c, ct, "mix", "dbo", Day.AddHours(3).AddMinutes(40), -3_000_000);
        }, async (postgres, connectionString, ct) =>
        {
            var raw = await ReadAsync(postgres, ct);
            Assert.Equal("procedure_stats", raw.CpuSource);
            Assert.Equal(new double?[] { null, null, null, 0, null, null }, CpuOf(raw, "zero", "dbo"));
            Assert.Equal(new double?[] { null, null, null, 0, null, null }, CpuOf(raw, "mix", "dbo"));

            await using (var owner = new NpgsqlConnection(connectionString))
            {
                await owner.OpenAsync(ct);
                await DarlingMcpTestData.ExecAsync(owner, ct, MaterializedProcedureIoHourly());
                await DarlingMcpTestData.ExecAsync(owner, ct, "DELETE FROM collect.procedure_stats");
            }

            var rollup = await ReadAsync(postgres, ct);
            Assert.Equal(TimescaleSupport.ProcedureStatsIoHourlyView, rollup.CpuSource);
            Assert.Equal(new double?[] { null, null, null, 2000, null, null }, CpuOf(rollup, "app", "t1"));
            Assert.Equal(new double?[] { null, null, null, 0, null, null }, CpuOf(rollup, "zero", "dbo"));
            Assert.Equal(new double?[] { null, null, null, 0, null, null }, CpuOf(rollup, "mix", "dbo"));
        });
    }

    [Fact]
    public async Task A_legacy_hourly_bucket_of_only_baseline_rows_counts_no_cpu_hour_and_makes_no_unit()
    {
        /* #10998: the legacy procedure hourly has no sample interval filter, so base.dbo's baseline row (a sample interval of 0 and a delta
           of 0) is a bucket whose sum is 0. The raw arm counts no CPU for that hour. */
        await WithStoreAsync(async (c, ct) =>
        {
            await ProcedureAsync(c, ct, "app", "t1", Day.AddHours(3).AddMinutes(20), 2_000_000);
            await ProcedureAsync(c, ct, "base", "dbo", Day.AddHours(3).AddMinutes(20), 0, intervalSeconds: 0);
        }, async (postgres, connectionString, ct) =>
        {
            await using (var owner = new NpgsqlConnection(connectionString))
            {
                await owner.OpenAsync(ct);
                await DarlingMcpTestData.ExecAsync(owner, ct, TimescaleSupport.CreateProcedureStatsHourlySql
                    .Replace("CREATE MATERIALIZED VIEW IF NOT EXISTS", "CREATE TABLE", StringComparison.Ordinal)
                    .Replace("WITH (timescaledb.continuous) AS", "AS", StringComparison.Ordinal)
                    .Replace("WITH NO DATA", "", StringComparison.Ordinal)
                    .Replace("time_bucket('1 hour', collection_time)", "date_trunc('hour', collection_time)", StringComparison.Ordinal));
                await DarlingMcpTestData.ExecAsync(owner, ct, "DELETE FROM collect.procedure_stats");
            }

            // The legacy hourly alone is measured, from 00:00 to 05:00, so it serves 01:00 to 04:00 and raw reads the edges.
            var legacy = TimescaleSupport.ProcedureStatsHourlyView;
            var coverage = new RollupCoverage(
                new Dictionary<string, DateTime>(StringComparer.Ordinal) { [legacy] = DarlingMcpTestData.Naive(Day) },
                new Dictionary<string, DateTime>(StringComparer.Ordinal),
                RollupAvailability.None,
                new Dictionary<string, DateTime>(StringComparer.Ordinal) { [legacy] = DarlingMcpTestData.Naive(Day.AddHours(5)) });
            var read = await ReadAsync(postgres, ct, (_, _) => ValueTask.FromResult(coverage));
            Assert.Equal("procedure_stats+" + legacy, read.CpuSource);
            Assert.Equal(new double?[] { null, null, null, 2000, null, null }, CpuOf(read, "app", "t1"));
            Assert.DoesNotContain(read.SchemaCpu, s => s.DatabaseName == "base");
            Assert.Contains("base", read.ObservedDatabases);
        });
    }

    [Fact]
    public async Task A_read_stitching_the_legacy_hourly_to_the_io_hourly_counts_a_measured_zero_from_the_floor_and_no_baseline_below_it()
    {
        /* #11019: the legacy procedure hourly serves the buckets below the stitch floor (03:00) and the io hourly the buckets from it. base.dbo's
           baseline row is in the legacy hour 02:00, just below the floor, a bucket of largest delta 0 that counts no CPU and makes no unit.
           zero.dbo's measured delta of 0 is in the io hour 03:00, at the floor, and counts 0. app.t1 counts 2000 ms below the floor and 3000 at it. */
        await WithStoreAsync(async (c, ct) =>
        {
            await ProcedureAsync(c, ct, "app", "t1", Day.AddHours(1).AddMinutes(20), 2_000_000);
            await ProcedureAsync(c, ct, "base", "dbo", Day.AddHours(2).AddMinutes(20), 0, intervalSeconds: 0);
            await ProcedureAsync(c, ct, "app", "t1", Day.AddHours(3).AddMinutes(20), 3_000_000);
            await ProcedureAsync(c, ct, "zero", "dbo", Day.AddHours(3).AddMinutes(20), 0);
        }, async (postgres, connectionString, ct) =>
        {
            await using (var owner = new NpgsqlConnection(connectionString))
            {
                await owner.OpenAsync(ct);
                await DarlingMcpTestData.ExecAsync(owner, ct, TimescaleSupport.CreateProcedureStatsHourlySql
                    .Replace("CREATE MATERIALIZED VIEW IF NOT EXISTS", "CREATE TABLE", StringComparison.Ordinal)
                    .Replace("WITH (timescaledb.continuous) AS", "AS", StringComparison.Ordinal)
                    .Replace("WITH NO DATA", "", StringComparison.Ordinal)
                    .Replace("time_bucket('1 hour', collection_time)", "date_trunc('hour', collection_time)", StringComparison.Ordinal));
                await DarlingMcpTestData.ExecAsync(owner, ct, MaterializedProcedureIoHourly());
                await DarlingMcpTestData.ExecAsync(owner, ct, "DELETE FROM collect.procedure_stats");
            }

            /* The legacy hourly is measured from 00:00 and the io hourly from 03:00, both to 05:00, and the interval hourly holds no row, so
               the legacy hourly stitches to the io hourly at 03:00 and the buckets 01:00 to 04:00 are read from the stitch. */
            var legacy = TimescaleSupport.ProcedureStatsHourlyView;
            var io = TimescaleSupport.ProcedureStatsIoHourlyView;
            var coverage = new RollupCoverage(
                new Dictionary<string, DateTime>(StringComparer.Ordinal) { [legacy] = DarlingMcpTestData.Naive(Day), [io] = DarlingMcpTestData.Naive(Day.AddHours(3)) },
                new Dictionary<string, DateTime>(StringComparer.Ordinal),
                RollupAvailability.All,
                new Dictionary<string, DateTime>(StringComparer.Ordinal) { [legacy] = DarlingMcpTestData.Naive(Day.AddHours(5)), [io] = DarlingMcpTestData.Naive(Day.AddHours(5)) });
            var read = await ReadAsync(postgres, ct, (_, _) => ValueTask.FromResult(coverage));
            Assert.Contains(legacy, read.CpuSource, StringComparison.Ordinal);
            Assert.Contains(io, read.CpuSource, StringComparison.Ordinal);
            Assert.Equal(new double?[] { null, 2000, null, 3000, null, null }, CpuOf(read, "app", "t1"));
            Assert.Equal(new double?[] { null, null, null, 0, null, null }, CpuOf(read, "zero", "dbo"));
            Assert.DoesNotContain(read.SchemaCpu, s => s.DatabaseName == "base");
            Assert.Contains("base", read.ObservedDatabases);
        });
    }

    [Fact]
    public async Task Sizes_take_the_newest_row_per_index_per_day_and_leave_out_an_index_missing_from_the_newest_run()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            /* Index 1 has two rows today: the newer one counts. Index 2 was last seen yesterday, so the newest run no longer holds it. */
            await IndexAsync(c, ct, "app", "t1", 10, 1, Day.AddHours(1), 100, 80);
            await IndexAsync(c, ct, "app", "t1", 10, 1, Day.AddHours(4), 120, 90);
            await IndexAsync(c, ct, "app", "t1", 10, 2, Day.AddDays(-1).AddHours(4), 500, 400);
            await IndexAsync(c, ct, "app", "t2", 11, 1, Day.AddHours(4), 40, 30);
        }, async (postgres, _, ct) =>
        {
            var read = await ReadAsync(postgres, ct);
            var t1 = read.SchemaSizes.Single(s => s.SchemaName == "t1");
            Assert.Equal(120 * 1048576.0, t1.ReservedBytes, 3);
            Assert.Equal(90 * 1048576.0, t1.UsedBytes, 3);
            Assert.Null(t1.GrowthBytesPerDay);
            Assert.Equal(DateTime.SpecifyKind(Day.AddHours(4), DateTimeKind.Utc), read.NewestIndexRunUtc);
            Assert.Equal(40 * 1048576.0, read.SchemaSizes.Single(s => s.SchemaName == "t2").ReservedBytes, 3);
        });
    }

    [Fact]
    public async Task Six_daily_samples_give_no_growth_and_seven_give_a_slope()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            for (var d = 0; d < 6; d++)
            {
                await IndexAsync(c, ct, "app", "six", 20, 1, Day.AddDays(-d).AddHours(1), 1000 + 10 * (6 - d), 900 + 10 * (6 - d));
            }

            for (var d = 0; d < 7; d++)
            {
                await IndexAsync(c, ct, "app", "seven", 21, 1, Day.AddDays(-d).AddHours(1), 1000 + 5 * (7 - d), 900 + 5 * (7 - d));
            }
        }, async (postgres, _, ct) =>
        {
            var read = await ReadAsync(postgres, ct);
            var six = read.SchemaSizes.Single(s => s.SchemaName == "six");
            var seven = read.SchemaSizes.Single(s => s.SchemaName == "seven");
            Assert.Equal(6, six.Samples);
            Assert.Null(six.GrowthBytesPerDay);
            Assert.Equal(7, seven.Samples);
            Assert.Equal(5 * 1048576.0, seven.GrowthBytesPerDay!.Value, 3);
        });
    }

    [Fact]
    public async Task With_an_as_of_inside_a_day_the_growth_line_holds_at_most_14_daily_samples()
    {
        // as_of is 05:30, so the 14 days before it touch 15 UTC days (11-16 to 11-30). The line takes the newest 14.
        await WithStoreAsync(async (c, ct) =>
        {
            for (var d = 0; d < 20; d++)
            {
                await IndexAsync(c, ct, "app", "long", 22, 1, Day.AddDays(-d).AddHours(1), 1000 + 5 * (20 - d), 900 + 5 * (20 - d));
            }
        }, async (postgres, _, ct) =>
        {
            var size = (await ReadAsync(postgres, ct)).SchemaSizes.Single(s => s.SchemaName == "long");
            Assert.Equal(StorageHeadroomProjection.ShortLineDays, size.Samples);
            Assert.Equal(5 * 1048576.0, size.GrowthBytesPerDay!.Value, 3);
        });
    }

    /// <summary>A used size that bends, so a slope over other days than the line's would differ.</summary>
    private static double BentUsedMb(int daysBack) => 900 + 5 * (30 - daysBack) + (daysBack % 3) * 7 + (daysBack > 15 ? 40 * (daysBack - 15) : 0);

    [Fact]
    public async Task The_size_read_takes_only_the_14_day_line_plus_one_day_and_a_schema_with_only_older_samples_has_no_growth()
    {
        // #10942: as_of is 11-30 05:30, so the window (11-15 05:30, 11-30 05:30] holds the 01:00 rows of 11-16 to 11-30, 15 days.
        var windowFrom = DarlingMcpTestData.Naive(AsOf).AddDays(-(StorageHeadroomProjection.ShortLineDays + 1));
        double? inWindowSlope = null;
        await WithStoreAsync(async (c, ct) =>
        {
            for (var d = 0; d < 30; d++)
            {
                await IndexAsync(c, ct, "app", "daily", 23, 1, Day.AddDays(-d).AddHours(1), BentUsedMb(d) + 100, BentUsedMb(d));
            }

            for (var d = 20; d < 30; d++)
            {
                await IndexAsync(c, ct, "app", "old", 24, 1, Day.AddDays(-d).AddHours(1), 600, 500);
            }

            await ProcedureAsync(c, ct, "app", "old", Day.AddHours(3), 100_000);
        }, async (postgres, _, ct) =>
        {
            var rows = await DarlingPerfCastSchemaReader.ReadSizeRowsAsync(postgres, ServerId, DarlingMcpTestData.Naive(AsOf), 30, ct);
            Assert.Equal(15, rows.Count);
            Assert.All(rows, r => Assert.Equal("daily", r.SchemaName));
            Assert.All(rows, r => Assert.True(r.DayUtc.AddHours(1) > windowFrom, $"{r.DayUtc:o} is before the window"));
            Assert.Equal(Day.AddDays(-14), rows.Min(r => r.DayUtc));

            var read = await ReadAsync(postgres, ct);
            Assert.DoesNotContain(read.SchemaSizes, s => s.SchemaName == "old");
            var (units, _) = read.ToEngineInputs();
            var old = units.Single(u => u.DatabaseName == "app.old");
            Assert.Null(old.SizeBytesNow);
            Assert.Null(old.GrowthBytesPerDay);
            inWindowSlope = read.SchemaSizes.Single(s => s.SchemaName == "daily").GrowthBytesPerDay;
        });

        // The same slope with only the window's rows stored.
        await WithStoreAsync(async (c, ct) =>
        {
            for (var d = 0; d < 15; d++)
            {
                await IndexAsync(c, ct, "app", "daily", 23, 1, Day.AddDays(-d).AddHours(1), BentUsedMb(d) + 100, BentUsedMb(d));
            }
        }, async (postgres, _, ct) =>
        {
            var only = (await ReadAsync(postgres, ct)).SchemaSizes.Single(s => s.SchemaName == "daily");
            Assert.NotNull(inWindowSlope);
            Assert.Equal(only.GrowthBytesPerDay!.Value, inWindowSlope!.Value, 6);
        });
    }

    /// <summary>#10942: database legacy's index collection last ran 20 days before as_of, past the 15-day size window. Its schema old has
    /// CPU, its schema gone has none.</summary>
    [Fact]
    public async Task A_database_whose_index_rows_all_predate_the_size_window_is_not_read_and_its_last_run_still_shows()
    {
        var legacyRun = Day.AddDays(-20).AddHours(1);
        async Task LegacyAsync(NpgsqlConnection c, CancellationToken ct)
        {
            for (var d = 20; d < 30; d++)
            {
                await IndexAsync(c, ct, "legacy", "old", 31, 1, Day.AddDays(-d).AddHours(1), 600, 500);
                await IndexAsync(c, ct, "legacy", "gone", 32, 1, Day.AddDays(-d).AddHours(1), 300, 200);
            }

            await ProcedureAsync(c, ct, "legacy", "old", Day.AddHours(3), 100_000);
            // #10967: base has only a baseline procedure row and neg only a negative delta, and neither has an index row.
            await ProcedureAsync(c, ct, "base", "dbo", Day.AddHours(3), 100_000, intervalSeconds: 0);
            await ProcedureAsync(c, ct, "neg", "dbo", Day.AddHours(3), -100_000);
        }

        await WithStoreAsync(async (c, ct) =>
        {
            for (var d = 0; d < 15; d++)
            {
                await IndexAsync(c, ct, "app", "daily", 23, 1, Day.AddDays(-d).AddHours(1), BentUsedMb(d) + 100, BentUsedMb(d));
            }

            await LegacyAsync(c, ct);
        }, async (postgres, _, ct) =>
        {
            var read = await ReadAsync(postgres, ct);
            // Neither legacy schema is in the size window, so neither is a schema without a recent sample.
            Assert.DoesNotContain(read.SchemasWithoutRecentSample, n => n.StartsWith("legacy.", StringComparison.Ordinal));
            Assert.DoesNotContain(read.SchemaSizes, s => s.DatabaseName == "legacy");
            var (units, _) = read.ToEngineInputs();
            // With CPU, old has no size and no growth. With neither, gone is not read.
            var old = units.Single(u => u.DatabaseName == "legacy.old");
            Assert.Null(old.SizeBytesNow);
            Assert.Null(old.GrowthBytesPerDay);
            Assert.DoesNotContain(units, u => u.DatabaseName == "legacy.gone");
            Assert.Equal(DateTime.SpecifyKind(Day.AddHours(1), DateTimeKind.Utc), read.NewestIndexRunUtc);
            /* #10967: only app has an index row in the size window, and legacy, base and neg have procedure rows in the window. base and
               neg count no CPU, so they are no unit, and they are still observed. */
            Assert.Equal(new[] { "app", "base", "legacy", "neg" }, read.ObservedDatabases);
            Assert.DoesNotContain(units, u => u.HostDatabaseName is "base" or "neg");
        });

        // With only legacy's rows, the window holds none, and the newest row before it shows when the collector last ran.
        await WithStoreAsync(LegacyAsync, async (postgres, _, ct) =>
        {
            var read = await ReadAsync(postgres, ct);
            Assert.Empty(read.SchemaSizes);
            Assert.Equal(DateTime.SpecifyKind(legacyRun, DateTimeKind.Utc), read.NewestIndexRunUtc);
        });
    }

    /// <summary>#10967: the size window holds no row when its read runs, and an index collection is committed inside the window before
    /// the newest-run read. The newest run reported is the one before the window, the one the empty sizes agree with, not the run the
    /// size read did not see.</summary>
    [Fact]
    public async Task A_run_committed_in_the_window_after_the_size_read_is_not_reported_beside_its_empty_sizes()
    {
        var legacyRun = Day.AddDays(-20).AddHours(1);
        await WithStoreAsync(
            (c, ct) => IndexAsync(c, ct, "legacy", "old", 31, 1, legacyRun, 600, 500),
            async (postgres, cs, ct) =>
            {
                int committed = 0;
                var (rows, newest) = await DarlingPerfCastSchemaReader.ReadSizesAsync(postgres, ServerId, DarlingMcpTestData.Naive(AsOf), 30, ct, async token =>
                {
                    await using var c = new NpgsqlConnection(cs);
                    await c.OpenAsync(token);
                    await IndexAsync(c, token, "app", "t1", 10, 1, Day.AddHours(4), 120, 90);
                    committed++;
                });

                Assert.Equal(1, committed);
                Assert.Empty(rows);
                Assert.Equal(DateTime.SpecifyKind(legacyRun, DateTimeKind.Utc), newest);

                // The run the hook committed is in the window, so the next read sees it there.
                var (again, newestAgain) = await DarlingPerfCastSchemaReader.ReadSizesAsync(postgres, ServerId, DarlingMcpTestData.Naive(AsOf), 30, ct);
                Assert.NotEmpty(again);
                Assert.Equal(DateTime.SpecifyKind(Day.AddHours(4), DateTimeKind.Utc), newestAgain);
            });
    }
}
