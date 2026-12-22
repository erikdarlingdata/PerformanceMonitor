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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10528: the PerfCast tenant read on seeded query stats, procedure stats, size and collection log rows. Each database's statement CPU
/// per UTC hour from raw, from the io hourly alone and stitched across the rollup's edges, a statement inside a procedure counted once,
/// baseline and negative delta rows left out and counted, nulls where an hour has no row, the as_of bounds, a database with CPU and no
/// size, and the collector's cut runs. #1776 own-store: each test mints its own scratch database through <see cref="ScratchPostgres"/>.
/// </summary>
[Collection("live-postgres")]
public sealed class DarlingPerfCastTenantReaderLiveTests
{
    private const string Server = "darling-perfcast-tenant";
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
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the PerfCast tenant read live tests (they mint their own scratch database).");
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

    private static long _id = 1000;

    /// <summary>One statement row: <paramref name="workerUs"/> microseconds of CPU over <paramref name="intervalSeconds"/>.</summary>
    private static Task StatementAsync(NpgsqlConnection c, CancellationToken ct, string? database, DateTime at, long workerUs, int intervalSeconds = 300, string hash = "0x01") =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
VALUES ($1, $2, $3, $4, $5, $6, '0x0a', $7, $7, 1, $8)",
            Interlocked.Increment(ref _id), DarlingMcpTestData.Naive(at), ServerId, Server, (object?)database ?? DBNull.Value, hash, workerUs, intervalSeconds);

    private static Task ProcedureAsync(
        NpgsqlConnection c, CancellationToken ct, string database, DateTime at, long workerUs, int intervalSeconds = 300, string name = "p_tenant") =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
VALUES ($1, $2, $3, $4, $5, 'dbo', $8, '0x0b', $6, $6, 1, $7)",
            Interlocked.Increment(ref _id), DarlingMcpTestData.Naive(at), ServerId, Server, database, workerUs, intervalSeconds, name);

    /// <summary>One file IO row of database <paramref name="database"/>: <paramref name="readBytes"/> bytes read over <paramref name="intervalSeconds"/>.</summary>
    private static Task FileIoAsync(NpgsqlConnection c, CancellationToken ct, string database, DateTime at, long readBytes, int intervalSeconds) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.file_io_stats (collection_id, collection_time, server_id, server_name, database_name, file_name, delta_reads, delta_writes, delta_read_bytes, delta_write_bytes, sample_interval_seconds)
VALUES ($1, $2, $3, $4, $5, 'file_1', 10, 0, $6, 0, $7)",
            Interlocked.Increment(ref _id), DarlingMcpTestData.Naive(at), ServerId, Server, database, readBytes, intervalSeconds);

    /// <summary>One wait row: <paramref name="waitMs"/> ms of <paramref name="waitType"/> over <paramref name="intervalSeconds"/> (NULL for a
    /// row collected before V127).</summary>
    private static Task WaitAsync(NpgsqlConnection c, CancellationToken ct, string waitType, DateTime at, long waitMs, int? intervalSeconds) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms, sample_interval_seconds)
VALUES ($1, $2, $3, $4, $5, 3, $6, $7)",
            Interlocked.Increment(ref _id), DarlingMcpTestData.Naive(at), ServerId, Server, waitType, waitMs, (object?)intervalSeconds ?? DBNull.Value);

    /// <summary>A coverage that measures nothing: the read probes for the io hourly and reads raw where the store has none.</summary>
    private static ValueTask<RollupCoverage> Unmeasured(NpgsqlDataSource _, CancellationToken __) =>
        ValueTask.FromResult(new RollupCoverage(
            new Dictionary<string, DateTime>(StringComparer.Ordinal), new Dictionary<string, DateTime>(StringComparer.Ordinal),
            RollupAvailability.None, new Dictionary<string, DateTime>(StringComparer.Ordinal)));

    /// <summary>A TimescaleDB store's coverage: the interval and io hourlies holding buckets from <paramref name="floor"/> to below <paramref name="ceiling"/>.</summary>
    private static Func<NpgsqlDataSource, CancellationToken, ValueTask<RollupCoverage>> Measured(DateTime floor, DateTime ceiling)
    {
        string[] views =
        [
            TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView,
            TimescaleSupport.ProcedureStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView,
            TimescaleSupport.QueryStatsDbIntervalHourlyView,
        ];
        var coverage = new RollupCoverage(
            views.ToDictionary(v => v, _ => DarlingMcpTestData.Naive(floor), StringComparer.Ordinal),
            new Dictionary<string, DateTime>(StringComparer.Ordinal),
            RollupAvailability.All,
            views.ToDictionary(v => v, _ => DarlingMcpTestData.Naive(ceiling), StringComparer.Ordinal));
        return (_, _) => ValueTask.FromResult(coverage);
    }

    /// <summary>The io hourly, built from the raw rows as a table, so a store without TimescaleDB holds the relation the read names.</summary>
    private static string MaterializedIoHourly() =>
        TimescaleSupport.CreateQueryStatsIoHourlySql
            .Replace("CREATE MATERIALIZED VIEW IF NOT EXISTS", "CREATE TABLE", StringComparison.Ordinal)
            .Replace("WITH (timescaledb.continuous) AS", "AS", StringComparison.Ordinal)
            .Replace("WITH NO DATA", "", StringComparison.Ordinal)
            .Replace("time_bucket('1 hour', collection_time)", "date_trunc('hour', collection_time)", StringComparison.Ordinal);

    private static Task<PerfCastTenantRead> ReadAsync(
        NpgsqlDataSource postgres, CancellationToken ct, Func<NpgsqlDataSource, CancellationToken, ValueTask<RollupCoverage>>? coverage = null,
        DateTime? asOf = null, TimeSpan? lookback = null) =>
        DarlingPerfCastTenantReader.ReadAsync(postgres, ServerId, lookback ?? Lookback, asOf ?? AsOf, Deadline, coverage ?? Unmeasured, ct);

    private static IReadOnlyList<double?> CpuOf(PerfCastTenantRead read, string database) =>
        read.DatabaseCpu.Single(d => d.DatabaseName == database).QueryStatsCpuMs;

    [Fact]
    public async Task Raw_only_reads_each_database_per_hour_with_nulls_where_no_row_counts_and_names_the_baseline_rows()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await StatementAsync(c, ct, "db_a", Day.AddHours(1).AddMinutes(10), 3_000_000);
            await StatementAsync(c, ct, "db_a", Day.AddHours(1).AddMinutes(40), 1_000_000, hash: "0x02");
            /* A baseline row: no interval, so its delta is not an interval's work. */
            await StatementAsync(c, ct, "db_a", Day.AddHours(1).AddMinutes(50), 9_000_000, intervalSeconds: 0);
            await StatementAsync(c, ct, "db_b", Day.AddHours(3).AddMinutes(20), 2_000_000);
        }, async (postgres, _, ct) =>
        {
            var read = await ReadAsync(postgres, ct);
            Assert.Equal(Enumerable.Range(0, 6).Select(h => DateTime.SpecifyKind(Day.AddHours(h), DateTimeKind.Utc)), read.HoursUtc);
            Assert.Equal(new double?[] { null, 4000, null, null, null, null }, CpuOf(read, "db_a"));
            Assert.Equal(new double?[] { null, null, null, 2000, null, null }, CpuOf(read, "db_b"));
            Assert.Equal("query_stats", read.CpuSource);
            Assert.Equal(1, read.Collector.BaselineRows);
            Assert.Equal(6, read.Collector.RawHours);
            Assert.Equal(0, read.Collector.RollupHours);
            Assert.Empty(read.Collector.LegacyHourlyHoursUtc);
        });
    }

    [Fact]
    public async Task A_statement_inside_a_procedure_is_counted_once()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await StatementAsync(c, ct, "db_a", Day.AddHours(2).AddMinutes(5), 4_000_000);
            /* The procedure stats count the same statement's work again. */
            await ProcedureAsync(c, ct, "db_a", Day.AddHours(2).AddMinutes(5), 4_000_000);
            await ProcedureAsync(c, ct, "db_p", Day.AddHours(2).AddMinutes(5), 7_000_000);
        }, async (postgres, _, ct) =>
        {
            var read = await ReadAsync(postgres, ct);
            Assert.Equal(new double?[] { null, null, 4000, null, null, null }, CpuOf(read, "db_a"));
            Assert.DoesNotContain(read.DatabaseCpu, d => d.DatabaseName == "db_p");
        });
    }

    [Fact]
    public async Task A_negative_delta_is_not_collected_for_its_row()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await StatementAsync(c, ct, "db_a", Day.AddHours(2).AddMinutes(10), -500_000);
            await StatementAsync(c, ct, "db_a", Day.AddHours(2).AddMinutes(20), 700_000, hash: "0x02");
            /* db_c's only row is negative, so its hour has no counted row. */
            await StatementAsync(c, ct, "db_c", Day.AddHours(4).AddMinutes(10), -100_000);
        }, async (postgres, _, ct) =>
        {
            var read = await ReadAsync(postgres, ct);
            Assert.Equal(new double?[] { null, null, 700, null, null, null }, CpuOf(read, "db_a"));
            Assert.All(CpuOf(read, "db_c"), v => Assert.Null(v));
            Assert.Equal(2, read.Collector.NegativeDeltaRows);
        });
    }

    [Fact]
    public async Task The_window_is_as_of_minus_lookback_exclusive_to_as_of_inclusive()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            /* At the window start (exclusive), a second inside it over a 1 s interval (wholly inside), at as_of (inclusive) and a second
               after it. */
            await StatementAsync(c, ct, "db_a", Day.AddMinutes(30), 1_000_000);
            await StatementAsync(c, ct, "db_a", Day.AddMinutes(30).AddSeconds(1), 2_000_000, intervalSeconds: 1, hash: "0x02");
            await StatementAsync(c, ct, "db_a", Day.AddHours(5).AddMinutes(30), 3_000_000, hash: "0x03");
            await StatementAsync(c, ct, "db_a", Day.AddHours(5).AddMinutes(30).AddSeconds(1), 5_000_000, hash: "0x04");
        }, async (postgres, _, ct) =>
        {
            var read = await ReadAsync(postgres, ct);
            Assert.Equal(new double?[] { 2000, null, null, null, null, 3000 }, CpuOf(read, "db_a"));
        });
    }

    /* #10899: an edge hour counts only the part of each row's interval inside the window and inside that hour, the ceilings' rule. */

    [Fact]
    public async Task The_first_hour_counts_only_the_part_of_a_row_s_interval_after_the_window_start()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            /* The window starts at 00:30. Collected at 00:35 over 900 s, so its interval is (00:20, 00:35]: 5 of its 15 minutes are inside. */
            await StatementAsync(c, ct, "db_a", Day.AddMinutes(35), 9_000_000, intervalSeconds: 900);
            /* Wholly inside the first hour: counts whole. */
            await StatementAsync(c, ct, "db_b", Day.AddMinutes(50), 3_000_000, intervalSeconds: 300);
        }, async (postgres, _, ct) =>
        {
            var read = await ReadAsync(postgres, ct);
            Assert.Equal(3000, CpuOf(read, "db_a")[0]!.Value, 6);
            Assert.Equal(3000, CpuOf(read, "db_b")[0]!.Value, 6);
        });
    }

    [Fact]
    public async Task The_last_hour_counts_only_the_part_of_a_long_delta_after_a_missed_poll_inside_that_hour()
    {
        /* as_of 05:40, so the last hour is the 40 minutes [05:00, 05:40). One CPU busy for the 59 minutes (04:41, 05:40] after a missed
           poll: 40 of its 59 minutes are inside the last hour, 2,400 s of its 3,540 s. Counted whole the hour read 59 minutes of CPU in 40. */
        var asOf = new DateTime(2026, 11, 30, 5, 40, 0, DateTimeKind.Utc);
        await WithStoreAsync(async (c, ct) =>
        {
            await StatementAsync(c, ct, "db_a", Day.AddHours(5).AddMinutes(40), 3_540_000_000, intervalSeconds: 3540);
            /* A whole hour's row whose interval reaches into the hour before counts whole, as it is not an edge hour. */
            await StatementAsync(c, ct, "db_a", Day.AddHours(3).AddMinutes(10), 3_000_000_000, intervalSeconds: 3000, hash: "0x02");
        }, async (postgres, _, ct) =>
        {
            var read = await ReadAsync(postgres, ct, asOf: asOf);
            var cpu = CpuOf(read, "db_a");
            Assert.Equal(2_400_000, cpu[5]!.Value, 6);
            Assert.Equal(3_000_000, cpu[3]!.Value, 6);
            /* The gap facts still name both hours with an interval over half an hour. */
            Assert.Equal(new[] { Day.AddHours(3), Day.AddHours(5) }.Select(h => DateTime.SpecifyKind(h, DateTimeKind.Utc)), read.Collector.GapHoursUtc);
        });
    }

    [Fact]
    public async Task A_window_of_whole_hours_counts_every_row_whole()
    {
        /* as_of 05:00 and a 5 hour lookback: the window (00:00, 05:00] has no edge inside an hour. The last hour holds only the row stamped
           at as_of, which counts whole. */
        var asOf = new DateTime(2026, 11, 30, 5, 0, 0, DateTimeKind.Utc);
        await WithStoreAsync(async (c, ct) =>
        {
            await StatementAsync(c, ct, "db_a", Day.AddHours(1).AddMinutes(10), 3_000_000);
            await StatementAsync(c, ct, "db_a", Day.AddHours(3).AddMinutes(10), 5_000_000, intervalSeconds: 3000, hash: "0x02");
            await StatementAsync(c, ct, "db_a", Day.AddHours(5), 1_000_000, hash: "0x03");
        }, async (postgres, _, ct) =>
        {
            var read = await ReadAsync(postgres, ct, asOf: asOf);
            Assert.Equal(new double?[] { null, 3000, null, 5000, null, 1000 }, CpuOf(read, "db_a"));
        });
    }

    /// <summary>The rows of one consumer kind over the class's window (00:30, 05:30], read raw.</summary>
    private static Task<IReadOnlyList<PerfCastHourOfWeekConsumer>> ConsumersAsync(NpgsqlDataSource postgres, string kind, CancellationToken ct)
    {
        var read = PerfCastConsumerReader.ReadsOver(Unmeasured).Single(r => r.Kinds.Contains(kind));
        var end = DateTime.SpecifyKind(AsOf, DateTimeKind.Unspecified);
        return read.Read(postgres, ServerId, end - Lookback, end, 30, ct);
    }

    private static PerfCastHourOfWeekConsumer At(IReadOnlyList<PerfCastHourOfWeekConsumer> rows, int hour, string name) =>
        rows.Single(r => r.HourOfWeek == PerfCastConsumerReader.HourOfWeek(Day.AddHours(hour)) && r.Name == name);

    [Theory]
    [InlineData("query", "0x01")]
    [InlineData("procedure", "db_a.dbo.p_one")]
    [InlineData("database_cpu", "db_a")]
    public async Task The_consumer_read_counts_only_the_part_of_a_row_s_interval_after_the_window_start(string kind, string name)
    {
        await WithStoreAsync(async (c, ct) =>
        {
            /* The window starts at 00:30. The rows collected at 00:35 over 900 s have 5 of their 15 minutes inside, the rows at 00:50 over
               300 s are wholly inside. Each kind's 00:35 row is a third of 9,000 ms beside a whole 3,000 ms row, so a share of 0.5. */
            await StatementAsync(c, ct, "db_a", Day.AddMinutes(35), 9_000_000, intervalSeconds: 900);
            await StatementAsync(c, ct, "db_b", Day.AddMinutes(50), 3_000_000, intervalSeconds: 300, hash: "0x02");
            await ProcedureAsync(c, ct, "db_a", Day.AddMinutes(35), 9_000_000, intervalSeconds: 900, name: "p_one");
            await ProcedureAsync(c, ct, "db_a", Day.AddMinutes(50), 3_000_000, intervalSeconds: 300, name: "p_two");
        }, async (postgres, _, ct) =>
        {
            var first = At(await ConsumersAsync(postgres, kind, ct), 0, name);
            Assert.Equal(3000, first.Value, 6);
            Assert.Equal(0.5, first.Share!.Value, 6);
        });
    }

    /* #10912: the consumer read of the rollup alone (coverage not measured, the rollup present) bounds its buckets as the tenant read does. */

    /// <summary>The hourly rollup <paramref name="createSql"/> builds, as a table holding the same select's rows, so a store without
    /// TimescaleDB holds the relation the consumer read probes for.</summary>
    private static string MaterializedHourly(string createSql) =>
        createSql
            .Replace("CREATE MATERIALIZED VIEW IF NOT EXISTS", "CREATE TABLE", StringComparison.Ordinal)
            .Replace("WITH (timescaledb.continuous) AS", "AS", StringComparison.Ordinal)
            .Replace("WITH NO DATA", "", StringComparison.Ordinal)
            .Replace("time_bucket('1 hour', collection_time)", "date_trunc('hour', collection_time)", StringComparison.Ordinal);

    /// <summary>A statement row and a procedure row in db_a at each of <paramref name="cpu"/>'s times, with its CPU in microseconds.</summary>
    private static async Task ConsumerRowsAsync(NpgsqlConnection c, CancellationToken ct, params (DateTime At, long WorkerUs)[] cpu)
    {
        foreach (var (at, workerUs) in cpu)
        {
            await StatementAsync(c, ct, "db_a", at, workerUs);
            await ProcedureAsync(c, ct, "db_a", at, workerUs);
        }
    }

    /// <summary>Builds the three rollups the consumer kinds read from the raw rows, deletes the raw rows, so only a read of a rollup answers,
    /// and reads <paramref name="kind"/> over (<paramref name="asOf"/> minus 5 hours, <paramref name="asOf"/>] with the coverage not measured.</summary>
    private static async Task<IReadOnlyList<PerfCastHourOfWeekConsumer>> RollupAloneConsumersAsync(
        NpgsqlDataSource postgres, string connectionString, string kind, DateTime asOf, CancellationToken ct)
    {
        await using (var owner = new NpgsqlConnection(connectionString))
        {
            await owner.OpenAsync(ct);
            await DarlingMcpTestData.ExecAsync(owner, ct, MaterializedHourly(TimescaleSupport.CreateQueryStatsIoHourlySql));
            await DarlingMcpTestData.ExecAsync(owner, ct, MaterializedHourly(TimescaleSupport.CreateProcedureStatsIoHourlySql));
            await DarlingMcpTestData.ExecAsync(owner, ct, MaterializedHourly(TimescaleSupport.CreateQueryStatsDbIntervalHourlySql));
            await DarlingMcpTestData.ExecAsync(owner, ct, "DELETE FROM collect.query_stats");
            await DarlingMcpTestData.ExecAsync(owner, ct, "DELETE FROM collect.procedure_stats");
        }

        var read = PerfCastConsumerReader.ReadsOver(Unmeasured).Single(r => r.Kinds.Contains(kind));
        var end = DateTime.SpecifyKind(asOf, DateTimeKind.Unspecified);
        return await read.Read(postgres, ServerId, end - TimeSpan.FromHours(5), end, 30, ct);
    }

    /// <summary>The name each kind gives db_a's seeded CPU.</summary>
    private static string ConsumerName(string kind) => kind switch
    {
        "query" => "0x01",
        "procedure" => "db_a.dbo.p_tenant",
        _ => "db_a",
    };

    [Theory]
    [InlineData("query")]
    [InlineData("procedure")]
    [InlineData("database_cpu")]
    public async Task The_consumer_read_of_the_rollup_alone_with_an_as_of_inside_an_hour_never_reads_that_hour_s_bucket(string kind)
    {
        /* as_of 14:30. The 14:00 bucket holds CPU stamped at 14:10 and at 14:45, after as_of, so the read stops at 14:00 and that hour is
           unread, as the tenant read leaves it. 12:00 is a whole hour inside the window and counts whole. */
        var asOf = Day.AddHours(14).AddMinutes(30);
        await WithStoreAsync(
            (c, ct) => ConsumerRowsAsync(c, ct, (Day.AddHours(12).AddMinutes(10), 2_000_000), (Day.AddHours(14).AddMinutes(10), 5_000_000), (Day.AddHours(14).AddMinutes(45), 9_000_000)),
            async (postgres, connectionString, ct) =>
            {
                var rows = await RollupAloneConsumersAsync(postgres, connectionString, kind, asOf, ct);
                Assert.Equal(new[] { PerfCastConsumerReader.HourOfWeek(Day.AddHours(12)) }, rows.Select(r => r.HourOfWeek).Distinct());
                var noon = Assert.Single(rows);
                Assert.Equal(ConsumerName(kind), noon.Name);
                Assert.Equal(2000, noon.Value, 6);
            });
    }

    [Theory]
    [InlineData("query")]
    [InlineData("procedure")]
    [InlineData("database_cpu")]
    public async Task The_consumer_read_of_the_rollup_alone_with_an_on_the_hour_as_of_counts_the_bucket_before_it_whole(string kind)
    {
        /* as_of 14:00. The 13:00 bucket ends at as_of and counts whole, both of its rows. The 14:00 bucket holds only CPU after as_of and is
           not read. */
        var asOf = Day.AddHours(14);
        await WithStoreAsync(
            (c, ct) => ConsumerRowsAsync(c, ct, (Day.AddHours(13).AddMinutes(10), 3_000_000), (Day.AddHours(13).AddMinutes(50), 1_000_000), (Day.AddHours(14).AddMinutes(20), 7_000_000)),
            async (postgres, connectionString, ct) =>
            {
                var rows = await RollupAloneConsumersAsync(postgres, connectionString, kind, asOf, ct);
                var last = Assert.Single(rows);
                Assert.Equal(PerfCastConsumerReader.HourOfWeek(Day.AddHours(13)), last.HourOfWeek);
                Assert.Equal(ConsumerName(kind), last.Name);
                Assert.Equal(4000, last.Value, 6);
            });
    }

    /* #10910: database_io and wait count each raw row by the CPU kinds' rule. The window is (00:30, 05:30]: the first hour counts from
       00:30, the last hour is the 30 minutes [05:00, 05:30), and hour 02:00 is whole. */

    [Fact]
    public async Task The_database_io_read_counts_only_the_part_of_a_row_s_interval_inside_an_edge_hour_and_a_whole_hour_whole()
    {
        const long Mb = 1_048_576;
        await WithStoreAsync(async (c, ct) =>
        {
            /* First hour: db_a's 9 MB over (00:20, 00:35] has a third inside, db_b's 3 MB over (00:45, 00:50] is wholly inside. */
            await FileIoAsync(c, ct, "db_a", Day.AddMinutes(35), 9 * Mb, 900);
            await FileIoAsync(c, ct, "db_b", Day.AddMinutes(50), 3 * Mb, 300);
            /* A whole hour's row whose interval (01:50, 02:05] reaches into the hour before counts whole. */
            await FileIoAsync(c, ct, "db_a", Day.AddHours(2).AddMinutes(5), 6 * Mb, 900);
            /* Last hour: 8 MB over (04:30, 05:30], half of it inside [05:00, 05:30). */
            await FileIoAsync(c, ct, "db_a", Day.AddHours(5).AddMinutes(30), 8 * Mb, 3600);
        }, async (postgres, _, ct) =>
        {
            var rows = await ConsumersAsync(postgres, "database_io", ct);
            Assert.Equal(3, At(rows, 0, "db_a").Value, 6);
            Assert.Equal(0.5, At(rows, 0, "db_a").Share!.Value, 6);
            Assert.Equal(3, At(rows, 0, "db_b").Value, 6);
            Assert.Equal(6, At(rows, 2, "db_a").Value, 6);
            Assert.Equal(4, At(rows, 5, "db_a").Value, 6);
        });
    }

    [Fact]
    public async Task The_wait_read_counts_only_the_part_of_a_row_s_interval_inside_an_edge_hour_and_a_whole_hour_whole()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            /* The same shapes as the database_io case, in wait ms. */
            await WaitAsync(c, ct, "SOS_SCHEDULER_YIELD", Day.AddMinutes(35), 9000, 900);
            await WaitAsync(c, ct, "CXPACKET", Day.AddMinutes(50), 3000, 300);
            await WaitAsync(c, ct, "SOS_SCHEDULER_YIELD", Day.AddHours(2).AddMinutes(5), 6000, 900);
            await WaitAsync(c, ct, "SOS_SCHEDULER_YIELD", Day.AddHours(5).AddMinutes(30), 8000, 3600);
        }, async (postgres, _, ct) =>
        {
            var rows = await ConsumersAsync(postgres, "wait", ct);
            Assert.Equal(3000, At(rows, 0, "SOS_SCHEDULER_YIELD").Value, 6);
            Assert.Equal(0.5, At(rows, 0, "SOS_SCHEDULER_YIELD").Share!.Value, 6);
            Assert.Equal(3000, At(rows, 0, "CXPACKET").Value, 6);
            Assert.Equal(6000, At(rows, 2, "SOS_SCHEDULER_YIELD").Value, 6);
            Assert.Equal(4000, At(rows, 5, "SOS_SCHEDULER_YIELD").Value, 6);
        });
    }

    [Fact]
    public async Task The_wait_read_leaves_out_a_row_with_a_zero_sample_interval_and_counts_a_row_with_no_interval_whole()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            /* Hour 02:00 is whole. SOS_SCHEDULER_YIELD's 5,000 ms row has a zero sample interval and adds nothing, as the database_io read
               leaves such a row out. CXPACKET's 2,000 ms row has no interval, as a row collected before V127, and counts whole. */
            await WaitAsync(c, ct, "SOS_SCHEDULER_YIELD", Day.AddHours(2).AddMinutes(10), 6000, 900);
            await WaitAsync(c, ct, "SOS_SCHEDULER_YIELD", Day.AddHours(2).AddMinutes(20), 5000, 0);
            await WaitAsync(c, ct, "CXPACKET", Day.AddHours(2).AddMinutes(30), 2000, null);
        }, async (postgres, _, ct) =>
        {
            var rows = await ConsumersAsync(postgres, "wait", ct);
            Assert.Equal(6000, At(rows, 2, "SOS_SCHEDULER_YIELD").Value, 6);
            Assert.Equal(0.75, At(rows, 2, "SOS_SCHEDULER_YIELD").Share!.Value, 6);
            Assert.Equal(2000, At(rows, 2, "CXPACKET").Value, 6);
        });
    }

    [Fact]
    public async Task No_rows_gives_nulls_for_every_hour_and_a_database_with_cpu_and_no_size_has_no_size()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await StatementAsync(c, ct, "db_cpu", Day.AddHours(1).AddMinutes(10), 1_000_000);
            /* db_size: one data file, a sample a day for 20 days up to the as-of day, used growing 10 MB a day to 1000 MB. */
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_name, file_type_desc, used_size_mb, total_size_mb, max_size_mb, volume_mount_point, volume_free_mb, auto_growth_mb)
SELECT 5000 + g, $1::timestamp - g * interval '1 day', $2, $3, 'db_size', 1, 'db_size_data', 'ROWS', 1000 - 10 * g, 2000, -1, 'D:\', 50000, 64
FROM generate_series(0, 19) AS g",
                DarlingMcpTestData.Naive(Day.AddHours(5)), ServerId, Server);
        }, async (postgres, _, ct) =>
        {
            var read = await ReadAsync(postgres, ct);
            Assert.Equal(6, CpuOf(read, "db_size").Count);
            Assert.All(CpuOf(read, "db_size"), v => Assert.Null(v));
            var noSize = read.DatabaseSizes.Single(s => s.DatabaseName == "db_cpu");
            Assert.Null(noSize.DataUsedBytes);
            Assert.Null(noSize.DataGrowthBytesPerDay);
            Assert.Equal(0, noSize.DataFiles);
            var sized = read.DatabaseSizes.Single(s => s.DatabaseName == "db_size");
            Assert.Equal(1000.0 * 1048576.0, sized.DataUsedBytes);
            Assert.NotNull(sized.DataGrowthBytesPerDay);
            Assert.Equal(10.0 * 1048576.0, sized.DataGrowthBytesPerDay!.Value, 1.0);
        });
    }

    [Fact]
    public async Task A_database_s_size_includes_its_log_s_allocated_size_from_the_store()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            /* db_log: a data file sampled a day for 20 days up to the as-of day at 1000 MB allocated, and a log with one row at
               the same 05:00, inside the recent window, at 200 MB allocated. */
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_name, file_type_desc, used_size_mb, total_size_mb, max_size_mb, volume_mount_point, volume_free_mb, auto_growth_mb)
SELECT 7000 + g, $1::timestamp - g * interval '1 day', $2, $3, 'db_log', 1, 'db_log_data', 'ROWS', 100, 1000, -1, 'D:\', 50000, 64
FROM generate_series(0, 19) AS g",
                DarlingMcpTestData.Naive(Day.AddHours(5)), ServerId, Server);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_name, file_type_desc, used_size_mb, total_size_mb, max_size_mb, volume_mount_point, volume_free_mb, auto_growth_mb)
VALUES (7100, $1, $2, $3, 'db_log', 2, 'db_log_log', 'LOG', 20, 200, -1, 'L:\', 50000, 64)",
                DarlingMcpTestData.Naive(Day.AddHours(5)), ServerId, Server);
        }, async (postgres, _, ct) =>
        {
            var size = (await ReadAsync(postgres, ct)).DatabaseSizes.Single(s => s.DatabaseName == "db_log");
            Assert.Equal(1, size.LogFiles);
            Assert.Equal(1200.0 * 1048576.0, size.SizeBytes!.Value, 3);
            Assert.Equal(100.0 * 1048576.0, size.DataUsedBytes);
            Assert.Equal(1, size.DataFiles);
        });
    }

    [Fact]
    public async Task The_rollup_alone_answers_what_the_raw_rows_did()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await StatementAsync(c, ct, "db_a", Day.AddHours(1).AddMinutes(10), 3_000_000);
            await StatementAsync(c, ct, "db_b", Day.AddHours(3).AddMinutes(20), 2_000_000);
        }, async (postgres, connectionString, ct) =>
        {
            /* A whole-hour window, so the rollup's [start, end) buckets hold every hour the raw rows do. */
            var asOf = DateTime.SpecifyKind(Day.AddHours(6), DateTimeKind.Utc);
            var raw = await ReadAsync(postgres, ct, asOf: asOf, lookback: TimeSpan.FromHours(6));
            await using (var owner = new NpgsqlConnection(connectionString))
            {
                await owner.OpenAsync(ct);
                await DarlingMcpTestData.ExecAsync(owner, ct, MaterializedIoHourly());
                await DarlingMcpTestData.ExecAsync(owner, ct, "DELETE FROM collect.query_stats");
            }

            var rollup = await ReadAsync(postgres, ct, asOf: asOf, lookback: TimeSpan.FromHours(6));
            Assert.Equal(TimescaleSupport.QueryStatsIoHourlyView, rollup.CpuSource);
            Assert.Equal(new double?[] { null, 3000, null, null, null, null, null }, CpuOf(rollup, "db_a"));
            Assert.Equal(CpuOf(raw, "db_a"), CpuOf(rollup, "db_a"));
            Assert.Equal(CpuOf(raw, "db_b"), CpuOf(rollup, "db_b"));
            /* The as_of hour 06:00 holds only rows stamped exactly at as_of, and the rollup's [start, end) buckets stop below it, so the
               rollup serves 6 of the window's 7 hours and raw none. */
            Assert.Equal(6, rollup.Collector.RollupHours);
            Assert.Equal(0, rollup.Collector.RawHours);
        });
    }

    [Fact]
    public async Task The_rollup_alone_with_an_as_of_inside_an_hour_never_reads_that_hour_s_bucket()
    {
        // #10787: as_of 05:30, and CPU stamped at 05:45. The 05:00 bucket holds it, so the rollup alone stops at 05:00.
        await WithStoreAsync(async (c, ct) =>
        {
            await StatementAsync(c, ct, "db_a", Day.AddHours(3).AddMinutes(20), 2_000_000);
            await StatementAsync(c, ct, "db_a", Day.AddHours(5).AddMinutes(45), 9_000_000);
        }, async (postgres, connectionString, ct) =>
        {
            await using (var owner = new NpgsqlConnection(connectionString))
            {
                await owner.OpenAsync(ct);
                await DarlingMcpTestData.ExecAsync(owner, ct, MaterializedIoHourly());
                await DarlingMcpTestData.ExecAsync(owner, ct, "DELETE FROM collect.query_stats");
            }

            var rollup = await ReadAsync(postgres, ct);
            Assert.Equal(TimescaleSupport.QueryStatsIoHourlyView, rollup.CpuSource);
            Assert.Equal(new double?[] { null, null, null, 2000, null, null }, CpuOf(rollup, "db_a"));
            /* The window (00:30, 05:30] touches 00:00 to 05:00. The 00:00 bucket starts before the window and the 05:00 bucket ends after
               as_of, so the rollup serves 01:00 to 04:00. */
            Assert.Equal(4, rollup.Collector.RollupHours);
            Assert.Equal(0, rollup.Collector.RawHours);
        });
    }

    [Fact]
    public async Task A_stitched_read_takes_each_hour_from_one_tier_and_counts_an_hour_on_the_ceiling_once()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            /* Hour 03:00 is quiet, so each tier serves an hour with no row: 03:00 on the rollup, 00:00 and 05:00 on raw. */
            foreach (var hour in new[] { 1, 2, 4 })
            {
                await StatementAsync(c, ct, "db_a", Day.AddHours(hour).AddMinutes(10), 1_000_000L * hour);
                await StatementAsync(c, ct, "db_a", Day.AddHours(hour).AddMinutes(40), 100_000L * hour, hash: "0x02");
            }
        }, async (postgres, connectionString, ct) =>
        {
            var raw = await ReadAsync(postgres, ct);
            Assert.Equal(new double?[] { null, 1100, 2200, null, 4400, null }, CpuOf(raw, "db_a"));

            /* The rollup holds every hour. Its floor is 02:00 and its ceiling 04:30, so it serves hours 02:00 and 03:00 and leaves 04:00 to
               raw, whose rows sit on both sides of the ceiling. Hour 02:00's raw rows are deleted, so only a read of the rollup there answers. */
            await using (var owner = new NpgsqlConnection(connectionString))
            {
                await owner.OpenAsync(ct);
                await DarlingMcpTestData.ExecAsync(owner, ct, MaterializedIoHourly());
                await DarlingMcpTestData.ExecAsync(owner, ct,
                    "DELETE FROM collect.query_stats WHERE collection_time >= $1 AND collection_time < $2",
                    DarlingMcpTestData.Naive(Day.AddHours(2)), DarlingMcpTestData.Naive(Day.AddHours(3)));
            }

            var stitched = await ReadAsync(postgres, ct, Measured(Day.AddHours(2), Day.AddHours(4).AddMinutes(30)));
            Assert.Equal("query_stats+" + TimescaleSupport.QueryStatsIoHourlyView, stitched.CpuSource);
            Assert.Equal(CpuOf(raw, "db_a"), CpuOf(stitched, "db_a"));
            /* The plan's counts: the rollup serves 02:00 and 03:00, raw the other four of the window's six hours, quiet hours included. */
            Assert.Equal(2, stitched.Collector.RollupHours);
            Assert.Equal(4, stitched.Collector.RawHours);
            Assert.Empty(stitched.Collector.LegacyHourlyHoursUtc);
        });
    }

    /// <summary>#11016: a rollup hour with no raw rows reads the same at an as_of on the hour and at one tick (100 ns) past it. PostgreSQL
    /// keeps microseconds, so a start one tick past 01:00 is 01:00 to the SQL, and the plan cuts it the same way: over (01:00, 06:00] the
    /// rollup serves 01:00 to 05:00 at both as_ofs. db_a's 1 s at 01:10 and 2 s at 03:20 are in the rollup alone, the raw rows deleted, so
    /// hour 01 reads 1000 ms only from the rollup.</summary>
    [Fact]
    public async Task A_rollup_hour_with_no_raw_rows_reads_the_same_at_an_as_of_on_the_hour_and_one_tick_past_it()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await StatementAsync(c, ct, "db_a", Day.AddHours(1).AddMinutes(10), 1_000_000);
            await StatementAsync(c, ct, "db_a", Day.AddHours(3).AddMinutes(20), 2_000_000);
        }, async (postgres, connectionString, ct) =>
        {
            await using (var owner = new NpgsqlConnection(connectionString))
            {
                await owner.OpenAsync(ct);
                await DarlingMcpTestData.ExecAsync(owner, ct, MaterializedIoHourly());
                await DarlingMcpTestData.ExecAsync(owner, ct, "DELETE FROM collect.query_stats");
            }

            var asOf = DateTime.SpecifyKind(Day.AddHours(6), DateTimeKind.Utc);
            var coverage = Measured(Day, Day.AddHours(6));
            var onHour = await ReadAsync(postgres, ct, coverage, asOf, TimeSpan.FromHours(5));
            var past = await ReadAsync(postgres, ct, coverage, asOf.AddTicks(1), TimeSpan.FromHours(5));
            Assert.Equal(new double?[] { 1000, null, 2000, null, null, null }, CpuOf(onHour, "db_a"));
            Assert.Equal(CpuOf(onHour, "db_a"), CpuOf(past, "db_a"));
            Assert.Equal(5, onHour.Collector.RollupHours);
            Assert.Equal(onHour.Collector.RollupHours, past.Collector.RollupHours);
            Assert.Equal(onHour.Collector.RawHours, past.Collector.RawHours);
        });
    }

    /// <summary>#11026: with the coverage not measured the io hourly alone answers, and a start one tick past 01:00 is 01:00 to the SQL, so
    /// it reads the 01:00 bucket. The served count takes the same cut start: over (01:00, 06:00] the rollup serves 01:00 to 05:00 at an
    /// as_of on the hour and one tick past it, 5 hours both times.</summary>
    [Fact]
    public async Task An_unmeasured_rollup_read_counts_the_first_bucket_it_reads_at_a_start_one_tick_past_the_hour()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await StatementAsync(c, ct, "db_a", Day.AddHours(1).AddMinutes(10), 1_000_000);
            await StatementAsync(c, ct, "db_a", Day.AddHours(3).AddMinutes(20), 2_000_000);
        }, async (postgres, connectionString, ct) =>
        {
            await using (var owner = new NpgsqlConnection(connectionString))
            {
                await owner.OpenAsync(ct);
                await DarlingMcpTestData.ExecAsync(owner, ct, MaterializedIoHourly());
                await DarlingMcpTestData.ExecAsync(owner, ct, "DELETE FROM collect.query_stats");
            }

            var asOf = DateTime.SpecifyKind(Day.AddHours(6), DateTimeKind.Utc);
            var onHour = await ReadAsync(postgres, ct, Unmeasured, asOf, TimeSpan.FromHours(5));
            var past = await ReadAsync(postgres, ct, Unmeasured, asOf.AddTicks(1), TimeSpan.FromHours(5));
            Assert.Equal(TimescaleSupport.QueryStatsIoHourlyView, past.CpuSource);
            Assert.Equal(new double?[] { 1000, null, 2000, null, null, null }, CpuOf(past, "db_a"));
            Assert.Equal(CpuOf(onHour, "db_a"), CpuOf(past, "db_a"));
            Assert.Equal(5, onHour.Collector.RollupHours);
            Assert.Equal(5, past.Collector.RollupHours);
            Assert.Equal(0, past.Collector.RawHours);
        });
    }

    /// <summary>A store whose rollup is the legacy hourly alone (no interval or io hourly): its floor and ceiling as given.</summary>
    private static Func<NpgsqlDataSource, CancellationToken, ValueTask<RollupCoverage>> LegacyOnly(DateTime floor, DateTime ceiling)
    {
        var coverage = new RollupCoverage(
            new Dictionary<string, DateTime>(StringComparer.Ordinal) { [TimescaleSupport.QueryStatsHourlyView] = DarlingMcpTestData.Naive(floor) },
            new Dictionary<string, DateTime>(StringComparer.Ordinal),
            RollupAvailability.WithoutIntervalHourlies,
            new Dictionary<string, DateTime>(StringComparer.Ordinal) { [TimescaleSupport.QueryStatsHourlyView] = DarlingMcpTestData.Naive(ceiling) });
        return (_, _) => ValueTask.FromResult(coverage);
    }

    /// <summary>The legacy hourly, built from the raw rows as a table, so a store without TimescaleDB holds the relation the read names.</summary>
    private static string MaterializedLegacyHourly() =>
        TimescaleSupport.CreateQueryStatsHourlySql
            .Replace("CREATE MATERIALIZED VIEW IF NOT EXISTS", "CREATE TABLE", StringComparison.Ordinal)
            .Replace("WITH (timescaledb.continuous) AS", "AS", StringComparison.Ordinal)
            .Replace("WITH NO DATA", "", StringComparison.Ordinal)
            .Replace("time_bucket('1 hour', collection_time)", "date_trunc('hour', collection_time)", StringComparison.Ordinal);

    [Fact]
    public async Task A_read_of_the_legacy_hourly_names_it_and_the_hours_that_may_hold_baseline_rows()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await StatementAsync(c, ct, "db_a", Day.AddHours(2).AddMinutes(10), 2_000_000);
            /* A baseline row the legacy hourly sums, since it has no sample interval filter. */
            await StatementAsync(c, ct, "db_a", Day.AddHours(2).AddMinutes(20), 5_000_000, intervalSeconds: 0);
            await StatementAsync(c, ct, "db_a", Day.AddHours(4).AddMinutes(10), 1_000_000);
        }, async (postgres, connectionString, ct) =>
        {
            await using (var owner = new NpgsqlConnection(connectionString))
            {
                await owner.OpenAsync(ct);
                await DarlingMcpTestData.ExecAsync(owner, ct, MaterializedLegacyHourly());
            }

            /* Floor 02:00, ceiling 04:30: the legacy hourly serves 02:00 and 03:00, raw the other four hours. */
            var read = await ReadAsync(postgres, ct, LegacyOnly(Day.AddHours(2), Day.AddHours(4).AddMinutes(30)));
            Assert.Equal("query_stats+" + TimescaleSupport.QueryStatsHourlyView, read.CpuSource);
            Assert.Equal(new double?[] { null, null, 7000, null, 1000, null }, CpuOf(read, "db_a"));
            Assert.Equal(2, read.Collector.RollupHours);
            Assert.Equal(4, read.Collector.RawHours);
            Assert.Equal(
                new[] { DateTime.SpecifyKind(Day.AddHours(2), DateTimeKind.Utc), DateTime.SpecifyKind(Day.AddHours(3), DateTimeKind.Utc) },
                read.Collector.LegacyHourlyHoursUtc);
        });
    }

    [Fact]
    public async Task The_collector_facts_name_the_excluded_databases_and_the_cut_runs_in_the_window()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO config.config_monitored_servers (server_id, name, host, excluded_databases) VALUES ($1, $2, 'h1', ARRAY['scratch_*', 'audit'])", ServerId, Server);
            /* Runs: one cut by 30 rows, one at the candidate cap, one near it, one with no drain count, one stored whole, and one cut run after as_of. */
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, drain_rows_read)
VALUES (1, $1, $2, 'query_stats', $3, 5, 'SUCCESS', 70, 100),
       (2, $1, $2, 'query_stats', $3 + interval '1 hour', 5, 'SUCCESS', 800, 2000),
       (3, $1, $2, 'query_stats', $3 + interval '2 hours', 5, 'SUCCESS', 50, NULL),
       (4, $1, $2, 'query_stats', $3 + interval '3 hours', 5, 'SUCCESS', 40, 40),
       (5, $1, $2, 'query_stats', $4, 5, 'SUCCESS', 1, 900),
       (6, $1, $2, 'wait_stats', $3, 5, 'SUCCESS', 1, 900),
       (7, $1, $2, 'query_stats', $3 + interval '4 hours', 5, 'SUCCESS', 1999, 1999)",
                ServerId, Server, DarlingMcpTestData.Naive(Day.AddHours(1)), DarlingMcpTestData.Naive(Day.AddHours(6)));
            /* A gap: a row whose interval reaches back past half an hour. */
            await StatementAsync(c, ct, "db_a", Day.AddHours(3).AddMinutes(5), 1_000_000, intervalSeconds: 2400);
            await StatementAsync(c, ct, null, Day.AddHours(3).AddMinutes(5), 500_000, hash: "0x09");
        }, async (postgres, _, ct) =>
        {
            var facts = (await ReadAsync(postgres, ct)).Collector;
            Assert.Equal(new[] { "scratch_*", "audit" }, facts.ExcludedDatabases!.ToArray());
            Assert.Equal(2, facts.RunsCut);
            Assert.Equal(30 + 1200, facts.RowsCut);
            Assert.Equal(2, facts.RunsAtCandidateCap);
            Assert.Equal(1, facts.RunsWithoutDrainCount);
            Assert.Equal(new[] { DateTime.SpecifyKind(Day.AddHours(3), DateTimeKind.Utc) }, facts.GapHoursUtc);
            Assert.Equal(500, facts.UnnamedDatabaseCpuMs);
        });
    }
}
