/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: this class mints its own scratch databases through ScratchPostgres and never touches another test's rows. */

/// <summary>
/// #9993: the hourly store of the Query Heatmap's cells. The oracle is the heatmap statement itself: for every closed hour, every metric, the
/// all-databases set and each database's set, the built cells must equal the cells the statement answers over that hour's raw rows. A build from
/// an hour's sums fails the same oracle. The ledger makes a late row rebuild the hour, the prune follows raw's horizon, and the rung makes both
/// tables on a fresh store and on one upgraded from V324.
/// </summary>
[Collection("timing")]
public sealed class QueryHeatmapHourlyLiveTests
{
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the live #9993 heatmap hourly tests.";
    internal const int ServerId = -999302;
    private const string ServerName = "a9993-hourly";
    private const int RetentionDays = 30;

    private static readonly DateTime H9 = new(2026, 9, 15, 9, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime H10 = H9.AddHours(1);

    /// <summary>The tick's clock: the 9:00 and 10:00 hours are closed, the 11:00 hour closed five minutes ago and is inside the grace.</summary>
    internal static readonly DateTime TickNow = new(2026, 9, 15, 12, 5, 0, DateTimeKind.Unspecified);

    private static readonly HeatmapMetric[] AllMetrics =
    {
        HeatmapMetric.Duration, HeatmapMetric.Cpu, HeatmapMetric.LogicalReads, HeatmapMetric.LogicalWrites, HeatmapMetric.ExecutionCount,
    };

    internal sealed record Cell(DateTime TimeBin, int BucketIndex, long Count, string? Hash, string? Text);

    /// <summary>One <c>query_stats</c> row, <paramref name="Minute"/> from the start of the seeded hour. The four figures are per execution.</summary>
    internal sealed record Row(
        double Minute, string? Database, string? Hash, long? Exec, double? DurationMs, double CpuMs, long Reads, long Writes,
        string? Text = null, byte[]? Digest = null, int? Interval = 60);

    private static byte[] DigestOf(string name) => SHA256.HashData(Encoding.UTF8.GetBytes($"#9993 hourly {name}"));

    private static readonly byte[] DimDigest = DigestOf("dim");
    private const string DimText = "SELECT dim_text FROM t";

    /// <summary>
    /// No two rows share a <c>delta_execution_count</c> within a cell, so no cell has a tie for its most-executed row. The first two rows are the
    /// split an hourly sum blurs: ten runs at 5 ms at :02 and ten at 50 ms at :37 are two cells from raw, one 27.5 ms cell from the hour's sums.
    /// </summary>
    internal static readonly Row[] HourRows =
    {
        new(2, "Alpha", "0xQ1", 10, 5, 5, 50, 0, Text: "SELECT q1"),
        new(37, "Alpha", "0xQ1", 10, 50, 50, 500, 0, Text: "SELECT q1"),

        new(0, "Alpha", "0xONTHEHOUR", 91, 50, 5, 5, 5, Text: "SELECT on_the_hour"),
        new(6, "Alpha", "0xSHARED", 20, 2, 2, 20, 2, Text: "SELECT shared alpha"),
        new(7, "Beta", "0xSHARED", 21, 2, 2, 20, 2, Text: "SELECT shared beta"),
        new(7, "Beta", "0xBETAONLY", 22, 2, 2, 20, 2, Text: "SELECT beta only"),
        new(8, null, "0xNODB", 23, 2, 2, 20, 2, Text: "SELECT no_database"),
        new(8, "Alpha", null, 24, 2, 2, 20, 2, Text: "SELECT null_hash"),
        new(9, "Beta", null, 25, 2, 2, 20, 2),

        new(12, "Alpha", "0xDIM", 30, 0.5, 0.5, 0, 0, Digest: DimDigest),
        new(13, "Alpha", "0xLONG", 31, 0.5, 0.5, 0, 0, Text: "SELECT '" + new string('é', 200) + "'"),
        new(14, "Alpha", "0xORPHAN", 32, 5000, 5000, 5000, 5000, Digest: DigestOf("orphan")),
        new(15, "Alpha", "0xBIG1", 4294967295, 0.5, 0.5, 0, 0, Text: "SELECT big_1"),
        new(15, "Alpha", "0xBIG2", 4294967296, 0.5, 0.5, 0, 0, Text: "SELECT big_2"),

        new(21, "Alpha", "0xZERO", 0, 50, 50, 50, 50, Text: "SELECT zero"),
        new(22, "Alpha", "0xNULLEXEC", null, 50, 50, 50, 50, Text: "SELECT null_exec"),
        new(23, "Alpha", "0xNOELAPSED", 41, null, 2, 5, 5, Text: "SELECT no_elapsed"),
        new(24, "Alpha", "0xRESTART", 5, 50, 50, 50, 50, Text: "SELECT restart", Interval: 0),

        new(55, "Beta", "0xLATE", 77, 1500, 1500, 1500, 1500, Text: "SELECT late_in_hour"),
        new(59.9, "Alpha", "0xLASTSECOND", 78, 50, 50, 50, 50, Text: "SELECT last_second"),
    };

    private static string ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG")!;

    internal static async Task RunAsync(Func<ScratchPostgres, NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task> body)
    {
        var ct = TestContext.Current.CancellationToken;
        Assert.SkipWhen(string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DARLING_TEST_PG")), Skip);
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "SELECT _timescaledb_functions.stop_background_workers()");
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collect.servers SET is_enabled = TRUE WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO query_text_dim (digest, query_text, last_seen) VALUES ($1, $2, $3)", DimDigest, DimText, H9);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(scratch, connection, dataSource, ct);
    }

    internal static async Task SeedHourAsync(NpgsqlConnection connection, DateTime hour, IEnumerable<Row> rows, CancellationToken ct)
    {
        foreach (var row in rows)
        {
            long? Total(double? perExecution, double scale) =>
                row.Exec is long exec && perExecution is double value ? (long)Math.Round(exec * value * scale) : null;

            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash,
     sample_interval_seconds, delta_execution_count, delta_worker_time, delta_elapsed_time,
     delta_logical_reads, delta_logical_writes, query_text, query_text_digest)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8::bigint, $9::bigint, $10::bigint, $11::bigint, $12::bigint, $13, $14::bytea)",
                CollectionIdGenerator.Next(), hour.AddSeconds(Math.Round(row.Minute * 60)), ServerId, ServerName, row.Database, row.Hash, row.Interval,
                row.Exec, Total(row.CpuMs, 1000), Total(row.DurationMs, 1000), Total(row.Reads, 1), Total(row.Writes, 1), row.Text, row.Digest);
        }
    }

    /// <summary>The Viewer's heatmap statement over the rows of one whole hour: its window is (start, end], so one microsecond below each end is [hour, hour + 1h).</summary>
    private static async Task<List<Cell>> RawCellsAsync(NpgsqlConnection connection, HeatmapMetric metric, DateTime hour, string? database, CancellationToken ct)
    {
        var cells = new List<Cell>();
        await using var command = new NpgsqlCommand(ViewerDataService.BuildQueryHeatmapSql(metric), connection);
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hour.AddTicks(-10) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hour.AddHours(1).AddTicks(-10) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = database is null ? DBNull.Value : new[] { database } });
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            cells.Add(new Cell(reader.GetDateTime(0), reader.GetInt32(1), reader.GetInt64(2), reader.IsDBNull(3) ? null : reader.GetString(3), reader.IsDBNull(4) ? null : reader.GetString(4)));
        }

        return cells.OrderBy(c => c.TimeBin).ThenBy(c => c.BucketIndex).ToList();
    }

    private static async Task<List<Cell>> BuiltCellsAsync(NpgsqlConnection connection, HeatmapMetric metric, DateTime hour, string? database, CancellationToken ct)
    {
        var cells = new List<Cell>();
        await using var command = new NpgsqlCommand(@"
SELECT time_bin, bucket_index, query_count, top_query_hash, top_query_text
FROM collect.query_heatmap_hourly
WHERE server_id = $1 AND metric = $2 AND bucket = $3 AND database_name IS NOT DISTINCT FROM $4
ORDER BY time_bin, bucket_index", connection);
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        command.Parameters.Add(new NpgsqlParameter<short> { TypedValue = (short)(int)metric });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hour });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)database ?? DBNull.Value });
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            cells.Add(new Cell(reader.GetDateTime(0), reader.GetInt16(1), reader.GetInt64(2), reader.IsDBNull(3) ? null : reader.GetString(3), reader.IsDBNull(4) ? null : reader.GetString(4)));
        }

        return cells;
    }

    private static async Task AssertBuiltEqualsRawAsync(NpgsqlConnection connection, IEnumerable<DateTime> hours, CancellationToken ct)
    {
        foreach (var hour in hours)
        {
            foreach (var metric in AllMetrics)
            {
                foreach (var database in new string?[] { null, "Alpha", "Beta" })
                {
                    var raw = await RawCellsAsync(connection, metric, hour, database, ct);
                    var built = await BuiltCellsAsync(connection, metric, hour, database, ct);
                    Assert.True(raw.Count > 0 || database is not null, $"{metric} {hour:HH} all-databases answered no cells");
                    Assert.Equal(raw, built);
                }
            }
        }
    }

    internal static async Task<long> CountAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
    }

    /// <summary>Runs <paramref name="afterHour"/> each time a build hands a built hour to the pacer.</summary>
    private sealed class BuiltHourWatcher(Func<Task> afterHour) : IBatchWalPacer
    {
        public Task<long?> ReadWalPositionAsync(NpgsqlConnection connection, CancellationToken cancellationToken) => Task.FromResult<long?>(null);

        public Task AfterBatchAsync(NpgsqlConnection connection, long? before, CancellationToken cancellationToken) => afterHour();
    }

    /// <summary>
    /// #9993: a tick given a build pacer hands it every hour it builds, after that hour has committed, and builds the same cells as an unpaced
    /// tick. The catch-up ticks build under the retention purge's pacer through this seam.
    /// </summary>
    [Fact]
    public Task ATickWithABuildPacer_HandsItEachBuiltHourAfterTheCommit_AndBuildsTheSameCells() => RunAsync(async (scratch, connection, dataSource, ct) =>
    {
        await SeedHourAsync(connection, H9, HourRows, ct);
        await SeedHourAsync(connection, H10, HourRows.Take(3), ct);
        await QueryStatsLedgerSeed.SeedAsync(connection, H9.AddHours(-1), H10.AddHours(3), ct);

        /* The count is read on the test's own connection, so it sees an hour only once the build's transaction has committed. */
        var builtAtEachCharge = new List<long>();
        var watcher = new BuiltHourWatcher(async () =>
            builtAtEachCharge.Add(await CountAsync(connection, "SELECT count(*) FROM collect.query_heatmap_hourly_built", ct)));
        var factoryCalls = 0;
        var result = await QueryHeatmapHourly.RunTickAsync(dataSource, TickNow, RetentionDays, NullLogger.Instance, ct, _ =>
        {
            factoryCalls++;
            return Task.FromResult<IBatchWalPacer?>(watcher);
        });

        Assert.Equal(0, result.Failed);
        Assert.True(result.HoursBuilt >= 2, $"the tick built {result.HoursBuilt} hour(s)");
        Assert.Equal(1, factoryCalls);

        /* One charge for each built hour, and each charge finds more committed hours than the one before it. */
        Assert.Equal(result.HoursBuilt, builtAtEachCharge.Count);
        Assert.True(builtAtEachCharge[0] > 0);
        Assert.All(builtAtEachCharge.Zip(builtAtEachCharge.Skip(1)), pair => Assert.True(pair.Second > pair.First));
        await AssertBuiltEqualsRawAsync(connection, new[] { H9, H10 }, ct);
    });

    /// <summary>
    /// Hands out an increasing WAL position before each batch, keeps the positions it is given back, and runs <paramref name="afterBatch"/> each time
    /// a batch (a prune slice or a built hour) is handed to it.
    /// </summary>
    private sealed class BatchRecorder(Func<Task> afterBatch) : IBatchWalPacer
    {
        private long _reads;

        public List<long?> Returned { get; } = [];

        public Task<long?> ReadWalPositionAsync(NpgsqlConnection connection, CancellationToken cancellationToken) => Task.FromResult<long?>(++_reads);

        public async Task AfterBatchAsync(NpgsqlConnection connection, long? before, CancellationToken cancellationToken)
        {
            Returned.Add(before);
            await afterBatch();
        }
    }

    /// <summary>Seven hours before the horizon's cutoff at <see cref="TickNow"/>: three prune slices of three, three and one hours.</summary>
    private const int OldHours = 7;

    private const int OldCellRowsPerHour = 40;
    private const long OldCellRows = (long)OldHours * OldCellRowsPerHour;
    private static readonly DateTime OldFirst = new(2026, 8, 1, 0, 0, 0, DateTimeKind.Unspecified);

    /// <summary>Cell rows and built rows for <see cref="OldHours"/> consecutive hours from <see cref="OldFirst"/>, as a first backlog leaves them.</summary>
    private static async Task SeedOldHoursAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct,
            """
            INSERT INTO collect.query_heatmap_hourly (server_id, bucket, metric, database_name, time_bin, bucket_index, query_count, top_query_hash, top_query_text)
            SELECT $1, h, (n % 5)::smallint, 'db' || (n / 5), h, 0::smallint, 1, '0xOLD', 'SELECT 1'
            FROM generate_series($2::timestamp, $2::timestamp + make_interval(hours => $4::int - 1), interval '1 hour') AS h, generate_series(0, $3::int - 1) AS n
            """, ServerId, OldFirst, OldCellRowsPerHour, OldHours);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            """
            INSERT INTO collect.query_heatmap_hourly_built (server_id, bucket, built_at, raw_rows, ledger_rows)
            SELECT $1, h, $2::timestamp, 0, 0 FROM generate_series($2::timestamp, $2::timestamp + make_interval(hours => $3::int - 1), interval '1 hour') AS h
            """, ServerId, OldFirst, OldHours);
        Assert.Equal(OldCellRows, await CountAsync(connection, "SELECT count(*) FROM collect.query_heatmap_hourly", ct));
    }

    private const string OldCellRowsSql = "SELECT count(*) FROM collect.query_heatmap_hourly WHERE bucket < '2026-09-01'";
    private const string OldBuiltRowsSql = "SELECT count(*) FROM collect.query_heatmap_hourly_built WHERE bucket < '2026-09-01'";
    private const string NewBuiltRowsSql = "SELECT count(*) FROM collect.query_heatmap_hourly_built WHERE bucket >= '2026-09-01'";

    /// <summary>
    /// #9993: a prune given a pacer factory builds one pacer for all its slices and hands it each slice after that slice has committed. The prune runs
    /// on a connection of its own, so the counts the pacer reads on the test's connection see a slice's rows gone only once its transaction has
    /// committed. Each slice is paced under the WAL position read just before it.
    /// </summary>
    [Fact]
    public Task ThePrune_WithAPacerFactory_BuildsOnePacer_AndHandsItEachSliceAfterTheCommit() => RunAsync(async (scratch, connection, dataSource, ct) =>
    {
        await SeedOldHoursAsync(connection, ct);

        var cellsLeft = new List<long>();
        var builtLeft = new List<long>();
        var pacer = new BatchRecorder(async () =>
        {
            cellsLeft.Add(await CountAsync(connection, OldCellRowsSql, ct));
            builtLeft.Add(await CountAsync(connection, OldBuiltRowsSql, ct));
        });
        var factoryCalls = 0;
        await using var pruneConnection = await dataSource.OpenConnectionAsync(ct);
        var removed = await QueryHeatmapHourly.PruneBeforeAsync(pruneConnection, QueryHeatmapHourly.HorizonCutoff(TickNow, RetentionDays), () => TimeSpan.Zero, ct,
            _ =>
            {
                factoryCalls++;
                return Task.FromResult<IBatchWalPacer?>(pacer);
            });

        Assert.Equal(OldCellRows, removed);
        Assert.Equal(1, factoryCalls);
        Assert.Equal(new long[] { OldCellRows - 3 * OldCellRowsPerHour, OldCellRowsPerHour, 0 }, cellsLeft);
        Assert.Equal(new long[] { 4, 1, 0 }, builtLeft);
        Assert.Equal(new long?[] { 1, 2, 3 }, pacer.Returned);
    });

    /// <summary>
    /// A prune with no slice to remove builds no pacer: the store holds no old hour, or the prune's time bound has passed before its first slice.
    /// </summary>
    [Fact]
    public Task ThePrune_WithAPacerFactory_BuildsNoPacer_WhenNoSliceRuns() => RunAsync(async (scratch, connection, dataSource, ct) =>
    {
        var cutoff = QueryHeatmapHourly.HorizonCutoff(TickNow, RetentionDays);
        var factoryCalls = 0;
        Task<IBatchWalPacer?> Factory(CancellationToken _)
        {
            factoryCalls++;
            return Task.FromResult<IBatchWalPacer?>(new BatchRecorder(() => Task.CompletedTask));
        }

        Assert.Equal(0L, await QueryHeatmapHourly.PruneBeforeAsync(connection, cutoff, () => TimeSpan.Zero, ct, Factory));

        await SeedOldHoursAsync(connection, ct);
        Assert.Equal(0L, await QueryHeatmapHourly.PruneBeforeAsync(connection, cutoff, () => QueryStatsHostHourly.MaxPruneDuration, ct, Factory));

        Assert.Equal(0, factoryCalls);
        Assert.Equal(OldCellRows, await CountAsync(connection, OldCellRowsSql, ct));
    });

    /// <summary>A factory that answers no pacer is asked once, however many slices follow, and the prune runs unpaced.</summary>
    [Fact]
    public Task ThePrune_WithAFactoryThatAnswersNoPacer_AsksOnce_AndRunsUnpaced() => RunAsync(async (scratch, connection, dataSource, ct) =>
    {
        await SeedOldHoursAsync(connection, ct);

        var factoryCalls = 0;
        var removed = await QueryHeatmapHourly.PruneBeforeAsync(connection, QueryHeatmapHourly.HorizonCutoff(TickNow, RetentionDays), () => TimeSpan.Zero, ct,
            _ =>
            {
                factoryCalls++;
                return Task.FromResult<IBatchWalPacer?>(null);
            });

        Assert.Equal(OldCellRows, removed);
        Assert.Equal(1, factoryCalls);
        Assert.Equal(0L, await CountAsync(connection, OldBuiltRowsSql, ct));
    });

    /// <summary>
    /// #9993: a tick given a build pacer hands it each prune slice after the slice commits, and then each built hour after the hour commits, all
    /// to the one pacer the catch-up run's memoized factory returns. The tick removes the old cells and builds the same cells as an unpaced tick.
    /// </summary>
    [Fact]
    public Task ATickWithABuildPacer_HandsItEachPruneSliceAfterTheCommit_AndThenEachBuiltHour() => RunAsync(async (scratch, connection, dataSource, ct) =>
    {
        await SeedOldHoursAsync(connection, ct);
        await SeedHourAsync(connection, H9, HourRows, ct);
        await SeedHourAsync(connection, H10, HourRows.Take(3), ct);
        await QueryStatsLedgerSeed.SeedAsync(connection, H9.AddHours(-1), H10.AddHours(3), ct);

        /* At each charge: the old cells left, and the built hours the table holds from the build's own range. */
        var oldCellsLeft = new List<long>();
        var builtHours = new List<long>();
        var pacer = new BatchRecorder(async () =>
        {
            oldCellsLeft.Add(await CountAsync(connection, OldCellRowsSql, ct));
            builtHours.Add(await CountAsync(connection, NewBuiltRowsSql, ct));
        });
        var pacersBuilt = 0;
        Task<IBatchWalPacer?>? shared = null;
        var result = await QueryHeatmapHourly.RunTickAsync(dataSource, TickNow, RetentionDays, NullLogger.Instance, ct,
            _ => shared ??= NewPacer());
        Task<IBatchWalPacer?> NewPacer()
        {
            pacersBuilt++;
            return Task.FromResult<IBatchWalPacer?>(pacer);
        }

        Assert.Equal(0, result.Failed);
        Assert.Equal(OldCellRows, result.RowsRemoved);
        Assert.True(result.HoursBuilt >= 2, $"the tick built {result.HoursBuilt} hour(s)");
        Assert.Equal(1, pacersBuilt);

        /* Three prune slices come first, each with its rows already gone and no hour built yet; one charge for each built hour follows. */
        const int slices = 3;
        Assert.Equal(slices + result.HoursBuilt, pacer.Returned.Count);
        Assert.Equal(new long[] { OldCellRows - 3 * OldCellRowsPerHour, OldCellRowsPerHour, 0 }, oldCellsLeft.Take(slices));
        Assert.Equal(new long[] { 0, 0, 0 }, builtHours.Take(slices));
        Assert.All(oldCellsLeft.Skip(slices), left => Assert.Equal(0L, left));
        Assert.True(builtHours[slices] > 0);
        Assert.All(builtHours.Skip(slices).Zip(builtHours.Skip(slices + 1)), pair => Assert.True(pair.Second > pair.First));

        /* Every slice and every hour is charged under the position read just before it. */
        Assert.Equal(Enumerable.Range(1, slices + result.HoursBuilt).Select(i => (long?)i), pacer.Returned);
        Assert.Equal(0L, await CountAsync(connection, OldBuiltRowsSql, ct));
        await AssertBuiltEqualsRawAsync(connection, new[] { H9, H10 }, ct);
    });

    /// <summary>The hourly tick passes no factory: it prunes the old hours and builds the closed ones with no pacer, and the cells equal the statement's.</summary>
    [Fact]
    public Task ATickWithNoPacerFactory_PrunesAndBuildsUnpaced() => RunAsync(async (scratch, connection, dataSource, ct) =>
    {
        await SeedOldHoursAsync(connection, ct);
        await SeedHourAsync(connection, H9, HourRows, ct);
        await SeedHourAsync(connection, H10, HourRows.Take(3), ct);
        await QueryStatsLedgerSeed.SeedAsync(connection, H9.AddHours(-1), H10.AddHours(3), ct);

        var result = await QueryHeatmapHourly.RunTickAsync(dataSource, TickNow, RetentionDays, NullLogger.Instance, ct);

        Assert.Equal(0, result.Failed);
        Assert.Equal(OldCellRows, result.RowsRemoved);
        Assert.True(result.HoursBuilt >= 2, $"the tick built {result.HoursBuilt} hour(s)");
        Assert.Equal(0L, await CountAsync(connection, OldCellRowsSql, ct));
        Assert.Equal(0L, await CountAsync(connection, OldBuiltRowsSql, ct));
        await AssertBuiltEqualsRawAsync(connection, new[] { H9, H10 }, ct);
    });

    /// <summary>A tick with nothing to prune and nothing to build (no server is enabled, so no hour is planned, and the tables hold no old hour) asks its factory for no pacer.</summary>
    [Fact]
    public Task ATickWithAPacerFactory_BuildsNoPacer_WhenThereIsNothingToPruneOrBuild() => RunAsync(async (scratch, connection, dataSource, ct) =>
    {
        await SeedHourAsync(connection, H9, HourRows, ct);
        await QueryStatsLedgerSeed.SeedAsync(connection, H9.AddHours(-1), H10.AddHours(3), ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collect.servers SET is_enabled = FALSE");

        var factoryCalls = 0;
        var result = await QueryHeatmapHourly.RunTickAsync(dataSource, TickNow, RetentionDays, NullLogger.Instance, ct, _ =>
        {
            factoryCalls++;
            return Task.FromResult<IBatchWalPacer?>(new BatchRecorder(() => Task.CompletedTask));
        });

        Assert.Equal(0, result.HoursBuilt);
        Assert.Equal(0L, result.RowsRemoved);
        Assert.Equal(0, factoryCalls);
    });

    /// <summary>
    /// One tick builds the two closed hours, and every built cell equals the cell the heatmap statement answers over that hour's raw rows, for all
    /// five metrics, for all databases and for each database. The hour that closed five minutes ago is left alone. The seed spreads over many bins
    /// and buckets so an equal answer is not two empty ones.
    /// </summary>
    [Fact]
    public Task TheBuiltCells_EqualTheHeatmapStatementsCells_ForEveryMetricAndDatabaseSet() => RunAsync(async (scratch, connection, dataSource, ct) =>
    {
        await SeedHourAsync(connection, H9, HourRows, ct);
        await SeedHourAsync(connection, H10, HourRows.Where(r => r.Database == "Alpha" && r.Hash is "0xQ1" or "0xBIG1" or "0xLONG"), ct);
        await SeedHourAsync(connection, H10.AddHours(1), HourRows.Take(3), ct);
        await QueryStatsLedgerSeed.SeedAsync(connection, H9.AddHours(-1), H10.AddHours(3), ct);

        var result = await QueryHeatmapHourly.RunTickAsync(dataSource, TickNow, RetentionDays, NullLogger.Instance, ct);

        Assert.Equal(0, result.Failed);
        Assert.Equal(1L, await CountAsync(connection, "SELECT count(*) FROM collect.query_heatmap_hourly_built WHERE bucket = '2026-09-15 09:00'", ct));
        Assert.Equal(0L, await CountAsync(connection, "SELECT count(*) FROM collect.query_heatmap_hourly_built WHERE bucket = '2026-09-15 11:00'", ct));
        Assert.Equal(0L, await CountAsync(connection, "SELECT count(*) FROM collect.query_heatmap_hourly WHERE bucket = '2026-09-15 11:00'", ct));

        var duration = await RawCellsAsync(connection, HeatmapMetric.Duration, H9, null, ct);
        Assert.True(duration.Count >= 8, $"the oracle answered {duration.Count} cells");
        Assert.True(duration.Select(c => c.TimeBin).Distinct().Count() >= 6, "the oracle answered fewer than six bins");
        await AssertBuiltEqualsRawAsync(connection, new[] { H9, H10 }, ct);

        /* The split the sums blur: the 5 ms and the 50 ms runs of 0xQ1 are two cells, each from its own bin. */
        var q1 = duration.Where(c => c.Hash == "0xQ1").ToList();
        Assert.Equal(2, q1.Count);
        Assert.NotEqual(q1[0].BucketIndex, q1[1].BucketIndex);

        /* The cell at :05 in the 1-10 ms bucket holds the distinct hashes of five rows: 0xSHARED (in both databases), 0xBETAONLY, 0xNODB (no database) and a NULL hash
           (one group, in both databases). A hash in two databases counts once for all of them and once for each. The row with no database is in the all-databases count only. */
        long CountAt(List<Cell> cells) => cells.Single(c => c.TimeBin == H9.AddMinutes(5) && c.BucketIndex == 1).Count;
        Assert.Equal(4, CountAt(await BuiltCellsAsync(connection, HeatmapMetric.Duration, H9, null, ct)));
        Assert.Equal(2, CountAt(await BuiltCellsAsync(connection, HeatmapMetric.Duration, H9, "Alpha", ct)));
        Assert.Equal(3, CountAt(await BuiltCellsAsync(connection, HeatmapMetric.Duration, H9, "Beta", ct)));
    });

    /// <summary>
    /// A build from the hour's sums (the hourly rollup's shape: total time over total runs per hash, one cell per bin) does not equal the statement's
    /// cells over the seed, so the oracle above can fail: 0xQ1's two cells become one at 27.5 ms.
    /// </summary>
    [Fact]
    public Task ABuildFromAnHoursSums_FailsTheOracle() => RunAsync(async (scratch, connection, dataSource, ct) =>
    {
        await SeedHourAsync(connection, H9, HourRows, ct);
        var raw = await RawCellsAsync(connection, HeatmapMetric.Duration, H9, null, ct);

        var fromSums = new List<Cell>();
        await using (var command = new NpgsqlCommand(@"
WITH hour_sums AS
(
    SELECT date_bin(INTERVAL '5 minutes', date_trunc('hour', collection_time), TIMESTAMP '1970-01-01') AS time_bin, query_hash,
           (SUM(delta_elapsed_time) / 1000.0) / NULLIF(SUM(delta_execution_count), 0) AS per_execution_ms
    FROM collect.query_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $2 + interval '1 hour' AND delta_execution_count > 0 AND delta_elapsed_time IS NOT NULL
    GROUP BY 1, query_hash
)
SELECT time_bin,
       CASE WHEN per_execution_ms < 1 THEN 0 WHEN per_execution_ms < 10 THEN 1 WHEN per_execution_ms < 100 THEN 2 WHEN per_execution_ms < 1000 THEN 3 WHEN per_execution_ms < 10000 THEN 4 WHEN per_execution_ms < 100000 THEN 5 ELSE 6 END AS bucket_index,
       COUNT(*) AS query_count, MAX(query_hash)
FROM hour_sums
GROUP BY 1, 2
ORDER BY 1, 2", connection))
        {
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = H9 });
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                fromSums.Add(new Cell(reader.GetDateTime(0), reader.GetInt32(1), reader.GetInt64(2), reader.IsDBNull(3) ? null : reader.GetString(3), null));
            }
        }

        Assert.NotEqual(raw.Select(c => (c.TimeBin, c.BucketIndex, c.Count)).ToList(), fromSums.Select(c => (c.TimeBin, c.BucketIndex, c.Count)).ToList());
        Assert.Equal(2, raw.Count(c => c.Hash == "0xQ1"));
        Assert.True(fromSums.Count(c => c.Hash == "0xQ1") <= 1);
    });

    /// <summary>
    /// The built ledger: an hour the tick built is whole; a raw row that lands in it afterwards (the ledger moves with it) makes it incomplete until the
    /// next tick builds it again, and then the cells equal the statement's once more, the late row included.
    /// </summary>
    [Fact]
    public Task ALateRow_MakesTheHourIncomplete_AndTheNextTickBuildsItAgain() => RunAsync(async (scratch, connection, dataSource, ct) =>
    {
        await SeedHourAsync(connection, H9, HourRows, ct);
        await QueryStatsLedgerSeed.SeedAsync(connection, H9, H10, ct);

        Assert.Equal(0, (await QueryHeatmapHourly.RunTickAsync(dataSource, TickNow, RetentionDays, NullLogger.Instance, ct)).Failed);
        Assert.Empty(await QueryHeatmapHourly.IncompleteHoursAsync(connection, null, ServerId, H9, H10, 30, ct));
        /* The 11:00 hour closed inside the grace, so the tick has not built it: it is the only incomplete hour of 09:00 to 12:00. */
        Assert.Equal(new[] { H10.AddHours(1) }, await QueryHeatmapHourly.IncompleteHoursAsync(connection, null, ServerId, H9, H10.AddHours(2), 30, ct));
        await AssertBuiltEqualsRawAsync(connection, new[] { H9 }, ct);

        await SeedHourAsync(connection, H9, new[] { new Row(33, "Alpha", "0xLATEARRIVAL", 999, 5000, 5, 5, 5, Text: "SELECT late_arrival") }, ct);
        await QueryStatsLedgerSeed.SeedAsync(connection, H9, H10, ct);

        Assert.Equal(new[] { H9 }, await QueryHeatmapHourly.IncompleteHoursAsync(connection, null, ServerId, H9, H10, 30, ct));
        Assert.DoesNotContain(await BuiltCellsAsync(connection, HeatmapMetric.Duration, H9, null, ct), c => c.Hash == "0xLATEARRIVAL");

        var result = await QueryHeatmapHourly.RunTickAsync(dataSource, TickNow.AddMinutes(1), RetentionDays, NullLogger.Instance, ct);

        Assert.Equal(0, result.Failed);
        Assert.True(result.HoursBuilt >= 1);
        Assert.Empty(await QueryHeatmapHourly.IncompleteHoursAsync(connection, null, ServerId, H9, H10, 30, ct));
        Assert.Contains(await BuiltCellsAsync(connection, HeatmapMetric.Duration, H9, null, ct), c => c.Hash == "0xLATEARRIVAL");
        await AssertBuiltEqualsRawAsync(connection, new[] { H9 }, ct);
    });

    /// <summary>
    /// The prune follows raw's horizon: with the clock a horizon and more ahead, the hours before the first whole hour inside it leave both tables and
    /// the tick still ends clean, while raw is not touched.
    /// </summary>
    [Fact]
    public Task TheTick_PrunesTheHoursBeforeTheHorizon_FromBothTables() => RunAsync(async (scratch, connection, dataSource, ct) =>
    {
        await SeedHourAsync(connection, H9, HourRows, ct);
        await QueryStatsLedgerSeed.SeedAsync(connection, H9, H10, ct);
        Assert.Equal(0, (await QueryHeatmapHourly.RunTickAsync(dataSource, TickNow, RetentionDays, NullLogger.Instance, ct)).Failed);
        var built = await CountAsync(connection, "SELECT count(*) FROM collect.query_heatmap_hourly WHERE bucket = '2026-09-15 09:00'", ct);
        Assert.True(built > 0);
        var rawRows = await CountAsync(connection, "SELECT count(*) FROM collect.query_stats", ct);

        var result = await QueryHeatmapHourly.RunTickAsync(dataSource, TickNow.AddDays(RetentionDays + 1), RetentionDays, NullLogger.Instance, ct);

        Assert.Equal(0, result.Failed);
        Assert.Equal(built, result.RowsRemoved);
        Assert.Equal(0L, await CountAsync(connection, "SELECT count(*) FROM collect.query_heatmap_hourly WHERE bucket = '2026-09-15 09:00'", ct));
        Assert.Equal(0L, await CountAsync(connection, "SELECT count(*) FROM collect.query_heatmap_hourly_built WHERE bucket = '2026-09-15 09:00'", ct));
        Assert.Equal(rawRows, await CountAsync(connection, "SELECT count(*) FROM collect.query_stats", ct));
    });

    private static async Task<bool> HasRungObjectsAsync(NpgsqlConnection connection, CancellationToken ct) =>
        await CountAsync(connection, @"
SELECT (to_regclass('collect.query_heatmap_hourly') IS NOT NULL)::int + (to_regclass('collect.query_heatmap_hourly_built') IS NOT NULL)::int
     + (to_regclass('collect.ux_query_heatmap_hourly') IS NOT NULL)::int + (to_regclass('collect.idx_query_heatmap_hourly_hour') IS NOT NULL)::int", ct) == 4;

    /// <summary>
    /// The rung makes both tables and their indexes on a fresh store, and on a store upgraded from V324 (rewound by dropping them and their version
    /// row), and a second run changes nothing. The Viewer's probe reads the rung on either, and reads 324 on the store without it.
    /// </summary>
    [Fact]
    public async Task TheRung_MakesTheTables_OnAFreshStore_AndOnAStoreUpgradedFromV324()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DARLING_TEST_PG")), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);
            Assert.True(await HasRungObjectsAsync(connection, ct));
            Assert.Equal(StorageVersion.SchemaVersion, await CountAsync(connection, "SELECT max(version) FROM darling_schema_version", ct));
            Assert.True(await ProbeAsync(connection, ct));

            await RungRewindArtifacts.DropSentinelsAboveAsync(connection, QueryHeatmapHourly.Version - 1, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM darling_schema_version WHERE version >= " + QueryHeatmapHourly.Version);
            Assert.False(await HasRungObjectsAsync(connection, ct));
            Assert.False(await ProbeAsync(connection, ct));

            await PgMigrations.MigrateAsync(connection, ct);
            Assert.True(await HasRungObjectsAsync(connection, ct));
            Assert.True(await ProbeAsync(connection, ct));
            Assert.Equal(0L, await CountAsync(connection, "SELECT count(*) FROM collect.query_heatmap_hourly", ct));

            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM darling_schema_version WHERE version = " + QueryHeatmapHourly.Version);
            await PgMigrations.MigrateAsync(connection, ct);
            Assert.True(await HasRungObjectsAsync(connection, ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static async Task<bool> ProbeAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT " + QueryHeatmapHourly.ProbeSentinelSql, connection);
        return (bool)(await command.ExecuteScalarAsync(ct))!;
    }

    private static readonly DateTime H8 = H9.AddHours(-1);

    /// <summary>The read's window: both ends inside an hour, so the first and last hours are edges. It holds the whole hours 09:00 to 13:00.</summary>
    private static readonly DateTime ReadStart = H9.AddMinutes(-30);

    private static readonly DateTime ReadEnd = H9.AddHours(5).AddMinutes(20);

    private static readonly DateTime[] ReadHours = Enumerable.Range(0, 5).Select(h => H9.AddHours(h)).ToArray();

    /// <summary>Plants the hours 08:00 to 14:00 with the same rows, the ledger over them, and the build of the given hours.</summary>
    private static async Task SeedReadStoreAsync(NpgsqlConnection connection, IEnumerable<DateTime> builtHours, CancellationToken ct)
    {
        for (var h = 0; h < 7; h++)
        {
            await SeedHourAsync(connection, H8.AddHours(h), HourRows, ct);
        }

        await QueryStatsLedgerSeed.SeedAsync(connection, H8, H8.AddHours(7), ct);
        foreach (var hour in builtHours)
        {
            await QueryHeatmapHourly.BuildHourAsync(connection, new[] { ServerId }, hour, TickNow, ct);
        }
    }

    /// <summary>The heatmap statement over the whole window, the oracle the Viewer's mixed read is held to.</summary>
    private static Task<List<Cell>> RawWindowCellsAsync(NpgsqlConnection connection, HeatmapMetric metric, string[]? databases, CancellationToken ct) =>
        RawWindowCellsAsync(connection, metric, databases, ReadStart, ReadEnd, ct);

    internal static async Task<List<Cell>> RawWindowCellsAsync(NpgsqlConnection connection, HeatmapMetric metric, string[]? databases, DateTime start, DateTime end, CancellationToken ct)
    {
        var cells = new List<Cell>();
        await using var command = new NpgsqlCommand(ViewerDataService.BuildQueryHeatmapSql(metric), connection);
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = start });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = end });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = databases is null ? DBNull.Value : databases });
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            cells.Add(new Cell(reader.GetDateTime(0), reader.GetInt32(1), reader.GetInt64(2), reader.IsDBNull(3) ? "" : reader.GetString(3), reader.IsDBNull(4) ? "" : reader.GetString(4)));
        }

        return cells.OrderBy(c => c.TimeBin).ThenBy(c => c.BucketIndex).ThenBy(c => c.Hash, StringComparer.Ordinal).ThenBy(c => c.Text, StringComparer.Ordinal).ToList();
    }

    private static Task<List<Cell>> ViewerCellsAsync(ViewerDataService viewer, HeatmapMetric metric, string[]? databases, CancellationToken ct) =>
        ViewerCellsAsync(viewer, metric, databases, ReadStart, ReadEnd, ct);

    /// <summary>
    /// The cells the Viewer's read answers, as the list itself, sorted by bin, bucket, hash and text: not the grid, which keeps one cell per
    /// (bin, bucket) and so would hide a cell read from both the table and raw.
    /// </summary>
    internal static async Task<List<Cell>> ViewerCellsAsync(ViewerDataService viewer, HeatmapMetric metric, string[]? databases, DateTime start, DateTime end, CancellationToken ct)
    {
        var read = await viewer.ReadQueryHeatmapCellsAsync(ServerId, metric, start, end, databases, ct);
        return read.Select(cell => new Cell(cell.TimeBucket, cell.BucketIndex, cell.Count, cell.TopQueryHash, cell.TopQueryText))
            .OrderBy(c => c.TimeBin).ThenBy(c => c.BucketIndex).ThenBy(c => c.Hash, StringComparer.Ordinal).ThenBy(c => c.Text, StringComparer.Ordinal).ToList();
    }

    /// <summary>The Viewer's heatmap read answers the raw statement's cells over the window, for every metric, with no database filter, one database and two (which stays on raw).</summary>
    private static async Task AssertViewerEqualsRawAsync(ScratchPostgres scratch, NpgsqlConnection connection, CancellationToken ct)
    {
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        foreach (var metric in AllMetrics)
        {
            foreach (var databases in new string[]?[] { null, new[] { "Alpha" }, new[] { "Beta" }, new[] { "Alpha", "Beta" } })
            {
                var raw = await RawWindowCellsAsync(connection, metric, databases, ct);
                Assert.True(raw.Count > 0, $"{metric} {(databases is null ? "all" : string.Join("+", databases))} answered no cells");
                Assert.Equal(raw, await ViewerCellsAsync(viewer, metric, databases, ct));
            }
        }
    }

    private static async Task<QueryHeatmapHourly.ReadPlan?> PlanAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct);
        return await QueryHeatmapHourly.PlanReadAsync(connection, transaction, ServerId, ReadStart, ReadEnd, 30, ct);
    }

    /// <summary>
    /// Every hour of the window's mid is built: the Viewer reads them from the table and the two edges from raw, and the cells are the raw statement's.
    /// The table is really read: a built hour's count moved in the table shows in the Viewer's cells and nowhere in raw.
    /// </summary>
    [Fact]
    public Task TheViewersMixedRead_EqualsTheRawRead_ForEveryMetricAndFilter_WithUnalignedEdges() => RunAsync(async (scratch, connection, dataSource, ct) =>
    {
        await SeedReadStoreAsync(connection, ReadHours, ct);

        var plan = await PlanAsync(connection, ct);
        Assert.NotNull(plan);
        Assert.Empty(plan!.Excluded);
        Assert.Equal(2, plan.RawRanges.Count);
        await AssertViewerEqualsRawAsync(scratch, connection, ct);

        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE collect.query_heatmap_hourly SET query_count = query_count + 1000 WHERE server_id = $1 AND bucket = $2 AND metric = 0 AND database_name IS NULL", ServerId, H9.AddHours(2));
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var raw = await RawWindowCellsAsync(connection, HeatmapMetric.Duration, null, ct);
        var viewed = await ViewerCellsAsync(viewer, HeatmapMetric.Duration, null, ct);
        Assert.Equal(raw.Count, viewed.Count);
        Assert.All(raw.Zip(viewed), pair => Assert.Equal(
            pair.First.TimeBin >= H9.AddHours(2) && pair.First.TimeBin < H9.AddHours(3) ? pair.First.Count + 1000 : pair.First.Count, pair.Second.Count));
    });

    /// <summary>
    /// #13812: a cell a WAITFOR shell tops is named by its next ranked query, with its count unchanged: from raw rows, from hours the build named
    /// and from hours a build without the rule named after the shell. A query with no text keeps its rank, and a shell alone in a cell keeps its name.
    /// </summary>
    [Fact]
    public Task ACellAWaitforShellTops_IsNamedByItsNextQuery_FromRawAndFromBuiltHours() => RunAsync(async (scratch, connection, dataSource, ct) =>
    {
        const string Shell = "WaitFor Delay '00:00:01'";
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO query_text_dim (digest, query_text, last_seen) VALUES ($1, $2, $3)", DigestOf("shell"), Shell, H9);
        Row At(double minute, string hash, long executions, string? text = null, byte[]? digest = null) => new(minute, "Alpha", hash, executions, 50, 50, 50, 50, Text: text, Digest: digest);
        Row[] rows =
        [
            At(31, "0xW", 900, Shell), At(31, "0xWDIM", 850, digest: DigestOf("shell")), At(32, "0xNEXT", 800, digest: DimDigest), At(32, "0xLOW", 10, "SELECT low"),
            At(41, "0xW", 900, Shell), At(41, "0xNOTEXT", 800), At(42, "0xLOW", 10, "SELECT low"),
            At(51, "0xW", 900, Shell),
            At(1, "0x0000000000000000", 900, Shell), At(2, "0x0000000000000000", 800, "SELECT zero"), At(2, "0xLOW", 10, "SELECT low"),
        ];
        for (var h = 0; h < 7; h++)
        {
            await SeedHourAsync(connection, H8.AddHours(h), rows, ct);
        }

        (int Minute, string Hash, long Count)[] expected = [(0, "0x0000000000000000", 2), (30, "0xNEXT", 4), (40, "0xNOTEXT", 3), (50, "0xW", 1)];
        async Task AssertNamedAsync(string? database)
        {
            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            var viewed = await ViewerCellsAsync(viewer, HeatmapMetric.Duration, database is null ? null : [database], ct);
            Assert.True(viewed.Count >= 15, $"{viewed.Count} cells");
            Assert.Equal(expected, viewed.Select(c => (c.TimeBin.Minute, c.Hash!, c.Count)).Distinct().Order());
            Assert.All(viewed, c => Assert.Equal(c.Hash switch { "0xNEXT" => DimText, "0xW" => Shell, "0xNOTEXT" => "", _ => "SELECT zero" }, c.Text));

            var tool = await PerformanceMonitor.Darling.Service.Mcp.DarlingQueryHeatmapReader.GetQueryHeatmapAsync(
                dataSource, ServerId, PerformanceMonitor.Darling.Service.Mcp.HeatmapMetric.Duration, ReadStart, ReadEnd, DatabaseFilter.One(database), 5, 5000, 80, ct);
            Assert.Equal(viewed.Select(c => (c.TimeBin, c.Hash, c.Count, c.Text)), tool.OrderBy(c => c.TimeBucket).Select(c => ((DateTime, string?, long, string?))(c.TimeBucket, c.TopQueryHash, c.QueryCount, c.TopQueryText)));
        }

        await AssertNamedAsync(null);
        await QueryStatsLedgerSeed.SeedAsync(connection, H8, H8.AddHours(7), ct);
        foreach (var hour in ReadHours)
        {
            await QueryHeatmapHourly.BuildHourAsync(connection, new[] { ServerId }, hour, TickNow, ct);
        }

        Assert.NotNull(await PlanAsync(connection, ct));
        foreach (var database in new string?[] { null, "Alpha" })
        {
            Assert.Equal(expected, (await BuiltCellsAsync(connection, HeatmapMetric.Duration, H9, database, ct)).Select(c => (c.TimeBin.Minute, c.Hash!, c.Count)));
            await AssertNamedAsync(database);
        }

        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collect.query_heatmap_hourly SET top_query_hash = CASE WHEN top_query_hash LIKE '0x00%' THEN top_query_hash ELSE '0xW' END, top_query_text = $1", Shell);
        await AssertNamedAsync(null);
        await AssertNamedAsync("Alpha");

        /* The lookup takes the newest 100 cells, and one that fails names none and leaves its transaction usable. */
        List<(DateTime, int)> asked = [(H9.AddMinutes(30), 2)];
        asked[0] = (asked[0].Item1, (await BuiltCellsAsync(connection, HeatmapMetric.Duration, H9, null, ct)).First(c => c.TimeBin.Minute == 30).BucketIndex);
        asked.AddRange(Enumerable.Range(1, 99).Select(i => (H9.AddDays(1).AddMinutes(5 * i), 0)));
        await using var transaction = await connection.BeginTransactionAsync(ct);
        var failures = new List<Exception>();
        async Task<string[]> NamesAsync() =>
            [.. (await QueryHeatmapNames.TryReadAsync(connection, transaction, ServerId, 0, null, 5, ReadStart, ReadEnd, asked, 30, failures.Add, ct)).Select(n => $"{n.Index} {n.Hash}")];
        Assert.Equal(["0 0xNEXT"], await NamesAsync());
        asked.Add((H9.AddDays(3), 0));
        Assert.Empty(await NamesAsync());
        Assert.Empty(failures);
        asked.RemoveAt(100);
        await DarlingMcpTestData.ExecAsync(connection, ct, "ALTER TABLE collect.query_text_dim RENAME TO query_text_dim_away");
        Assert.Empty(await NamesAsync());
        Assert.Single(failures);
        await DarlingMcpTestData.ExecAsync(connection, ct, "ALTER TABLE collect.query_text_dim_away RENAME TO query_text_dim");
        Assert.Equal(["0 0xNEXT"], await NamesAsync());
    });

    /// <summary>An hour of the mid the build has not reached comes from raw, and the answer is the raw answer.</summary>
    [Fact]
    public Task AnUnbuiltHourInTheWindow_IsReadFromRaw_AndTheCellsAreTheRawCells() => RunAsync(async (scratch, connection, dataSource, ct) =>
    {
        await SeedReadStoreAsync(connection, ReadHours.Where(h => h != H9.AddHours(2)), ct);

        var plan = await PlanAsync(connection, ct);
        Assert.Equal(new[] { H9.AddHours(2) }, plan!.Excluded);
        Assert.Equal(3, plan.RawRanges.Count);
        await AssertViewerEqualsRawAsync(scratch, connection, ct);
    });

    /// <summary>A late raw row after an hour's build makes the hour stale: it comes from raw, so the late row shows.</summary>
    [Fact]
    public Task AStaleHour_IsReadFromRaw_AndTheLateRowShows() => RunAsync(async (scratch, connection, dataSource, ct) =>
    {
        await SeedReadStoreAsync(connection, ReadHours, ct);
        await SeedHourAsync(connection, H9.AddHours(4), new[] { new Row(33, "Alpha", "0xLATEARRIVAL", 999, 5000, 5, 5, 5, Text: "SELECT late_arrival") }, ct);
        await QueryStatsLedgerSeed.SeedAsync(connection, H8, H8.AddHours(7), ct);

        var plan = await PlanAsync(connection, ct);
        Assert.Equal(new[] { H9.AddHours(4) }, plan!.Excluded);
        Assert.Equal(2, plan.RawRanges.Count);
        Assert.Contains(await RawWindowCellsAsync(connection, HeatmapMetric.Duration, null, ct), c => c.Hash == "0xLATEARRIVAL");
        await AssertViewerEqualsRawAsync(scratch, connection, ct);
    });

    /// <summary>The hours before the ledger's start are not trusted: they come from raw whatever the table holds for them.</summary>
    [Fact]
    public Task TheHoursBeforeTheLedgersStart_AreReadFromRaw() => RunAsync(async (scratch, connection, dataSource, ct) =>
    {
        await SeedReadStoreAsync(connection, ReadHours, ct);
        await QueryStatsLedgerSeed.SetCountedSinceAsync(connection, H9.AddHours(2), ct);

        var plan = await PlanAsync(connection, ct);
        Assert.Equal(new[] { H9, H9.AddHours(1) }, plan!.Excluded);
        Assert.Equal(2, plan.RawRanges.Count);
        await AssertViewerEqualsRawAsync(scratch, connection, ct);
    });

    /// <summary>
    /// The window's ends on the hour and one microsecond either side of it, for every metric and for no filter and each database: the Viewer's cell list
    /// (not its grid) equals the raw statement's. The window is (start, end], so a row at exactly the start is out and a row at exactly the end is in, and
    /// an hour is whole only when it starts after the start and ends by the end. A cell taken from both the table and raw, or from neither, fails here.
    /// </summary>
    [Fact]
    public Task TheViewersMixedRead_EqualsTheRawRead_WhenTheWindowEndsOnTheHourAndAMicrosecondEitherSide() => RunAsync(async (scratch, connection, dataSource, ct) =>
    {
        await SeedReadStoreAsync(connection, Enumerable.Range(0, 7).Select(h => H8.AddHours(h)), ct);
        var microsecond = TimeSpan.FromTicks(10);
        var starts = new[] { H9 - microsecond, H9, H9 + microsecond };
        var ends = new[] { H9.AddHours(5) - microsecond, H9.AddHours(5), H9.AddHours(5) + microsecond };

        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        foreach (var start in starts)
        {
            foreach (var end in ends)
            {
                foreach (var metric in AllMetrics)
                {
                    foreach (var databases in new string[]?[] { null, new[] { "Alpha" }, new[] { "Beta" } })
                    {
                        var raw = await RawWindowCellsAsync(connection, metric, databases, start, end, ct);
                        var viewed = await ViewerCellsAsync(viewer, metric, databases, start, end, ct);
                        Assert.True(raw.Count > 0, $"{metric} over ({start:HH:mm:ss.ffffff}, {end:HH:mm:ss.ffffff}] answered no cells");
                        Assert.True(raw.SequenceEqual(viewed),
                            $"{metric} {(databases is null ? "all" : databases[0])} over ({start:HH:mm:ss.ffffff}, {end:HH:mm:ss.ffffff}]: raw {raw.Count} cells, the Viewer {viewed.Count}");
                    }
                }
            }
        }
    });

    /// <summary>
    /// A first prune of a backlog at the field's shape (about 50 thousand cell rows an hour) removes the oldest hours first, a few hours per transaction, and
    /// stops when its time bound passes: with the bound passed after two slices it has removed the oldest six hours and left the newest two, and the next
    /// call finishes. The built rows go with their cells, hour for hour.
    /// </summary>
    [Fact]
    public Task ThePrune_RemovesTheOldestHoursFirst_InSlices_AndStopsAtItsTimeBound() => RunAsync(async (scratch, connection, dataSource, ct) =>
    {
        const int cellRowsPerHour = 50_000;
        var first = H9;
        await DarlingMcpTestData.ExecAsync(connection, ct,
            """
            INSERT INTO collect.query_heatmap_hourly (server_id, bucket, metric, database_name, time_bin, bucket_index, query_count, top_query_hash, top_query_text)
            SELECT $1, h, (n % 5)::smallint, 'db' || ((n / 5) % 100), h + ((n / 500) % 12) * interval '5 minutes', ((n / 500) / 12)::smallint, 1, '0xFIELD', 'SELECT 1'
            FROM generate_series($2::timestamp, $2::timestamp + interval '7 hours', interval '1 hour') AS h, generate_series(0, $3 - 1) AS n
            """, ServerId, first, cellRowsPerHour);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            """
            INSERT INTO collect.query_heatmap_hourly_built (server_id, bucket, built_at, raw_rows, ledger_rows)
            SELECT $1, h, $2::timestamp, 0, 0 FROM generate_series($2::timestamp, $2::timestamp + interval '7 hours', interval '1 hour') AS h
            """, ServerId, first);
        Assert.Equal(8L * cellRowsPerHour, await CountAsync(connection, "SELECT count(*) FROM collect.query_heatmap_hourly", ct));

        /* The cutoff is past every hour. The clock reads inside the bound for two slices, then past it. */
        var cutoff = first.AddDays(1);
        var reads = 0;
        var removed = await QueryHeatmapHourly.PruneBeforeAsync(connection, cutoff,
            () => ++reads <= 2 ? TimeSpan.Zero : QueryStatsHostHourly.MaxPruneDuration, ct);

        Assert.Equal((long)QueryHeatmapHourly.PruneSliceHours * 2 * cellRowsPerHour, removed);
        var firstKept = first.AddHours(QueryHeatmapHourly.PruneSliceHours * 2);
        Assert.Equal(8L * cellRowsPerHour - removed, await CountAsync(connection, "SELECT count(*) FROM collect.query_heatmap_hourly", ct));
        Assert.Equal(0L, await CountAsync(connection, $"SELECT count(*) FROM collect.query_heatmap_hourly WHERE bucket < '{firstKept:yyyy-MM-dd HH:mm:ss}'", ct));
        Assert.Equal(8L - QueryHeatmapHourly.PruneSliceHours * 2, await CountAsync(connection, "SELECT count(*) FROM collect.query_heatmap_hourly_built", ct));
        Assert.Equal(0L, await CountAsync(connection, $"SELECT count(*) FROM collect.query_heatmap_hourly_built WHERE bucket < '{firstKept:yyyy-MM-dd HH:mm:ss}'", ct));

        var rest = await QueryHeatmapHourly.PruneBeforeAsync(connection, cutoff, () => TimeSpan.Zero, ct);
        Assert.Equal(8L * cellRowsPerHour - removed, rest);
        Assert.Equal(0L, await CountAsync(connection, "SELECT count(*) FROM collect.query_heatmap_hourly", ct));
        Assert.Equal(0L, await CountAsync(connection, "SELECT count(*) FROM collect.query_heatmap_hourly_built", ct));
    });

    /// <summary>
    /// An hour the build recorded while the ledger already held rows raw did not (the ledger counted more than the build read) is not whole, even
    /// when the ledger has not moved since: the table cannot hold what the build never read.
    /// </summary>
    [Fact]
    public Task AnHourBuiltWithFewerRawRowsThanTheLedgerCounted_IsNotWhole() => RunAsync(async (scratch, connection, dataSource, ct) =>
    {
        await SeedHourAsync(connection, H9, HourRows, ct);
        await QueryStatsLedgerSeed.SeedAsync(connection, H9, H10, ct);
        await QueryHeatmapHourly.BuildHourAsync(connection, new[] { ServerId }, H9, TickNow, ct);
        Assert.Empty(await QueryHeatmapHourly.IncompleteHoursAsync(connection, null, ServerId, H9, H10, 30, ct));

        /* The hour was built when the ledger held more rows than raw: raw_rows and the ledger now agree with each other, but ledger_rows (the
           ledger at the build) does not agree with raw_rows (what the build read). */
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE collect.query_heatmap_hourly_built SET ledger_rows = ledger_rows + 5 WHERE server_id = $1 AND bucket = $2", ServerId, H9);

        Assert.Equal(new[] { H9 }, await QueryHeatmapHourly.IncompleteHoursAsync(connection, null, ServerId, H9, H10, 30, ct));
    });

    /// <summary>A store without the table (below V325) answers from raw alone, with no plan.</summary>
    [Fact]
    public Task AStoreWithoutTheCellTable_ReadsRawAlone_AndAnswersTheRawCells() => RunAsync(async (scratch, connection, dataSource, ct) =>
    {
        await SeedReadStoreAsync(connection, ReadHours, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DROP TABLE collect.query_heatmap_hourly, collect.query_heatmap_hourly_built");

        Assert.Null(await PlanAsync(connection, ct));
        await AssertViewerEqualsRawAsync(scratch, connection, ct);
    });

    /// <summary>
    /// The build of one store-hour at the field's shape (many servers, about 0.9 million raw rows in the hour), never in CI (set <c>DARLING_9993_TIMING</c>):
    /// one statement for every server (how the build ran before it ran one per server) against <see cref="QueryHeatmapHourly.BuildHourAsync"/>, run in
    /// turn three times each on the same store, with the plan's temp lines. It asserts only that both builds wrote the same cells.
    /// </summary>
    [Fact]
    public Task Timing_TheBuildOfOneStoreHour_AtTheFieldShape_OneStatementAgainstOnePerServer() => RunAsync(async (scratch, connection, dataSource, ct) =>
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DARLING_9993_TIMING")), "Set DARLING_9993_TIMING to run the #9993 timing.");
        const int servers = 40;
        const int rowsPerServer = 22_500;
        var serverIds = Enumerable.Range(1, servers).ToArray();
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, sample_interval_seconds,
     delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_logical_writes, query_text)
SELECT 3000000000 + s * 100000 + g, $1::timestamp + ((g * 3600.0 / $3) * interval '1 second'), s, 'a9993-field-' || s,
       'db' || (g % 7), 'hash' || (g % 2500), 60,
       1 + (g * 7919) % 400, 1000 * (1 + (g * 31) % 90000), 1000 * (1 + (g * 17) % 900000), (g * 13) % 50000, (g * 3) % 500, 'SELECT ' || (g % 2500)
FROM generate_series(1, $2) AS s, generate_series(0::bigint, $3::bigint - 1) AS g", H9, servers, (long)rowsPerServer);
        await DarlingMcpTestData.ExecAsync(connection, ct, "ANALYZE collect.query_stats");

        var oneStatement = new List<string>();
        var perServer = new List<string>();
        var runs = int.TryParse(Environment.GetEnvironmentVariable("DARLING_9993_TIMING"), out var requested) && requested > 1 ? requested : 3;
        for (var i = 0; i < runs; i++)
        {
            var clock = Stopwatch.StartNew();
            await BuildHourWithOneStatementAsync(connection, serverIds, H9, ct);
            oneStatement.Add($"{clock.ElapsedMilliseconds} ms");
            var cellsOne = await CountAsync(connection, "SELECT count(*) FROM collect.query_heatmap_hourly", ct);

            clock.Restart();
            await QueryHeatmapHourly.BuildHourAsync(connection, serverIds, H9, TickNow, ct);
            perServer.Add($"{clock.ElapsedMilliseconds} ms");
            Assert.Equal(cellsOne, await CountAsync(connection, "SELECT count(*) FROM collect.query_heatmap_hourly", ct));
        }

        Console.WriteLine($"9993 store-hour timing ({servers} servers, {servers * rowsPerServer} raw rows, {await CountAsync(connection, "SELECT count(*) FROM collect.query_heatmap_hourly", ct)} cell rows): "
            + $"one statement for all servers: {string.Join("; ", oneStatement)}. one statement per server: {string.Join("; ", perServer)}.");

        foreach (var (label, ids) in new[] { ("all servers", serverIds), ("one server", new[] { 1 }) })
        {
            await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct);
            await using (var workMem = new NpgsqlCommand("SET LOCAL work_mem = '256MB'", connection, transaction))
            {
                await workMem.ExecuteNonQueryAsync(ct);
            }

            await using (var clear = new NpgsqlCommand(QueryHeatmapHourly.DeleteHourSql, connection, transaction))
            {
                clear.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = ids });
                clear.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = H9 });
                await clear.ExecuteNonQueryAsync(ct);
            }

            await using var explain = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS) " + QueryHeatmapHourly.BuildHourSql, connection, transaction) { CommandTimeout = 600 };
            explain.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = ids });
            explain.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = H9 });
            var lines = new List<string>();
            await using (var reader = await explain.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    lines.Add(reader.GetString(0));
                }
            }

            await transaction.RollbackAsync(ct);
            Console.WriteLine($"9993 EXPLAIN ({label}): " + string.Join(" | ", lines.Where(l => l.Contains("temp", StringComparison.Ordinal) || l.Contains("Execution Time", StringComparison.Ordinal) || l.Contains("Disk:", StringComparison.Ordinal)).Select(l => l.Trim())));
        }
    });

    /// <summary>The build as it ran before it ran one statement per server: the hour cleared, filled by one statement for every server and recorded in one repeatable-read transaction.</summary>
    private static async Task BuildHourWithOneStatementAsync(NpgsqlConnection connection, int[] serverIds, DateTime bucket, CancellationToken ct)
    {
        await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct);
        await using (var workMem = new NpgsqlCommand("SET LOCAL work_mem = '256MB'", connection, transaction))
        {
            await workMem.ExecuteNonQueryAsync(ct);
        }

        foreach (var (sql, builtAt) in new[] { (QueryHeatmapHourly.DeleteHourSql, false), (QueryHeatmapHourly.BuildHourSql, false), (QueryHeatmapHourly.RecordBuiltSql, true) })
        {
            await using var command = new NpgsqlCommand(sql, connection, transaction) { CommandTimeout = 600 };
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = serverIds });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = bucket });
            if (builtAt)
            {
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = TickNow });
            }

            await command.ExecuteNonQueryAsync(ct);
        }

        await transaction.CommitAsync(ct);
    }

    /// <summary>
    /// The timing of #9993, run on a loaded test store and never in CI (set <c>DARLING_9993_TIMING</c>): the heatmap statement over a seeded week of
    /// raw rows, the build of one raw hour, and a read of the week's Duration cells from the built table. Each runs three times and prints its times.
    /// It asserts only that the answers are not empty.
    /// </summary>
    [Fact]
    public Task Timing_TheHeatmapStatementOverAWeek_TheBuildOfOneHour_AndAReadOfTheBuiltWeek() => RunAsync(async (scratch, connection, dataSource, ct) =>
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DARLING_9993_TIMING")), "Set DARLING_9993_TIMING to run the #9993 timing.");
        const int rowsPerHour = 20000;
        var weekStart = new DateTime(2026, 9, 8, 0, 0, 0, DateTimeKind.Unspecified);
        var weekEnd = weekStart.AddDays(7);
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, sample_interval_seconds,
     delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_logical_writes, query_text)
SELECT 2000000000 + g, $1::timestamp + (g / $3) * interval '1 hour' + ((g % $3) * 3600.0 / $3) * interval '1 second', $2, 'a9993-hourly',
       'db' || (g % 7), 'hash' || (g % 2500), 60,
       1 + (g * 7919) % 400, 1000 * (1 + (g * 31) % 90000), 1000 * (1 + (g * 17) % 900000), (g * 13) % 50000, (g * 3) % 500, 'SELECT ' || (g % 2500)
FROM generate_series(0::bigint, $4::bigint - 1) AS g", weekStart, ServerId, (long)rowsPerHour, 7L * 24 * rowsPerHour);
        await DarlingMcpTestData.ExecAsync(connection, ct, "ANALYZE collect.query_stats");

        var raw = new List<long>();
        for (var i = 0; i < 3; i++)
        {
            var clock = Stopwatch.StartNew();
            var cells = await WeekCellsAsync(connection, weekStart, weekEnd, ct);
            raw.Add(clock.ElapsedMilliseconds);
            Assert.True(cells > 0);
        }

        var build = new List<long>();
        for (var i = 0; i < 3; i++)
        {
            var clock = Stopwatch.StartNew();
            await QueryHeatmapHourly.BuildHourAsync(connection, new[] { ServerId }, weekStart.AddHours(80), TickNow, ct);
            build.Add(clock.ElapsedMilliseconds);
        }

        for (var h = 0; h < 7 * 24; h++)
        {
            await QueryHeatmapHourly.BuildHourAsync(connection, new[] { ServerId }, weekStart.AddHours(h), TickNow, ct);
        }

        var built = new List<long>();
        for (var i = 0; i < 3; i++)
        {
            var clock = Stopwatch.StartNew();
            await using var command = new NpgsqlCommand(@"
SELECT time_bin, bucket_index, sum(query_count)
FROM collect.query_heatmap_hourly
WHERE server_id = $1 AND metric = 0 AND database_name IS NULL AND bucket >= $2 AND bucket < $3
GROUP BY time_bin, bucket_index", connection);
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = weekStart });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = weekEnd });
            var cells = 0;
            await using (var reader = await command.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    cells++;
                }
            }

            built.Add(clock.ElapsedMilliseconds);
            Assert.True(cells > 0);
        }

        var rows = await CountAsync(connection, "SELECT count(*) FROM collect.query_heatmap_hourly", ct);
        Console.WriteLine($"9993 timing: raw statement over the week {string.Join(" ", raw)} ms, build of one raw hour ({rowsPerHour} rows) {string.Join(" ", build)} ms, "
            + $"read of the built week {string.Join(" ", built)} ms, {rows} cell rows for {7 * 24} hours");
    });

    /// <summary>
    /// The timing of the Viewer's whole heatmap read (Duration, no database filter) over a seeded week of 168 hours at 20,000 rows each, never run in CI
    /// (set <c>DARLING_9993_TIMING</c>). Three runs before any hour is built, which read the whole window from raw, then the same three with every hour
    /// built. It fails when a read with the hours built takes over 2,000 ms.
    /// </summary>
    [Fact]
    public Task Timing_TheViewersWholeHeatmapReadOverAWeek_RawThenBuilt() => RunAsync(async (scratch, connection, dataSource, ct) =>
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DARLING_9993_TIMING")), "Set DARLING_9993_TIMING to run the #9993 timing.");
        const int rowsPerHour = 20000;
        var weekStart = new DateTime(2026, 9, 8, 0, 0, 0, DateTimeKind.Unspecified);
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, sample_interval_seconds,
     delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_logical_writes, query_text)
SELECT 2000000000 + g, $1::timestamp + (g / $3) * interval '1 hour' + ((g % $3) * 3600.0 / $3) * interval '1 second', $2, 'a9993-hourly',
       'db' || (g % 7), 'hash' || (g % 2500), 60,
       1 + (g * 7919) % 400, 1000 * (1 + (g * 31) % 90000), 1000 * (1 + (g * 17) % 900000), (g * 13) % 50000, (g * 3) % 500, 'SELECT ' || (g % 2500)
FROM generate_series(0::bigint, $4::bigint - 1) AS g", weekStart, ServerId, (long)rowsPerHour, 7L * 24 * rowsPerHour);
        await DarlingMcpTestData.ExecAsync(connection, ct, "ANALYZE collect.query_stats");
        await QueryStatsLedgerSeed.SeedAsync(connection, weekStart, weekStart.AddDays(7), ct);

        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var start = weekStart.AddMinutes(-30);
        var end = weekStart.AddDays(7).AddMinutes(-30);
        async Task<List<long>> RunsAsync()
        {
            var times = new List<long>();
            for (var i = 0; i < 3; i++)
            {
                var clock = Stopwatch.StartNew();
                var result = await viewer.GetQueryHeatmapAsync(ServerId, HeatmapMetric.Duration, start, end, null, ct);
                times.Add(clock.ElapsedMilliseconds);
                Assert.True(result.TimeBuckets.Length > 0);
            }

            return times;
        }

        var raw = await RunsAsync();
        for (var h = 0; h < 7 * 24; h++)
        {
            await QueryHeatmapHourly.BuildHourAsync(connection, new[] { ServerId }, weekStart.AddHours(h), TickNow, ct);
        }

        var built = await RunsAsync();
        Console.WriteLine($"9993 timing: the Viewer's heatmap read over the week, all raw {string.Join(" ", raw)} ms, every hour built {string.Join(" ", built)} ms");
        Assert.All(built, ms => Assert.True(ms <= 2000, $"a read with every hour built took {ms} ms"));
    });

    private static async Task<int> WeekCellsAsync(NpgsqlConnection connection, DateTime start, DateTime end, CancellationToken ct)
    {
        var cells = 0;
        await using var command = new NpgsqlCommand(ViewerDataService.BuildQueryHeatmapSql(HeatmapMetric.Duration), connection) { CommandTimeout = 300 };
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = start });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = end });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = DBNull.Value });
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            cells++;
        }

        return cells;
    }

    /// <summary>
    /// The build of one seeded hour for this class's server, timed on its own. It runs the build statement five times and prints the middle
    /// time, so a regression in the build's cost shows in the test output. It asserts only that the hour built.
    /// </summary>
    [Fact]
    public Task TheBuildOfOneHour_RunsAndReportsItsTime() => RunAsync(async (scratch, connection, dataSource, ct) =>
    {
        await SeedHourAsync(connection, H9, HourRows, ct);
        await QueryStatsLedgerSeed.SeedAsync(connection, H9, H10, ct);
        var times = new List<long>();
        for (var i = 0; i < 5; i++)
        {
            var clock = Stopwatch.StartNew();
            await QueryHeatmapHourly.BuildHourAsync(connection, new[] { ServerId }, H9, TickNow, ct);
            times.Add(clock.ElapsedMilliseconds);
        }

        Assert.True(await CountAsync(connection, "SELECT count(*) FROM collect.query_heatmap_hourly", ct) > 0);
        Console.WriteLine($"9993 build of one seeded hour: {string.Join(" ", times)} ms");
    });
}
