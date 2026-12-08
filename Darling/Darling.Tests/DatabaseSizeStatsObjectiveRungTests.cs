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
using System.Globalization;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Darling rung V343 (#10597): <c>collect.database_size_stats.service_objective</c> and <c>max_size_bytes</c>, two nullable columns with no
/// DEFAULT, the stamp that writes them onto the rows the COPY stores, and the limits read that checks each Azure SQL Database against its own
/// objective and max size.
/// </summary>
[Collection("live-postgres")]
public sealed class DatabaseSizeStatsObjectiveRungTests
{
    private const int RungVersion = 343;
    private static readonly DateTime AsOf = new(2026, 11, 30, 12, 0, 0, DateTimeKind.Utc);
    private const double Gb = 1024d;
    private const double Tb = 1024d * 1024d;
    private const long TwoTbBytes = 2L * 1024 * 1024 * 1024 * 1024;
    private const long FourTbBytes = 4L * 1024 * 1024 * 1024 * 1024;

    [Fact]
    public void TheRungIsRegisteredAtItsVersion()
    {
        var rung = PgMigrations.Scripts.Single(m => m.Version == RungVersion);
        Assert.Equal("database-size-stats-objective", rung.Name);
        Assert.Equal(DatabaseSizeStatsObjective.MigrationSql, rung.Sql);
    }

    private static async Task WithStoreAsync(Func<NpgsqlConnection, string, CancellationToken, Task> body)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live V343 test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await body(connection, scratch.ConnectionString, ct);
    }

    private static Task ExecAsync(NpgsqlConnection c, string sql, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(c, ct, sql);

    [Fact]
    public Task BothColumnsExistAsNullableWithNoDefault() => WithStoreAsync(async (c, _, ct) =>
    {
        foreach (var (column, type) in new[] { ("service_objective", "text"), ("max_size_bytes", "bigint") })
        {
            await using var command = new NpgsqlCommand(
                "SELECT data_type, is_nullable, column_default FROM information_schema.columns WHERE table_schema = 'collect' AND table_name = 'database_size_stats' AND column_name = $1",
                c);
            command.Parameters.AddWithValue(column);
            await using var reader = await command.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct), $"{column} is missing");
            Assert.Equal(type, reader.GetString(0));
            Assert.Equal("YES", reader.GetString(1));
            Assert.True(reader.IsDBNull(2), $"{column} has a default");
        }
    });

    /// <summary>
    /// The ADD COLUMN on a store that already holds a COMPRESSED chunk of the table: the rung's columns go away, a row is stored and its chunk
    /// is compressed, then the rung is applied again. It must apply, and the old row reads NULL in both columns.
    /// </summary>
    [Fact]
    public async Task TheRungAddsBothColumnsToAStoreHoldingACompressedChunk_AndOldRowsReadNull()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live V343 test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        await PgMigrations.MigrateAsync(c, ct);

        var timescale = await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct);
        Assert.SkipWhen(!timescale, "TimescaleDB is not available on the live store, so no chunk can be compressed.");
        await TimescaleSupport.ConvertToHypertablesAsync(c, null, ct);
        await ExecAsync(c, "SELECT _timescaledb_functions.stop_background_workers()", ct);

        /* The store as it was one rung short: view and columns gone, the version row gone. */
        await ExecAsync(c, "DROP VIEW IF EXISTS collect.v_database_size_stats", ct);
        await ExecAsync(c, "ALTER TABLE collect.database_size_stats DROP COLUMN IF EXISTS max_size_bytes, DROP COLUMN IF EXISTS service_objective", ct);
        await ExecAsync(c, "CREATE OR REPLACE VIEW collect.v_database_size_stats AS SELECT * FROM collect.database_size_stats", ct);
        await ExecAsync(c, "DELETE FROM darling_schema_version WHERE version >= 343", ct);

        const string name = "size-objective-compressed";
        var id = ServerIdHelper.GetDeterministicHashCode(name);
        await DarlingMcpTestData.RegisterServerAsync(c, id, name, ct);
        var at = DarlingMcpTestData.Naive(AsOf.AddDays(-3));
        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO collect.database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_type_desc, file_name, total_size_mb, max_size_mb) VALUES ($1, $2, $3, $4, 'old', 1, 'ROWS', 'old_data', 100, -1)",
            CollectionIdGenerator.Next(), at, id, name);

        await ExecAsync(c, "ALTER TABLE collect.database_size_stats SET (timescaledb.compress, timescaledb.compress_segmentby = 'server_id')", ct);
        var chunks = new List<string>();
        await using (var list = new NpgsqlCommand(
            "SELECT format('%I.%I', chunk_schema, chunk_name) FROM timescaledb_information.chunks WHERE hypertable_schema = 'collect' AND hypertable_name = 'database_size_stats'", c))
        await using (var reader = await list.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                chunks.Add(reader.GetString(0));
            }
        }

        foreach (var chunk in chunks)
        {
            await using var compress = new NpgsqlCommand("SELECT compress_chunk($1::regclass, if_not_compressed => true)", c);
            compress.Parameters.AddWithValue(chunk);
            await compress.ExecuteNonQueryAsync(ct);
        }

        await using (var count = new NpgsqlCommand(
            "SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_schema = 'collect' AND hypertable_name = 'database_size_stats' AND is_compressed", c))
        {
            Assert.True(Convert.ToInt64(await count.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture) > 0,
                "no chunk of database_size_stats was compressed, so the compressed-chunk ADD COLUMN did not run");
        }

        /* The ladder re-runs from the store's stamp, so this rung and every rung above it apply. */
        Assert.Equal(PgMigrations.Scripts.Count(m => m.Version >= RungVersion), await PgMigrations.MigrateAsync(c, ct));

        await using var read = new NpgsqlCommand(
            "SELECT service_objective, max_size_bytes FROM collect.database_size_stats WHERE server_id = $1", c);
        read.Parameters.AddWithValue(id);
        await using var rows = await read.ExecuteReaderAsync(ct);
        Assert.True(await rows.ReadAsync(ct), "the compressed row is gone");
        Assert.True(rows.IsDBNull(0));
        Assert.True(rows.IsDBNull(1));
    }

    private static DatabaseSizeStatsCollector.Row FileRow(string database, string file, string? objective, long? maxBytes) => new(
        database, 5, 1, "ROWS", file, null, 100m, null, null, -1m, null, null, null, null, null, null, null, null, null, null, objective, maxBytes);

    [Fact]
    public Task TheStampWritesEachDatabasesObjectiveOntoItsOwnRowsOnly() => WithStoreAsync(async (c, _, ct) =>
    {
        const string name = "size-objective-stamp";
        var id = ServerIdHelper.GetDeterministicHashCode(name);
        var at = DarlingMcpTestData.Naive(AsOf.AddHours(-1));
        await DarlingMcpTestData.RegisterServerAsync(c, id, name, ct);
        foreach (var database in new[] { "one", "two" })
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO collect.database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_type_desc, file_name, total_size_mb, max_size_mb) VALUES ($1, $2, $3, $4, $5, 1, 'ROWS', $6, 100, -1)",
                CollectionIdGenerator.Next(), at, id, name, database, database + "_data");
        }

        await using (var tx = await c.BeginTransactionAsync(ct))
        {
            Assert.Equal(0, await DatabaseSizeStatsObjective.StampAsync(c, tx, id, at, new[] { FileRow("one", "one_data", null, null) }, 30, null, ct));
            Assert.Equal(1, await DatabaseSizeStatsObjective.StampAsync(c, tx, id, at, new[] { FileRow("one", "one_data", "GP_Gen5_2", TwoTbBytes) }, 30, null, ct));
            await tx.CommitAsync(ct);
        }

        await using var command = new NpgsqlCommand(
            "SELECT database_name, service_objective, max_size_bytes FROM collect.database_size_stats WHERE server_id = $1 ORDER BY database_name", c);
        command.Parameters.AddWithValue(id);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        Assert.Equal("GP_Gen5_2", reader.GetString(1));
        Assert.Equal(TwoTbBytes, reader.GetInt64(2));
        Assert.True(await reader.ReadAsync(ct));
        Assert.True(reader.IsDBNull(1));
        Assert.True(reader.IsDBNull(2));
    });

    private static readonly MethodInfo WriteBatchMethod = typeof(DarlingCollectorRunner)
        .GetMethod("WriteBatchAsync", BindingFlags.NonPublic | BindingFlags.Instance)!;

    [Fact]
    public Task TheRunnersStoreWrite_StoresTheObjectiveAndMaxSizeOnTheFileRows() => WithStoreAsync(async (c, cs, ct) =>
    {
        const string name = "size-objective-runner";
        var id = ServerIdHelper.GetDeterministicHashCode(name);
        var at = DarlingMcpTestData.Naive(AsOf.AddHours(-1));
        await DarlingMcpTestData.RegisterServerAsync(c, id, name, ct);

        var deltas = new CollectorDeltaCalculator();
        await using var dataSource = NpgsqlDataSource.Create(cs);
        var runner = new DarlingCollectorRunner(dataSource, deltas);
        var server = new ServerRuntime
        {
            Config = new MonitoredServer { Name = name, Host = name },
            ConnectionString = "Server=" + name,
            Target = new CollectorTargetInfo { IsAzureSqlDb = true },
            StorageName = name,
            ServerId = id,
            EngineEdition = 5,
        };
        var context = new CollectorContext { ServerId = id, ServerName = name, CollectionTime = at, Deltas = deltas, Target = server.Target };
        var rows = new List<DatabaseSizeStatsCollector.Row>
        {
            FileRow("app", "app_data", "GP_Gen5_2", TwoTbBytes),
            FileRow("app", "app_log", "GP_Gen5_2", TwoTbBytes),
        };

        var task = (Task)WriteBatchMethod.MakeGenericMethod(typeof(DatabaseSizeStatsCollector.Row)).Invoke(
            runner, new object?[] { c, DatabaseSizeStatsCollector.Instance, rows, server, at, context, ct })!;
        await task;
        Assert.Equal(2, (int)task.GetType().GetProperty("Result")!.GetValue(task)!);

        await using var command = new NpgsqlCommand(
            "SELECT count(*) FILTER (WHERE service_objective = 'GP_Gen5_2' AND max_size_bytes = 2199023255552), count(*) FROM collect.database_size_stats WHERE server_id = $1 AND collection_time = $2", c);
        command.Parameters.AddWithValue(id);
        command.Parameters.AddWithValue(at);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        Assert.Equal(2L, reader.GetInt64(0));
        Assert.Equal(2L, reader.GetInt64(1));
    });

    /// <summary>The collector's own read: ordinals 20 and 21 are the objective and the max size, and a 20-column result leaves both NULL.</summary>
    [Fact]
    public async Task TheCollectorsRead_TakesTheObjectiveFromOrdinal20_AndTheMaxSizeFromOrdinal21()
    {
        static DataTable Table(int columns, string? objective, long? max)
        {
            var types = new[]
            {
                typeof(string), typeof(int), typeof(int), typeof(string), typeof(string), typeof(string), typeof(decimal), typeof(decimal),
                typeof(decimal), typeof(decimal), typeof(string), typeof(int), typeof(string), typeof(string), typeof(decimal), typeof(decimal),
                typeof(bool), typeof(int), typeof(int), typeof(bool), typeof(string), typeof(long),
            };
            var values = new object?[]
            {
                "app", 5, 1, "ROWS", "app_data", "p", 100m, 50m, 1m, -1m, "FULL", null, "ONLINE", null, null, null, false, null, null, null, objective, max,
            };
            var table = new DataTable();
            for (var i = 0; i < columns; i++)
            {
                table.Columns.Add("c" + i.ToString(CultureInfo.InvariantCulture), types[i]);
            }

            table.Rows.Add(values.Take(columns).Select(static v => v ?? DBNull.Value).ToArray());
            return table;
        }

        var context = new CollectorContext
        {
            ServerId = 1, ServerName = "size-objective-read", CollectionTime = AsOf, Deltas = new CollectorDeltaCalculator(),
            Target = new CollectorTargetInfo { IsAzureSqlDb = true },
        };
        var ct = TestContext.Current.CancellationToken;

        using (var reader = Table(22, "GP_Gen5_2", TwoTbBytes).CreateDataReader())
        {
            var row = Assert.Single(await DatabaseSizeStatsCollector.Instance.ReadAsync(reader, context, ct));
            Assert.Equal("GP_Gen5_2", row.ServiceObjective);
            Assert.Equal(TwoTbBytes, row.MaxSizeBytes);
        }

        using (var reader = Table(22, null, null).CreateDataReader())
        {
            var row = Assert.Single(await DatabaseSizeStatsCollector.Instance.ReadAsync(reader, context, ct));
            Assert.Null(row.ServiceObjective);
            Assert.Null(row.MaxSizeBytes);
        }

        using (var reader = Table(20, "GP_Gen5_2", TwoTbBytes).CreateDataReader())
        {
            var row = Assert.Single(await DatabaseSizeStatsCollector.Instance.ReadAsync(reader, context, ct));
            Assert.Null(row.ServiceObjective);
            Assert.Null(row.MaxSizeBytes);
        }
    }

    private const string FileInsert = "INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_type_desc, file_name, total_size_mb, max_size_mb, service_objective, max_size_bytes) VALUES ($1, $2, $3, $4, $5, 1, 'ROWS', $6, $7, -1, $8, $9)";

    private static async Task SeedFileAsync(NpgsqlConnection c, CancellationToken ct, int id, string name, TimeSpan before, string database, double sizeMb, string? objective, long? maxBytes) =>
        await DarlingMcpTestData.ExecAsync(c, ct, FileInsert,
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf - before), id, name, database, database + "_data", (decimal)sizeMb,
            (object?)objective ?? DBNull.Value, (object?)maxBytes ?? DBNull.Value);

    private static async Task<SqlLimitsResult> ReadAndJudgeAsync(string cs, int id, string name, CancellationToken ct)
    {
        await using var ds = NpgsqlDataSource.Create(cs);
        var facts = await DarlingSqlLimitsReader.ReadAsync(ds, id, name, AsOf, 24, cancellationToken: ct);
        Assert.Equal(DarlingSqlLimitsReader.StatusOk, facts.Status);
        return SqlLimitsEngine.Evaluate(facts.ToRequest(1, true, null)!);
    }

    private static async Task<int> RegisterAzureServerAsync(NpgsqlConnection c, string name, CancellationToken ct)
    {
        var id = ServerIdHelper.GetDeterministicHashCode(name);
        await DarlingMcpTestData.RegisterServerAsync(c, id, name, ct);
        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, service_objective, engine_edition, cpu_count, vcore_count) VALUES ($1, $2, $3, $4, 'Azure SQL Database (General Purpose)', 'GP_Gen5_8', 5, 8, 8)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddHours(-3)), id, name);
        return id;
    }

    [Fact]
    public Task EachAzureDatabaseIsCheckedAgainstTheLowerOfItsOwnMaxSizeAndItsObjective() => WithStoreAsync(async (c, cs, ct) =>
    {
        const string name = "size-objective-engine";
        var id = await RegisterAzureServerAsync(c, name, ct);
        var run = TimeSpan.FromHours(1);

        /* small: the objective's row (1 TB) is lower than its max size (2 TB), so the objective binds.
           capped: its own max size (500 GB) is lower than its objective's row (2 TB), so MaxSizeInBytes binds.
           roomy: both are above its size. unknown: the run carries neither. */
        await SeedFileAsync(c, ct, id, name, run, "small", 1.2 * Tb, "GP_Gen5_2", TwoTbBytes);
        await SeedFileAsync(c, ct, id, name, run, "capped", 600 * Gb, "GP_Gen5_8", 500L * 1024 * 1024 * 1024);
        await SeedFileAsync(c, ct, id, name, run, "roomy", 100 * Gb, "GP_Gen5_8", TwoTbBytes);
        await SeedFileAsync(c, ct, id, name, run, "unknown", 5 * Tb, null, null);

        var result = await ReadAndJudgeAsync(cs, id, name, ct);
        SqlLimitFinding Size(string db) => Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize && f.Subject == db);

        var small = Size("small");
        Assert.True(small.Crossed);
        Assert.Equal(1 * Tb, small.Limit.Value);
        Assert.Contains("service objective GP_Gen5_2", small.Limit.Basis, StringComparison.Ordinal);

        var capped = Size("capped");
        Assert.True(capped.Crossed);
        Assert.Equal(500 * Gb, capped.Limit.Value);
        Assert.Contains("MaxSizeInBytes", capped.Limit.Basis, StringComparison.Ordinal);

        var roomy = Size("roomy");
        Assert.False(roomy.Crossed);
        Assert.Equal(2 * Tb, roomy.Limit.Value);
        Assert.Contains("MaxSizeInBytes", roomy.Limit.Basis, StringComparison.Ordinal);

        /* A NULL pair is unknown: no finding, no pass, and the database stays in the assumption path. */
        Assert.DoesNotContain(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize && f.Subject == "unknown");
        Assert.Contains("unknown", Assert.Single(result.Assumptions, a => a.Key == "database_size_other_databases").Sentence, StringComparison.Ordinal);
    });

    [Fact]
    public Task AnObjectiveFromAnOlderRunIsNeverPairedWithNewerFilesThatCarryNone() => WithStoreAsync(async (c, cs, ct) =>
    {
        const string name = "size-objective-newer-files";
        var id = await RegisterAzureServerAsync(c, name, ct);

        /* Files newer than the objective: the older run stamped GP_Gen5_2 and 4 TB, the newest run's rows carry neither (a build before V343
           wrote them, or the stamp failed). The older objective is not carried forward onto the newer files: the limit is unknown. */
        await SeedFileAsync(c, ct, id, name, TimeSpan.FromHours(2), "drift", 0.5 * Tb, "GP_Gen5_2", FourTbBytes);
        await SeedFileAsync(c, ct, id, name, TimeSpan.FromHours(1), "drift", 2 * Tb, null, null);

        var result = await ReadAndJudgeAsync(cs, id, name, ct);
        Assert.DoesNotContain(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize && f.Subject == "drift");
        Assert.Contains("drift", Assert.Single(result.Assumptions, a => a.Key == "database_size_other_databases").Sentence, StringComparison.Ordinal);
    });

    [Fact]
    public Task AnObjectiveNewerThanOlderFilesIsPairedOnlyWithItsOwnRun_AfterAScaleUpAndAScaleDown() => WithStoreAsync(async (c, cs, ct) =>
    {
        const string name = "size-objective-resize";
        var id = await RegisterAzureServerAsync(c, name, ct);

        /* Scale-up: the older run was GP_Gen5_2 (1 TB) with 1 TB of files, the newest GP_Gen5_6 (1.5 TB) with 1.2 TB. The newest files are
           under the newest objective's row: not crossed, though they are over the OLD objective's row (a false crossing if paired). */
        await SeedFileAsync(c, ct, id, name, TimeSpan.FromHours(2), "up", 1 * Tb, "GP_Gen5_2", FourTbBytes);
        await SeedFileAsync(c, ct, id, name, TimeSpan.FromHours(1), "up", 1.2 * Tb, "GP_Gen5_6", FourTbBytes);

        /* Scale-down: the older run was GP_Gen5_8 (2 TB) with 1.8 TB, the newest GP_Gen5_2 (1 TB) with 1.1 TB. The newest files are over the
           newest objective's row: crossed, and the limit is the newest objective's 1 TB. */
        await SeedFileAsync(c, ct, id, name, TimeSpan.FromHours(2), "down", 1.8 * Tb, "GP_Gen5_8", FourTbBytes);
        await SeedFileAsync(c, ct, id, name, TimeSpan.FromHours(1), "down", 1.1 * Tb, "GP_Gen5_2", FourTbBytes);

        var result = await ReadAndJudgeAsync(cs, id, name, ct);
        var up = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize && f.Subject == "up");
        Assert.False(up.Crossed);
        Assert.Equal(1.5 * Tb, up.Limit.Value);
        var down = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize && f.Subject == "down");
        Assert.True(down.Crossed);
        Assert.Equal(1 * Tb, down.Limit.Value);
    });
}
