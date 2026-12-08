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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Darling rung V347 (#10935): <c>collect.server_properties.database_guid</c> and <c>collect.database_size_stats.database_guid</c>, two nullable
/// columns with no DEFAULT, the collectors' reads of them, and the stamps that write them onto the rows the COPY stores. A refused read
/// leaves the guid NULL and the run still stores its rows.
/// </summary>
[Collection("live-postgres")]
public sealed class DatabaseGuidFactsRungTests
{
    private const int RungVersion = 347;
    private static readonly DateTime AsOf = new(2026, 12, 7, 12, 0, 0, DateTimeKind.Utc);
    private static readonly Guid AppGuid = new("3c9d2e71-5a84-4b0f-a6c2-8e1f47b9d033");

    [Fact]
    public void TheRungIsRegisteredAtItsVersion()
    {
        var rung = PgMigrations.Scripts.Single(m => m.Version == RungVersion);
        Assert.Equal("database-guid-facts", rung.Name);
        Assert.Equal(DatabaseGuidFacts.MigrationSql, rung.Sql);
    }

    private static async Task WithStoreAsync(Func<NpgsqlConnection, string, CancellationToken, Task> body)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live V347 test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await body(connection, scratch.ConnectionString, ct);
    }

    [Fact]
    public Task BothColumnsExistAsNullableUuidsWithNoDefault() => WithStoreAsync(async (c, _, ct) =>
    {
        foreach (var table in new[] { "server_properties", "database_size_stats" })
        {
            await using var command = new NpgsqlCommand(
                "SELECT data_type, is_nullable, column_default FROM information_schema.columns WHERE table_schema = 'collect' AND table_name = $1 AND column_name = 'database_guid'",
                c);
            command.Parameters.AddWithValue(table);
            await using var reader = await command.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct), $"{table}.database_guid is missing");
            Assert.Equal("uuid", reader.GetString(0));
            Assert.Equal("YES", reader.GetString(1));
            Assert.True(reader.IsDBNull(2), $"{table}.database_guid has a default");
        }
    });

    /// <summary>The store one rung short, holding a row on each table: the rung applies again and both old rows read NULL.</summary>
    [Fact]
    public Task TheRungReappliesOverPreRungRows_AndTheOldRowsReadNull() => WithStoreAsync(async (c, _, ct) =>
    {
        await DarlingMcpTestData.ExecAsync(c, ct, "DROP VIEW IF EXISTS collect.v_database_size_stats");
        await DarlingMcpTestData.ExecAsync(c, ct, "ALTER TABLE collect.database_size_stats DROP COLUMN IF EXISTS database_guid");
        await DarlingMcpTestData.ExecAsync(c, ct, "ALTER TABLE collect.server_properties DROP COLUMN IF EXISTS database_guid");
        await DarlingMcpTestData.ExecAsync(c, ct, "CREATE OR REPLACE VIEW collect.v_database_size_stats AS SELECT * FROM collect.database_size_stats");
        await DarlingMcpTestData.ExecAsync(c, ct, "DELETE FROM darling_schema_version WHERE version >= 347");

        const string name = "database-guid-pre-rung";
        var id = ServerIdHelper.GetDeterministicHashCode(name);
        await DarlingMcpTestData.RegisterServerAsync(c, id, name, ct);
        var at = DarlingMcpTestData.Naive(AsOf.AddDays(-1));
        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO collect.database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_type_desc, file_name, total_size_mb, max_size_mb) VALUES ($1, $2, $3, $4, 'old', 1, 'ROWS', 'old_data', 100, -1)",
            CollectionIdGenerator.Next(), at, id, name);
        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO collect.server_properties (collection_id, collection_time, server_id, server_name, edition, engine_edition) VALUES ($1, $2, $3, $4, 'Azure SQL Database (General Purpose)', 5)",
            CollectionIdGenerator.Next(), at, id, name);

        Assert.Equal(PgMigrations.Scripts.Count(m => m.Version >= DatabaseGuidFacts.Version), await PgMigrations.MigrateAsync(c, ct));

        foreach (var table in new[] { "server_properties", "database_size_stats" })
        {
            await using var read = new NpgsqlCommand($"SELECT database_guid FROM collect.{table} WHERE server_id = $1", c);
            read.Parameters.AddWithValue(id);
            await using var rows = await read.ExecuteReaderAsync(ct);
            Assert.True(await rows.ReadAsync(ct), $"the pre-rung {table} row is gone");
            Assert.True(rows.IsDBNull(0), $"the pre-rung {table} row has a guid");
        }

        await using var view = new NpgsqlCommand("SELECT database_guid FROM collect.v_database_size_stats WHERE server_id = $1", c);
        view.Parameters.AddWithValue(id);
        Assert.IsType<DBNull>(await view.ExecuteScalarAsync(ct));
    });

    private static DataTable SizeTable(object? guid)
    {
        var types = new[]
        {
            typeof(string), typeof(int), typeof(int), typeof(string), typeof(string), typeof(string), typeof(decimal), typeof(decimal),
            typeof(decimal), typeof(decimal), typeof(string), typeof(int), typeof(string), typeof(string), typeof(decimal), typeof(decimal),
            typeof(bool), typeof(int), typeof(int), typeof(bool), typeof(string), typeof(long), typeof(Guid),
        };
        var values = new object?[]
        {
            "app", 5, 1, "ROWS", "app_data", "p", 100m, 50m, 1m, -1m, "FULL", null, "ONLINE", null, null, null, false, null, null, null, "GP_Gen5_2", 1024L, guid,
        };
        var table = new DataTable();
        for (var i = 0; i < types.Length; i++)
        {
            table.Columns.Add("c" + i.ToString(CultureInfo.InvariantCulture), types[i]);
        }

        table.Rows.Add(values.Select(static v => v ?? DBNull.Value).ToArray());
        return table;
    }

    /// <summary>The main statement's 22 columns: the guid is not among them, it comes from the supplemental query.</summary>
    private static DataTable PropertiesTable()
    {
        var types = new[]
        {
            typeof(string), typeof(string), typeof(string), typeof(string), typeof(string), typeof(int), typeof(int), typeof(int),
            typeof(long), typeof(int), typeof(int), typeof(bool), typeof(bool), typeof(string), typeof(DateTime), typeof(string),
            typeof(string), typeof(int), typeof(string), typeof(string), typeof(string), typeof(int),
        };
        var values = new object?[]
        {
            "srv", "Azure SQL Database (General Purpose)", "12.0.2000.8", "RTM", null, 5, 8, 1, 1024L, 1, 8, false, false, "GP_Gen5_8", null,
            null, "Standalone", 0, null, null, "app", null,
        };
        var table = new DataTable();
        for (var i = 0; i < types.Length; i++)
        {
            table.Columns.Add("c" + i.ToString(CultureInfo.InvariantCulture), types[i]);
        }

        table.Rows.Add(values.Select(static v => v ?? DBNull.Value).ToArray());
        return table;
    }

    /// <summary>The Azure SQL Database supplemental query's one column; NULL is a refused read, no row is a failed query.</summary>
    private static DataTable GuidTable(object? guid, bool failed = false)
    {
        var table = new DataTable();
        table.Columns.Add("database_guid", typeof(Guid));
        if (!failed)
        {
            table.Rows.Add(guid ?? DBNull.Value);
        }

        return table;
    }

    /// <summary>The main statement's read, then the supplemental guid read applied to it, the order the runner runs them in.</summary>
    private static async Task<List<ServerPropertiesCollector.Row>> ReadPropertiesAsync(CollectorContext context, object? guid, bool guidReadFailed, CancellationToken ct)
    {
        List<ServerPropertiesCollector.Row> rows;
        using (var reader = PropertiesTable().CreateDataReader())
        {
            rows = await ServerPropertiesCollector.Instance.ReadAsync(reader, context, ct);
        }

        using (var reader = GuidTable(guid, guidReadFailed).CreateDataReader())
        {
            await ServerPropertiesCollector.Instance.ApplySupplementalAsync(rows, reader, context, ct);
        }

        return rows;
    }

    private static CollectorContext AzureContext(int id, string name, DateTime at) => new()
    {
        ServerId = id, ServerName = name, CollectionTime = at, Deltas = new CollectorDeltaCalculator(),
        Target = new CollectorTargetInfo { IsAzureSqlDb = true },
    };

    /// <summary>
    /// The collectors' reads: the file rows carry the guid at ordinal 22, and the properties row takes it from the Azure SQL Database
    /// supplemental query. A refused read leaves the T-SQL variable NULL, so the column comes back NULL and the row is still read with the
    /// guid null; a failed supplemental (no row) leaves the properties guid null with every other column kept.
    /// </summary>
    [Fact]
    public async Task BothCollectorsRead_TheGuid_AndARefusedOrFailedReadIsNull()
    {
        var ct = TestContext.Current.CancellationToken;
        var context = AzureContext(1, "database-guid-read", AsOf);

        using (var reader = SizeTable(AppGuid).CreateDataReader())
        {
            Assert.Equal(AppGuid, Assert.Single(await DatabaseSizeStatsCollector.Instance.ReadAsync(reader, context, ct)).DatabaseGuid);
        }

        using (var reader = SizeTable(null).CreateDataReader())
        {
            var row = Assert.Single(await DatabaseSizeStatsCollector.Instance.ReadAsync(reader, context, ct));
            Assert.Null(row.DatabaseGuid);
            Assert.Equal("GP_Gen5_2", row.ServiceObjective);
        }

        Assert.Equal(AppGuid, Assert.Single(await ReadPropertiesAsync(context, AppGuid, false, ct)).DatabaseGuid);

        foreach (var failed in new[] { false, true })
        {
            var row = Assert.Single(await ReadPropertiesAsync(context, null, failed, ct));
            Assert.Null(row.DatabaseGuid);
            Assert.Equal("app", row.DatabaseName);
            Assert.Equal("GP_Gen5_8", row.ServiceObjective);
            Assert.Equal(8, row.VcoreCount);
            Assert.Equal("Azure SQL Database (General Purpose)", row.Edition);
        }
    }

    private static readonly MethodInfo WriteBatchMethod = typeof(DarlingCollectorRunner)
        .GetMethod("WriteBatchAsync", BindingFlags.NonPublic | BindingFlags.Instance)!;

    private static async Task<int> WriteAsync<TRow>(string cs, ICollectorDefinition<TRow> definition, List<TRow> rows, int id, string name, DateTime at, CancellationToken ct)
    {
        var deltas = new CollectorDeltaCalculator();
        await using var dataSource = NpgsqlDataSource.Create(cs);
        await using var c = await dataSource.OpenConnectionAsync(ct);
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
        var task = (Task)WriteBatchMethod.MakeGenericMethod(typeof(TRow)).Invoke(
            runner, new object?[] { c, definition, rows, server, at, context, ct })!;
        await task;
        return (int)task.GetType().GetProperty("Result")!.GetValue(task)!;
    }

    private static async Task<(long Rows, long WithGuid, long NullGuid)> CountAsync(NpgsqlConnection c, string table, int id, DateTime at, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            $"SELECT count(*), count(*) FILTER (WHERE database_guid = $3), count(*) FILTER (WHERE database_guid IS NULL) FROM collect.{table} WHERE server_id = $1 AND collection_time = $2", c);
        command.Parameters.AddWithValue(id);
        command.Parameters.AddWithValue(at);
        command.Parameters.AddWithValue(AppGuid);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        return (reader.GetInt64(0), reader.GetInt64(1), reader.GetInt64(2));
    }

    private static async Task<long> CountWhereAsync(NpgsqlConnection c, string table, string predicate, int id, DateTime at, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            $"SELECT count(*) FROM collect.{table} WHERE server_id = $1 AND collection_time = $2 AND {predicate}", c);
        command.Parameters.AddWithValue(id);
        command.Parameters.AddWithValue(at);
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }

    /// <summary>
    /// The runner's store write, from the collectors' read to the stored rows: a refused guid read (the column NULL) stores every row with the
    /// guid NULL and the write succeeds, as does a failed supplemental guid read on the properties row, and a guid that was read is stamped onto every row of its run. A guid that was read but whose stamp
    /// fails (a trigger refuses an UPDATE of database_guid on both tables) rolls back to the stamp's savepoint: the COPY's rows are kept with
    /// the guid NULL and the write still succeeds. The trigger fires only on the guid column, so the earlier stamps behind their own
    /// savepoints (V341's objective and max size, V343's host facts) are not refused, and every case checks that their values are kept
    /// (#10991).
    /// </summary>
    [Fact]
    public Task TheRunnersStoreWrite_StampsAReadGuid_AndARefusedReadStoresTheRowsWithTheGuidNull() => WithStoreAsync(async (c, cs, ct) =>
    {
        var ctx = TestContext.Current.CancellationToken;
        await DarlingMcpTestData.ExecAsync(c, ct,
            "CREATE OR REPLACE FUNCTION public.refuse_database_guid_stamp() RETURNS trigger LANGUAGE plpgsql AS $f$ BEGIN RAISE EXCEPTION 'database guid stamp refused'; END $f$");
        foreach (var (name, guid, stampFails, guidReadFailed) in new (string, Guid?, bool, bool)[]
        {
            ("database-guid-refused", null, false, false),
            ("database-guid-read-fails", null, false, true),
            ("database-guid-read", AppGuid, false, false),
            ("database-guid-stamp-fails", AppGuid, true, false),
        })
        {
            foreach (var table in new[] { "database_size_stats", "server_properties" })
            {
                await DarlingMcpTestData.ExecAsync(c, ct, stampFails
                    ? $"CREATE TRIGGER refuse_database_guid_stamp BEFORE UPDATE OF database_guid ON collect.{table} FOR EACH ROW EXECUTE FUNCTION public.refuse_database_guid_stamp()"
                    : $"DROP TRIGGER IF EXISTS refuse_database_guid_stamp ON collect.{table}");
            }

            var id = ServerIdHelper.GetDeterministicHashCode(name);
            var at = DarlingMcpTestData.Naive(AsOf.AddHours(-1));
            await DarlingMcpTestData.RegisterServerAsync(c, id, name, ct);
            var context = AzureContext(id, name, at);

            List<DatabaseSizeStatsCollector.Row> sizes;
            using (var reader = SizeTable((object?)guid).CreateDataReader())
            {
                sizes = await DatabaseSizeStatsCollector.Instance.ReadAsync(reader, context, ctx);
            }

            sizes.Add(sizes[0] with { FileId = 2, FileTypeDesc = "LOG", FileName = "app_log" });
            var properties = await ReadPropertiesAsync(context, guid, guidReadFailed, ctx);

            Assert.Equal(2, await WriteAsync(cs, DatabaseSizeStatsCollector.Instance, sizes, id, name, at, ct));
            Assert.Equal(1, await WriteAsync(cs, ServerPropertiesCollector.Instance, properties, id, name, at, ct));

            var stamped = guid is not null && !stampFails;
            var expectSize = stamped ? (2L, 2L, 0L) : (2L, 0L, 2L);
            var expectProperties = stamped ? (1L, 1L, 0L) : (1L, 0L, 1L);
            Assert.Equal(expectSize, await CountAsync(c, "database_size_stats", id, at, ct));
            Assert.Equal(expectProperties, await CountAsync(c, "server_properties", id, at, ct));
            // The objective and host-facts stamps run before the guid stamp, each behind its own savepoint, and keep their values whatever
            // the guid stamp does.
            Assert.True(2L == await CountWhereAsync(c, "database_size_stats", "service_objective = 'GP_Gen5_2' AND max_size_bytes = 1024", id, at, ct), $"{name}: the objective stamp is lost");
            Assert.True(1L == await CountWhereAsync(c, "server_properties", "database_name = 'app'", id, at, ct), $"{name}: the host-facts stamp is lost");
        }

        foreach (var table in new[] { "database_size_stats", "server_properties" })
        {
            await DarlingMcpTestData.ExecAsync(c, ct, $"DROP TRIGGER IF EXISTS refuse_database_guid_stamp ON collect.{table}");
        }
    });
}
