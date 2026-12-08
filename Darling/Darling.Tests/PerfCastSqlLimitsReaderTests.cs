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
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10526: the store reader that feeds the PerfCast SQL Server and edition limits engine, on seeded store rows, plus its engine
/// edition and edition text mapping.
/// </summary>
/* #1776 own-store: each live fact mints its own scratch database through ScratchPostgres and touches nothing on
   the shared one, so the class is not serialized against the live-postgres collection. */
public sealed class PerfCastSqlLimitsReaderTests
{
    private static readonly DateTime AsOf = new(2026, 11, 30, 12, 0, 0, DateTimeKind.Utc);

    private const string SqlServerName = "perfcast-limits-sql";
    private const string PostgresServerName = "perfcast-limits-pg";
    private const string NoPropertiesServerName = "perfcast-limits-new";
    private const string AzureServerName = "perfcast-limits-azure";
    private const string DtuServerName = "perfcast-limits-dtu";
    private const string BoundsServerName = "perfcast-limits-bounds";
    private const string StartServerName = "perfcast-limits-start";
    private const string ManagedInstanceServerName = "perfcast-limits-mi";

    private const int HoursBack = 24;

    private static readonly TimeSpan Second = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan Window = TimeSpan.FromHours(HoursBack);
    private static readonly TimeSpan FileWindow = TimeSpan.FromDays(DarlingSqlLimitsReader.FileSizeDaysBack);

    private const string PropertiesInsert = "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, engine_edition, cpu_count, socket_count, cores_per_socket) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)";
    private const string WorkersInsert = "INSERT INTO cpu_scheduler_stats (collection_id, collection_time, server_id, server_name, max_workers_count, total_current_workers_count, total_runnable_tasks_count, total_work_queue_count) VALUES ($1, $2, $3, $4, $5, $6, 0, 0)";
    private const string MemoryInsert = "INSERT INTO memory_stats (collection_id, collection_time, server_id, server_name, total_server_memory_mb, buffer_pool_mb) VALUES ($1, $2, $3, $4, $5, $6)";
    private const string FileInsert = "INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_type_desc, file_name, total_size_mb, max_size_mb) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)";

    private static int IdOf(string name) => ServerIdHelper.GetDeterministicHashCode(name);

    private static DateTime At(TimeSpan before) => DarlingMcpTestData.Naive(AsOf - before);

    private static async Task SeedAsync(NpgsqlConnection c, CancellationToken ct)
    {
        var id = IdOf(SqlServerName);
        await DarlingMcpTestData.RegisterServerAsync(c, id, SqlServerName, ct);
        await DarlingMcpTestData.RegisterServerAsync(c, IdOf(PostgresServerName), PostgresServerName, ct);
        await DarlingMcpTestData.RegisterServerAsync(c, IdOf(NoPropertiesServerName), NoPropertiesServerName, ct);
        await DarlingMcpTestData.ExecAsync(c, ct, "UPDATE servers SET engine_kind = 'postgres' WHERE server_id = $1", IdOf(PostgresServerName));

        /* Azure SQL Database: the stored cpu_count is the schedulers it sees (4), the vCores it is given are 2, and a DTU objective names none. */
        await DarlingMcpTestData.RegisterServerAsync(c, IdOf(AzureServerName), AzureServerName, ct);
        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, service_objective, engine_edition, cpu_count, vcore_count) VALUES ($1, $2, $3, $4, 'Azure SQL Database (General Purpose)', 'GP_S_Gen5_2', 5, 4, 2)",
            CollectionIdGenerator.Next(), At(TimeSpan.FromHours(2)), IdOf(AzureServerName), AzureServerName);
        await DarlingMcpTestData.RegisterServerAsync(c, IdOf(DtuServerName), DtuServerName, ct);
        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, service_objective, engine_edition, cpu_count, vcore_count) VALUES ($1, $2, $3, $4, 'Azure SQL Database (Standard)', 'S3', 5, 4, NULL)",
            CollectionIdGenerator.Next(), At(TimeSpan.FromHours(2)), IdOf(DtuServerName), DtuServerName);

        /* An older row, the newest at or before as_of, and one after as_of: the reader takes the middle one. */
        foreach (var (before, edition, version, engine, cpus, sockets, perSocket) in new (TimeSpan, string, string, int, int, int, int)[]
        {
            (TimeSpan.FromDays(3), "Express Edition (64-bit)", "15.0.2000.5", 4, 4, 1, 4),
            (TimeSpan.FromHours(2), "Standard Edition (64-bit)", "16.0.4135.4", 2, 32, 2, 16),
            (TimeSpan.FromHours(-1), "Enterprise Edition: Core-based Licensing (64-bit)", "17.0.1000.7", 3, 64, 2, 32),
        })
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, engine_edition, cpu_count, physical_memory_mb, socket_count, cores_per_socket) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 262144, $9, $10)",
                CollectionIdGenerator.Next(), At(before), id, SqlServerName, edition, version, engine, cpus, sockets, perSocket);
        }

        /* Worker samples: one before the 24-hour window, three inside it, and the one with a max_workers_count of 0 is left out. */
        foreach (var (before, current, max, queue) in new (TimeSpan, int, int, int?)[]
        {
            (TimeSpan.FromHours(30), 900, 2000, 0),
            (TimeSpan.FromHours(3), 300, 1000, 0),
            (TimeSpan.FromHours(2), 500, 0, 4),
            (TimeSpan.FromMinutes(90), 400, 1000, null),
            (TimeSpan.FromHours(1), 450, 1000, 2),
        })
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO cpu_scheduler_stats (collection_id, collection_time, server_id, server_name, max_workers_count, total_current_workers_count, total_runnable_tasks_count, total_work_queue_count) VALUES ($1, $2, $3, $4, $5, $6, 0, $7)",
                CollectionIdGenerator.Next(), At(before), id, SqlServerName, max, current, queue);
        }

        /* The newest memory row has no buffer pool size, so the reader takes the newest row that has one. */
        foreach (var (before, total, bufferPool) in new (TimeSpan, int, int?)[]
        {
            (TimeSpan.FromHours(5), 100000, 90000),
            (TimeSpan.FromHours(1), 140000, 131072),
            (TimeSpan.FromMinutes(30), 150000, null),
        })
        {
            await DarlingMcpTestData.ExecAsync(c, ct, MemoryInsert,
                CollectionIdGenerator.Next(), At(before), id, SqlServerName, total, bufferPool);
        }

        /* An older file snapshot, the newest one, and a newer volume-only row that carries no file. */
        const string fileSql = "INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_type_desc, file_name, total_size_mb, max_size_mb) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)";
        await DarlingMcpTestData.ExecAsync(c, ct, fileSql, CollectionIdGenerator.Next(), At(TimeSpan.FromDays(2)), id, SqlServerName, "Sales", 1, "ROWS", "Sales_old", 500m, -1m);
        foreach (var (db, fileId, type, file, size, max) in new (string, int, string, string, decimal, decimal)[]
        {
            ("Sales", 1, "ROWS", "Sales_data", 1000m, -1m),
            ("Sales", 2, "LOG", "Sales_log", 200m, 2097152m),
            ("Archive", 1, "ROWS", "Archive_data", 500m, 1000m),
        })
        {
            await DarlingMcpTestData.ExecAsync(c, ct, fileSql, CollectionIdGenerator.Next(), At(TimeSpan.FromHours(1)), id, SqlServerName, db, fileId, type, file, size, max);
        }

        /* In the newest snapshot: a FILEGROWTH 0 file with an unlimited max size, a percent growth file at 0%, one at 10%, and a FILESTREAM
           container as the collector writes it, with a growth of 0 and no used space. */
        foreach (var (db, fileId, type, file, size, used, growthMb, isPercent, growthPct) in new (string, int, string, string, decimal, decimal?, decimal?, bool?, int?)[]
        {
            ("Sales", 3, "ROWS", "Sales_fixed", 300m, 297m, 0m, false, null),
            ("Archive", 2, "ROWS", "Archive_pct", 100m, 50m, null, true, 0),
            ("Archive", 3, "ROWS", "Archive_ten", 100m, 50m, null, true, 10),
            ("Sales", 4, "FILESTREAM", "Sales_fs", 5000m, null, 0m, false, null),
        })
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_type_desc, file_name, total_size_mb, max_size_mb, used_size_mb, auto_growth_mb, is_percent_growth, growth_pct) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, -1, $10, $11, $12, $13)",
                CollectionIdGenerator.Next(), At(TimeSpan.FromHours(1)), id, SqlServerName, db, fileId, type, file, size, used, growthMb, isPercent, growthPct);
        }
        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, volume_mount_point, volume_total_mb, volume_free_mb) VALUES ($1, $2, $3, $4, 'D:\\', 800000, 400000)",
            CollectionIdGenerator.Next(), At(TimeSpan.FromMinutes(30)), id, SqlServerName);

        await SeedBoundsAsync(c, ct);
        await SeedManagedInstanceAsync(c, ct);

        /* One identity column scanned twice in the identity window, so get_identity_capacity's read has a rate and a projection. */
        foreach (var (before, last) in new (TimeSpan, string)[] { (TimeSpan.FromDays(4), "1900000000"), (TimeSpan.FromHours(2), "2000000000") })
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO collect.identity_capacity (collection_id, collection_time, server_id, server_name, database_name) VALUES ($1, $2, $3, $4, 'Sales')",
                CollectionIdGenerator.Next(), At(before), id, SqlServerName);
            await DarlingMcpTestData.ExecAsync(c, ct, @"
INSERT INTO collect.identity_capacity
(collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, column_name, data_type, type_precision, last_value, seed_value, increment_value, percent_used)
VALUES ($1, $2, $3, $4, 'Sales', 'dbo', 'Orders', 'Id', 'int', 10, $5::numeric, 1::numeric, 1::numeric, $6)",
                CollectionIdGenerator.Next(), At(before), id, SqlServerName, last, double.Parse(last, System.Globalization.CultureInfo.InvariantCulture) / int.MaxValue * 100.0);
        }
    }

    /* Rows at each window bound: one just outside it, and one exactly at as_of and at the window start. */
    private static async Task SeedBoundsAsync(NpgsqlConnection c, CancellationToken ct)
    {
        var bounds = IdOf(BoundsServerName);
        await DarlingMcpTestData.RegisterServerAsync(c, bounds, BoundsServerName, ct);
        await DarlingMcpTestData.ExecAsync(c, ct, PropertiesInsert,
            CollectionIdGenerator.Next(), At(TimeSpan.Zero), bounds, BoundsServerName, "Standard Edition (64-bit)", "16.0.4135.4", 2, 32, 8, 4);
        await DarlingMcpTestData.ExecAsync(c, ct, PropertiesInsert,
            CollectionIdGenerator.Next(), At(-Second), bounds, BoundsServerName, "Enterprise Edition: Core-based Licensing (64-bit)", "17.0.1000.7", 3, 64, 2, 32);
        foreach (var (before, current, max) in new (TimeSpan, int, int)[]
        {
            (Window + Second, 900, 2000),
            (Window, 800, 2000),
            (Window - Second, 100, 1000),
            (TimeSpan.Zero, 200, 1000),
            (-Second, 950, 2000),
        })
        {
            await DarlingMcpTestData.ExecAsync(c, ct, WorkersInsert, CollectionIdGenerator.Next(), At(before), bounds, BoundsServerName, max, current);
        }

        await DarlingMcpTestData.ExecAsync(c, ct, MemoryInsert, CollectionIdGenerator.Next(), At(TimeSpan.Zero), bounds, BoundsServerName, 3000, 2048);
        await DarlingMcpTestData.ExecAsync(c, ct, MemoryInsert, CollectionIdGenerator.Next(), At(-Second), bounds, BoundsServerName, 5000, 4096);
        await DarlingMcpTestData.ExecAsync(c, ct, FileInsert,
            CollectionIdGenerator.Next(), At(TimeSpan.Zero), bounds, BoundsServerName, "Bounds", 1, "ROWS", "Bounds_at", 100m, -1m);
        await DarlingMcpTestData.ExecAsync(c, ct, FileInsert,
            CollectionIdGenerator.Next(), At(-Second), bounds, BoundsServerName, "Bounds", 1, "ROWS", "Bounds_after", 100m, -1m);

        var start = IdOf(StartServerName);
        await DarlingMcpTestData.RegisterServerAsync(c, start, StartServerName, ct);
        await DarlingMcpTestData.ExecAsync(c, ct, PropertiesInsert,
            CollectionIdGenerator.Next(), At(TimeSpan.FromDays(30)), start, StartServerName, "Standard Edition (64-bit)", "16.0.4135.4", 2, 8, 1, 8);
        await DarlingMcpTestData.ExecAsync(c, ct, MemoryInsert, CollectionIdGenerator.Next(), At(Window), start, StartServerName, 2000, 1024);
        await DarlingMcpTestData.ExecAsync(c, ct, MemoryInsert, CollectionIdGenerator.Next(), At(Window + Second), start, StartServerName, 2000, 1000);
        await DarlingMcpTestData.ExecAsync(c, ct, FileInsert,
            CollectionIdGenerator.Next(), At(FileWindow), start, StartServerName, "Start", 1, "ROWS", "Start_edge", 100m, -1m);
        await DarlingMcpTestData.ExecAsync(c, ct, FileInsert,
            CollectionIdGenerator.Next(), At(FileWindow + Second), start, StartServerName, "Start", 1, "ROWS", "Start_older", 100m, -1m);
    }

    /* An Azure SQL Managed Instance: the store records "SQL Azure" and no service tier. */
    private static async Task SeedManagedInstanceAsync(NpgsqlConnection c, CancellationToken ct)
    {
        var mi = IdOf(ManagedInstanceServerName);
        await DarlingMcpTestData.RegisterServerAsync(c, mi, ManagedInstanceServerName, ct);
        await DarlingMcpTestData.ExecAsync(c, ct, PropertiesInsert,
            CollectionIdGenerator.Next(), At(TimeSpan.FromHours(2)), mi, ManagedInstanceServerName, "SQL Azure", "12.0.2000.8", 8, 8, 1, 8);
        await DarlingMcpTestData.ExecAsync(c, ct, MemoryInsert, CollectionIdGenerator.Next(), At(TimeSpan.FromHours(1)), mi, ManagedInstanceServerName, 60000, 50000);
        await DarlingMcpTestData.ExecAsync(c, ct, FileInsert,
            CollectionIdGenerator.Next(), At(TimeSpan.FromHours(1)), mi, ManagedInstanceServerName, "App", 1, "ROWS", "App_data", 20000m, -1m);
    }

    private static async Task WithStoreAsync(Func<NpgsqlDataSource, CancellationToken, Task> body)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live PerfCast limits reader test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await SeedAsync(connection, ct);
        }
        await using var ds = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(ds, ct);
    }

    [Fact]
    public Task DatabasesOnStaggeredStampsAreEachReadFromTheirOwnLatestCollection() => WithStoreAsync(async (ds, ct) =>
    {
        /* A size run mid-sweep: Alpha committed at the new stamp, Beta still holds the one before, and Gone was last collected 4 days
           before the newest stamp (dropped). Express caps each database at 10 GB, so both databases get a database size finding. */
        const string name = "perfcast-limits-stagger";
        var id = IdOf(name);
        await using (var c = await ds.OpenConnectionAsync(ct))
        {
            await DarlingMcpTestData.RegisterServerAsync(c, id, name, ct);
            await DarlingMcpTestData.ExecAsync(c, ct, PropertiesInsert,
                CollectionIdGenerator.Next(), At(TimeSpan.FromHours(2)), id, name, "Express Edition (64-bit)", "16.0.4135.4", 4, 4, 1, 4);
            foreach (var (before, db, fileId, file, size) in new (TimeSpan, string, int, string, decimal)[]
            {
                (TimeSpan.FromMinutes(70), "Alpha", 1, "Alpha_old", 900m),
                (TimeSpan.FromMinutes(10), "Alpha", 1, "Alpha_data", 1000m),
                (TimeSpan.FromMinutes(70), "Beta", 1, "Beta_data", 2000m),
                (TimeSpan.FromDays(4) + TimeSpan.FromMinutes(10), "Gone", 1, "Gone_data", 3000m),
            })
            {
                await DarlingMcpTestData.ExecAsync(c, ct, FileInsert, CollectionIdGenerator.Next(), At(before), id, name, db, fileId, "ROWS", file, size, -1m);
            }
        }

        var facts = await DarlingSqlLimitsReader.ReadAsync(ds, id, name, AsOf, HoursBack, cancellationToken: ct);

        Assert.Equal(new[] { "Alpha_data", "Beta_data" }, facts.Files.Select(f => f.FileName).ToArray());
        Assert.Equal((DateTime?)AsOf.AddMinutes(-10), facts.FilesCollectedAtUtc);
        var result = SqlLimitsEngine.Evaluate(facts.ToRequest(1, queriesCheckPassed: true, coresNeeded: null)!);
        Assert.Equal(new[] { "Alpha Alpha_data", "Beta Beta_data" }, result.Findings.Where(f => f.Kind == SqlLimitKind.FileSize).Select(f => f.Subject).Order(StringComparer.Ordinal).ToArray());
        Assert.Equal(new[] { "Alpha", "Beta" }, result.Findings.Where(f => f.Kind == SqlLimitKind.DatabaseSize).Select(f => f.Subject).Order(StringComparer.Ordinal).ToArray());
    });

    [Fact]
    public Task AnOfflineDatabaseIsCountedFromTheDatabaseStatesInventory() => WithStoreAsync(async (ds, ct) =>
    {
        /* The size collector reads ONLINE databases only, so Offline has no file rows. The database_states snapshot names both. */
        const string name = "perfcast-limits-offline";
        var id = IdOf(name);
        await using (var c = await ds.OpenConnectionAsync(ct))
        {
            await DarlingMcpTestData.RegisterServerAsync(c, id, name, ct);
            await DarlingMcpTestData.ExecAsync(c, ct, PropertiesInsert,
                CollectionIdGenerator.Next(), At(TimeSpan.FromHours(2)), id, name, "Standard Edition (64-bit)", "16.0.4135.4", 2, 8, 1, 8);
            await DarlingMcpTestData.ExecAsync(c, ct, FileInsert,
                CollectionIdGenerator.Next(), At(TimeSpan.FromMinutes(10)), id, name, "Online", 1, "ROWS", "Online_data", 1000m, -1m);
            foreach (var (db, state) in new[] { ("Online", "ONLINE"), ("Offline", "OFFLINE") })
            {
                await DarlingMcpTestData.ExecAsync(c, ct,
                    "INSERT INTO collect.database_states (collection_id, collection_time, server_id, server_name, database_name, state_desc) VALUES ($1, $2, $3, $4, $5, $6)",
                    CollectionIdGenerator.Next(), At(TimeSpan.FromMinutes(5)), id, name, db, state);
            }
        }

        var facts = await DarlingSqlLimitsReader.ReadAsync(ds, id, name, AsOf, HoursBack, cancellationToken: ct);
        Assert.Equal((int?)2, facts.DatabaseCount);
        Assert.False(facts.DatabaseCountIsLowerBound);
        var dbs = Assert.Single(SqlLimitsEngine.Evaluate(facts.ToRequest(1, queriesCheckPassed: true, coresNeeded: null)!).Findings,
            f => f.Kind == SqlLimitKind.DatabasesPerInstance);
        Assert.Equal(2d, dbs.Used);
        Assert.False(dbs.Crossed);

        /* With no database_states snapshot the count from the file rows is a lower bound, and no verdict is given. */
        var bare = await DarlingSqlLimitsReader.ReadAsync(ds, IdOf(SqlServerName), SqlServerName, AsOf, HoursBack, cancellationToken: ct);
        Assert.True(bare.DatabaseCountIsLowerBound);
        var bareResult = SqlLimitsEngine.Evaluate(bare.ToRequest(1, queriesCheckPassed: true, coresNeeded: null)!);
        Assert.DoesNotContain(bareResult.Findings, f => f.Kind == SqlLimitKind.DatabasesPerInstance);
        Assert.StartsWith("At least 2 databases are on the instance", Assert.Single(bareResult.Assumptions, a => a.Key == "databases_count_lower_bound").Sentence);
    });

    private const string OnlineStateInsert = "INSERT INTO collect.database_states (collection_id, collection_time, server_id, server_name, database_name, state_desc) VALUES ($1, $2, $3, $4, $5, 'ONLINE')";

    /* #10651: one Express server (a 10 GB database cap, so each database read gets a database size finding) with one data file per
       database collected at the time given, and, when snapshot is set, a database_states snapshot at that time listing the databases given. */
    private static async Task<SqlLimitsStoreFacts> ReadDropShapeAsync(
        NpgsqlDataSource ds, string name, (string Db, TimeSpan Before)[] files, TimeSpan? snapshot, string[] listed, CancellationToken ct)
    {
        var id = IdOf(name);
        await using (var c = await ds.OpenConnectionAsync(ct))
        {
            await DarlingMcpTestData.RegisterServerAsync(c, id, name, ct);
            await DarlingMcpTestData.ExecAsync(c, ct, PropertiesInsert,
                CollectionIdGenerator.Next(), At(TimeSpan.FromHours(2)), id, name, "Express Edition (64-bit)", "16.0.4135.4", 4, 4, 1, 4);
            foreach (var (db, before) in files)
            {
                await DarlingMcpTestData.ExecAsync(c, ct, FileInsert, CollectionIdGenerator.Next(), At(before), id, name, db, 1, "ROWS", db + "_data", 1000m, -1m);
            }

            if (snapshot is { } taken)
            {
                foreach (var db in listed)
                {
                    await DarlingMcpTestData.ExecAsync(c, ct, OnlineStateInsert, CollectionIdGenerator.Next(), At(taken), id, name, db);
                }
            }
        }

        return await DarlingSqlLimitsReader.ReadAsync(ds, id, name, AsOf, HoursBack, cancellationToken: ct);
    }

    [Fact]
    public Task ADatabaseANewerStatesSnapshotNoLongerListsIsNotCountedAndGetsNoFileFinding() => WithStoreAsync(async (ds, ct) =>
    {
        /* #10651: Kept was collected 10 minutes before as_of and Gone a day before, both within 3 days of the newest collection, and the
           snapshot 5 minutes before as_of lists Kept only: Gone was dropped after its last collection. */
        var facts = await ReadDropShapeAsync(ds, "perfcast-limits-dropped",
            [("Kept", TimeSpan.FromMinutes(10)), ("Gone", TimeSpan.FromDays(1))], TimeSpan.FromMinutes(5), ["Kept"], ct);

        Assert.Equal((int?)1, facts.DatabaseCount);
        Assert.False(facts.DatabaseCountIsLowerBound);
        Assert.Equal(new[] { "Kept_data" }, facts.Files.Select(f => f.FileName).ToArray());
        Assert.Equal((DateTime?)AsOf.AddMinutes(-10), facts.FilesCollectedAtUtc);
        var result = SqlLimitsEngine.Evaluate(facts.ToRequest(1, queriesCheckPassed: true, coresNeeded: null)!);
        Assert.DoesNotContain(result.Findings, f => f.Subject.StartsWith("Gone", StringComparison.Ordinal));
        Assert.Contains(result.Findings, f => f.Kind == SqlLimitKind.FileSize && f.Subject == "Kept Kept_data");
        Assert.Contains(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize && f.Subject == "Kept");
        Assert.Equal(1d, Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabasesPerInstance).Used);

        /* With no database_states snapshot nothing says Gone was dropped: both databases still count, as a lower bound. */
        var bare = await ReadDropShapeAsync(ds, "perfcast-limits-dropped-bare",
            [("Kept", TimeSpan.FromMinutes(10)), ("Gone", TimeSpan.FromDays(1))], null, [], ct);
        Assert.Equal((int?)2, bare.DatabaseCount);
        Assert.True(bare.DatabaseCountIsLowerBound);
        Assert.Equal(new[] { "Gone_data", "Kept_data" }, bare.Files.Select(f => f.FileName).Order(StringComparer.Ordinal).ToArray());
    });

    [Fact]
    public Task ACollectionAtTheSnapshotsOwnTimeIsLeftOutAndOneAfterItIsKept() => WithStoreAsync(async (ds, ct) =>
    {
        /* #10651: the snapshot 5 minutes before as_of lists Kept only. Edge was collected at the snapshot's own time, which is not newer,
           so it is left out, as the identity read leaves out a scan marker stamped at the snapshot's time. Fresh was collected a minute
           after the snapshot, so it may have been created since, and it stays. */
        var facts = await ReadDropShapeAsync(ds, "perfcast-limits-dropped-edge",
            [("Kept", TimeSpan.FromMinutes(10)), ("Edge", TimeSpan.FromMinutes(5)), ("Fresh", TimeSpan.FromMinutes(4))], TimeSpan.FromMinutes(5), ["Kept"], ct);

        Assert.Equal(new[] { "Fresh_data", "Kept_data" }, facts.Files.Select(f => f.FileName).Order(StringComparer.Ordinal).ToArray());
        Assert.Equal((int?)2, facts.DatabaseCount);
        Assert.Equal((DateTime?)AsOf.AddMinutes(-4), facts.FilesCollectedAtUtc);

        /* The files' time is the newest of the files kept: Late, last collected after Kept and then dropped, does not set it. */
        var late = await ReadDropShapeAsync(ds, "perfcast-limits-dropped-late",
            [("Kept", TimeSpan.FromMinutes(10)), ("Late", TimeSpan.FromMinutes(6))], TimeSpan.FromMinutes(5), ["Kept"], ct);
        Assert.Equal(new[] { "Kept_data" }, late.Files.Select(f => f.FileName).ToArray());
        Assert.Equal((DateTime?)AsOf.AddMinutes(-10), late.FilesCollectedAtUtc);
    });

    [Fact]
    public Task ADroppedDatabasesNewerCollectionDoesNotHideTheDatabasesThatRemain() => WithStoreAsync(async (ds, ct) =>
    {
        /* #10651: Gone was collected an hour before as_of and then dropped (the snapshot 5 minutes before as_of lists Kept only). Kept
           was last collected 5 days before as_of, more than 3 days before Gone. The recent-sample rule anchors on the databases that
           remain, so Kept stays, and Gone's rows are left out as a dropped database's. */
        var facts = await ReadDropShapeAsync(ds, "perfcast-limits-dropped-hides",
            [("Kept", TimeSpan.FromDays(5)), ("Gone", TimeSpan.FromHours(1))], TimeSpan.FromMinutes(5), ["Kept"], ct);

        Assert.Equal(new[] { "Kept_data" }, facts.Files.Select(f => f.FileName).ToArray());
        Assert.Equal((DateTime?)AsOf.AddDays(-5), facts.FilesCollectedAtUtc);
        Assert.Equal((int?)1, facts.DatabaseCount);
        Assert.True(facts.FilesLeftOutAsDropped);
        var result = SqlLimitsEngine.Evaluate(facts.ToRequest(1, queriesCheckPassed: true, coresNeeded: null)!);
        Assert.Contains(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize && f.Subject == "Kept");
        Assert.DoesNotContain(result.Assumptions, a => a.Key == "files_not_collected");

        /* The rule still leaves out a listed database more than 3 days older than the newest of those that remain. */
        var stale = await ReadDropShapeAsync(ds, "perfcast-limits-dropped-stale",
            [("Kept", TimeSpan.FromMinutes(10)), ("Old", TimeSpan.FromDays(5)), ("Gone", TimeSpan.FromHours(1))], TimeSpan.FromMinutes(5), ["Kept", "Old"], ct);
        Assert.Equal(new[] { "Kept_data" }, stale.Files.Select(f => f.FileName).ToArray());
        Assert.Equal((DateTime?)AsOf.AddMinutes(-10), stale.FilesCollectedAtUtc);

        /* With no database left out, the flag is false. */
        var none = await ReadDropShapeAsync(ds, "perfcast-limits-dropped-none",
            [("Kept", TimeSpan.FromMinutes(10))], TimeSpan.FromMinutes(5), ["Kept"], ct);
        Assert.False(none.FilesLeftOutAsDropped);
    });

    [Fact]
    public Task EveryFileRowADroppedDatabasesLeavesNoFilesAndSaysSo() => WithStoreAsync(async (ds, ct) =>
    {
        /* #10651: the only file rows are Gone's, and the snapshot no longer lists it. No file is kept, and the facts say rows were left
           out as a dropped database's, which the limits section's database_not_in_files reads (HeadroomLimitsSectionTests). */
        var facts = await ReadDropShapeAsync(ds, "perfcast-limits-dropped-all",
            [("Gone", TimeSpan.FromHours(1))], TimeSpan.FromMinutes(5), ["Kept"], ct);

        Assert.Empty(facts.Files);
        Assert.Null(facts.FilesCollectedAtUtc);
        Assert.True(facts.FilesLeftOutAsDropped);
        Assert.Equal((int?)1, facts.DatabaseCount);
    });

    [Fact]
    public Task AnAzureObjectiveIsComparedWithItsOwnDatabasesFiles_NotAnotherDatabasesNewerOnes() => WithStoreAsync(async (ds, ct) =>
    {
        /* #10651: the objective row (BC_DC_16, 3 TB, read in AppDb) is 2 hours before as_of. AppDb's files, 3.5 TB, were collected 3
           hours before as_of, so they were sized under that objective or an older one. OtherDb's files are 1 hour before as_of, newer
           than the objective, which says nothing about AppDb. The crossing is reported. */
        const string name = "sqllimits-azure-own-db";
        await using (var c = await ds.OpenConnectionAsync(ct))
        {
            await DarlingMcpTestData.RegisterServerAsync(c, IdOf(name), name, ct);
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, service_objective, engine_edition, cpu_count, vcore_count, database_name) VALUES ($1, $2, $3, $4, 'Azure SQL Database (Business Critical)', 'BC_DC_16', 5, 16, 16, 'AppDb')",
                CollectionIdGenerator.Next(), At(TimeSpan.FromHours(2)), IdOf(name), name);
            await DarlingMcpTestData.ExecAsync(c, ct, FileInsert,
                CollectionIdGenerator.Next(), At(TimeSpan.FromHours(3)), IdOf(name), name, "AppDb", 1, "ROWS", "AppDb_data", 3.5 * 1024d * 1024d, -1d);
            await DarlingMcpTestData.ExecAsync(c, ct, FileInsert,
                CollectionIdGenerator.Next(), At(TimeSpan.FromHours(1)), IdOf(name), name, "OtherDb", 1, "ROWS", "OtherDb_data", 1024d, -1d);
        }

        var facts = await DarlingSqlLimitsReader.ReadAsync(ds, IdOf(name), name, AsOf, HoursBack, cancellationToken: ct);
        Assert.Equal((DateTime?)AsOf.AddHours(-1), facts.FilesCollectedAtUtc);
        Assert.False(facts.Edition?.ObjectiveOlderThanFiles);
        var result = SqlLimitsEngine.Evaluate(facts.ToRequest(1, true, null)!);
        var size = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize);
        Assert.Equal("AppDb", size.Subject);
        Assert.True(size.Crossed);
        Assert.DoesNotContain(result.Assumptions, a => a.Key == "database_size_objective_unverified");
    });

    [Fact]
    public Task ASqlServerIsReadFromTheNewestRowsAtOrBeforeAsOf_AndFeedsTheEngine() => WithStoreAsync(async (ds, ct) =>
    {
        var facts = await DarlingSqlLimitsReader.ReadAsync(ds, IdOf(SqlServerName), SqlServerName, AsOf, HoursBack, cancellationToken: ct);

        Assert.Equal(DarlingSqlLimitsReader.StatusOk, facts.Status);
        Assert.Null(facts.Reason);
        Assert.Equal(new SqlServerEditionInfo(PerfCastPlatform.SqlServer, 16, "Standard Edition (64-bit)", 2, null), facts.Edition);
        Assert.Equal((int?)2, facts.EngineEdition);
        Assert.Equal((int?)32, facts.CpuCount);
        Assert.Equal((double?)131072, facts.BufferPoolMb);
        Assert.Equal((DateTime?)AsOf.AddHours(-2), facts.PropertiesCollectedAtUtc);
        Assert.Equal((DateTime?)AsOf.AddHours(-1), facts.MemoryCollectedAtUtc);
        Assert.Equal((DateTime?)AsOf.AddHours(-1), facts.FilesCollectedAtUtc);

        /* A row with no work queue keeps a null queue: it was not collected, which is not a queue of 0. */
        Assert.Equal(new (int, int, int?)[] { (300, 1000, 0), (400, 1000, null), (450, 1000, 2) }, facts.WorkerSamples.Select(w => (w.CurrentWorkers, w.MaxWorkers, w.WorkQueueCount)).ToArray());
        Assert.Equal(AsOf.AddHours(-1), facts.WorkerSamples[^1].SampleTimeUtc);

        Assert.Equal(new[] { "Archive_data", "Archive_pct", "Archive_ten", "Sales_data", "Sales_fixed", "Sales_fs", "Sales_log" }, facts.Files.Select(f => f.FileName).ToArray());

        /* A growth increment of 0 is growth disabled whatever the max size, a NULL increment is not, and the used space is read. */
        Assert.Equal(new[] { "Archive_pct", "Sales_fixed", "Sales_fs" }, facts.Files.Where(f => f.GrowthDisabled).Select(f => f.FileName).ToArray());
        Assert.Equal((double?)297, facts.Files.Single(f => f.FileName == "Sales_fixed").UsedSizeMb);
        Assert.Null(facts.Files.Single(f => f.FileName == "Sales_data").UsedSizeMb);
        Assert.Equal(new[] { "Sales_fs" }, facts.Files.Where(f => f.IsFilestream).Select(f => f.FileName).ToArray());
        Assert.True(facts.Files.Single(f => f.FileName == "Sales_log").IsLog);
        Assert.False(facts.Files.Single(f => f.FileName == "Sales_data").IsLog);
        Assert.Equal((double?)1000, facts.Files.Single(f => f.FileName == "Archive_data").MaxSizeMb);
        Assert.Equal(200d, facts.Files.Single(f => f.FileName == "Sales_log").SizeMb);
        Assert.Equal((int?)2, facts.DatabaseCount);

        /* The identity link carries get_identity_capacity's own figures for the column. */
        var read = await DarlingIdentityCapacityReader.ReadAsync(
            ds, IdOf(SqlServerName), DatabaseFilter.All, DarlingMcpTestData.Naive(AsOf.AddHours(-DarlingSqlLimitsReader.IdentityHoursBack)),
            DarlingMcpTestData.Naive(AsOf), cancellationToken: ct);
        var column = Assert.Single(read.Columns);
        var link = Assert.Single(facts.IdentityColumns);
        Assert.Equal(("Sales", "dbo", "Orders", "Id"), (link.DatabaseName, link.SchemaName, link.TableName, link.ColumnName));
        Assert.Equal(column.PercentUsed!.Value, link.PercentUsed);
        Assert.False(link.AtLimit);
        Assert.Equal(AsOf.AddHours(-2), link.CapturedAtUtc);

        /* 100,000,000 values in 3 days 22 hours, with 147,483,647 left below the int maximum, run out 5.776 days after the scan. */
        var expected = new DateTime(2026, 12, 6, 4, 38, 4, 661, DateTimeKind.Utc);
        Assert.InRange(link.ProjectedExhaustionUtc!.Value, expected.AddSeconds(-1), expected.AddSeconds(1));

        /* The facts feed the engine: SQL Server 2022 Standard can use 24 cores. */
        var request = facts.ToRequest(1.6, queriesCheckPassed: true, coresNeeded: 30);
        Assert.NotNull(request);
        var result = SqlLimitsEngine.Evaluate(request!);
        Assert.Equal((int?)24, result.EditionRow?.MaxCores);
        var cores = result.Findings.Where(f => f.Kind == SqlLimitKind.EditionCores).ToList();
        Assert.Contains(cores, f => f.Crossed && f.Sentence.Contains("this edition can use 24", StringComparison.Ordinal));
        Assert.Contains(cores, f => f.Subject == "cores today" && f.Crossed && f.Sentence == "This server has 32 cores, and this edition can use 24.");
        Assert.Contains(result.Findings, f => f.Kind == SqlLimitKind.IdentityColumn && f.ReachedAtUtc == link.ProjectedExhaustionUtc);

        /* The FILESTREAM container is not judged as a growth disabled data file, and the other files still are. */
        var files = result.Findings.Where(f => f.Kind == SqlLimitKind.FileSize).Select(f => f.Subject).ToList();
        Assert.DoesNotContain("Sales Sales_fs", files);
        Assert.Contains("Sales Sales_fixed", files);
        Assert.Single(result.Assumptions, a => a.Key == "file_filestream_not_checked");
    });

    [Fact]
    public Task EveryWindowTakesRowsAtAsOfAndLeavesOutRowsAtOrBeforeItsStart() => WithStoreAsync(async (ds, ct) =>
    {
        var bounds = await DarlingSqlLimitsReader.ReadAsync(ds, IdOf(BoundsServerName), BoundsServerName, AsOf, HoursBack, cancellationToken: ct);

        Assert.Equal(new SqlServerEditionInfo(PerfCastPlatform.SqlServer, 16, "Standard Edition (64-bit)", 2, null), bounds.Edition);
        Assert.Equal((DateTime?)AsOf, bounds.PropertiesCollectedAtUtc);
        Assert.Equal(new[] { (AsOf - Window + Second, 100), (AsOf, 200) },
            bounds.WorkerSamples.Select(w => (w.SampleTimeUtc, w.CurrentWorkers)).ToArray());
        Assert.Equal((double?)2048, bounds.BufferPoolMb);
        Assert.Equal((DateTime?)AsOf, bounds.MemoryCollectedAtUtc);
        Assert.Equal(new[] { "Bounds_at" }, bounds.Files.Select(f => f.FileName).ToArray());
        Assert.Equal((DateTime?)AsOf, bounds.FilesCollectedAtUtc);

        /* The socket count reaches the engine: SQL Server 2022 Standard on 8 sockets of 4 cores can use 16 cores. */
        Assert.Equal(((int?)8, (int?)4), (bounds.SocketCount, bounds.CoresPerSocket));
        var boundsResult = SqlLimitsEngine.Evaluate(bounds.ToRequest(1, true, 20)!);
        var sockets = Assert.Single(boundsResult.Findings, f => f.Kind == SqlLimitKind.EditionSockets);
        Assert.Equal("This server presents 8 sockets of 4 cores, and SQL Server 2022 Standard can use 4 sockets, so it can use 16 cores.", sockets.Sentence);

        var start = await DarlingSqlLimitsReader.ReadAsync(ds, IdOf(StartServerName), StartServerName, AsOf, HoursBack, cancellationToken: ct);

        Assert.Equal(DarlingSqlLimitsReader.StatusOk, start.Status);
        Assert.Equal((DateTime?)AsOf.AddDays(-30), start.PropertiesCollectedAtUtc);
        Assert.Empty(start.WorkerSamples);
        Assert.Null(start.BufferPoolMb);
        Assert.Null(start.MemoryCollectedAtUtc);
        Assert.Empty(start.Files);
        Assert.Null(start.FilesCollectedAtUtc);
        Assert.Null(start.DatabaseCount);

        /* No buffer pool size in the window: no memory finding, and an assumption says why. */
        var startResult = SqlLimitsEngine.Evaluate(start.ToRequest(1, true, null)!);
        Assert.DoesNotContain(startResult.Findings, f => f.Kind == SqlLimitKind.EditionMemory);
        Assert.Contains(startResult.Assumptions, a => a.Key == "edition_memory_not_read");
    });

    [Fact]
    public Task TheRowsDatabaseNameIsCheckedAgainstItsTier_AndItsHostTypeReachesTheEngine() => WithStoreAsync(async (ds, ct) =>
    {
        /* #10573: an Azure SQL Database row read in AppDb, with a files snapshot holding AppDb and OtherDb, and a SQL Server row read on a
           virtual machine. The seeded Azure server's row carries no name, which keeps today's answer. */
        const string named = "sqllimits-azure-named", vmServer = "sqllimits-vm";
        await using (var c = await ds.OpenConnectionAsync(ct))
        {
            await DarlingMcpTestData.RegisterServerAsync(c, IdOf(named), named, ct);
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, service_objective, engine_edition, cpu_count, vcore_count, database_name) VALUES ($1, $2, $3, $4, 'Azure SQL Database (General Purpose)', 'GP_S_Gen5_2', 5, 4, 2, 'AppDb')",
                CollectionIdGenerator.Next(), At(TimeSpan.FromHours(2)), IdOf(named), named);
            var filesAt = At(TimeSpan.FromHours(1));
            foreach (var (database, fileId) in new[] { ("AppDb", 1), ("OtherDb", 2) })
            {
                await DarlingMcpTestData.ExecAsync(c, ct, FileInsert,
                    CollectionIdGenerator.Next(), filesAt, IdOf(named), named, database, fileId, "ROWS", database + "_data", 1024d, -1d);
            }

            await DarlingMcpTestData.RegisterServerAsync(c, IdOf(vmServer), vmServer, ct);
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, engine_edition, cpu_count, socket_count, cores_per_socket, virtual_machine_type, database_name) VALUES ($1, $2, $3, $4, 'Standard Edition (64-bit)', '16.0.4135.4', 2, 32, 2, 8, 'HYPERVISOR', 'master')",
                CollectionIdGenerator.Next(), At(TimeSpan.FromHours(2)), IdOf(vmServer), vmServer);
        }

        var azure = await DarlingSqlLimitsReader.ReadAsync(ds, IdOf(named), named, AsOf, HoursBack, cancellationToken: ct);
        Assert.Equal("AppDb", azure.Edition?.DatabaseName);
        var checkedSizes = SqlLimitsEngine.Evaluate(azure.ToRequest(1, true, null)!);
        Assert.Equal("AppDb", Assert.Single(checkedSizes.Findings, f => f.Kind == SqlLimitKind.DatabaseSize).Subject);
        var others = Assert.Single(checkedSizes.Assumptions, a => a.Key == "database_size_other_databases").Sentence;
        Assert.Contains("describes AppDb only", others, StringComparison.Ordinal);
        Assert.Contains("OtherDb", others, StringComparison.Ordinal);
        Assert.DoesNotContain("for AppDb", others, StringComparison.Ordinal);

        // The seeded Azure row has no database name: no database is checked against the tier, as before V341.
        var unnamed = await DarlingSqlLimitsReader.ReadAsync(ds, IdOf(AzureServerName), AzureServerName, AsOf, HoursBack, cancellationToken: ct);
        Assert.Null(unnamed.Edition?.DatabaseName);

        var vm = await DarlingSqlLimitsReader.ReadAsync(ds, IdOf(vmServer), vmServer, AsOf, HoursBack, cancellationToken: ct);
        Assert.Equal("HYPERVISOR", vm.VirtualMachineType);
        Assert.Null(vm.Edition?.DatabaseName);
        var vmToday = Assert.Single(SqlLimitsEngine.Evaluate(vm.ToRequest(1, true, null)!).Findings, f => f.Subject == "cores today");
        Assert.True(vmToday.Crossed);
        Assert.Equal(32, vmToday.Used);
    });

    [Fact]
    public Task AnAzureObjectiveReadBeforeItsFiles_ClaimsNoSizeCrossing_AndOneReadAfterThemDoes() => WithStoreAsync(async (ds, ct) =>
    {
        /* Two Azure SQL Database servers whose AppDb files total 3.5 TB against BC_DC_16's 3 TB. On the first the objective row is older than
           the files, so the database may have been scaled up in between. On the second it is newer, so it is the objective the files had. */
        const string stale = "sqllimits-azure-stale", fresh = "sqllimits-azure-fresh";
        await using (var c = await ds.OpenConnectionAsync(ct))
        {
            foreach (var (server, objectiveAgo, filesAgo) in new[] { (stale, 3, 1), (fresh, 1, 2) })
            {
                await DarlingMcpTestData.RegisterServerAsync(c, IdOf(server), server, ct);
                await DarlingMcpTestData.ExecAsync(c, ct,
                    "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, service_objective, engine_edition, cpu_count, vcore_count, database_name) VALUES ($1, $2, $3, $4, 'Azure SQL Database (Business Critical)', 'BC_DC_16', 5, 16, 16, 'AppDb')",
                    CollectionIdGenerator.Next(), At(TimeSpan.FromHours(objectiveAgo)), IdOf(server), server);
                await DarlingMcpTestData.ExecAsync(c, ct, FileInsert,
                    CollectionIdGenerator.Next(), At(TimeSpan.FromHours(filesAgo)), IdOf(server), server, "AppDb", 1, "ROWS", "AppDb_data", 3.5 * 1024d * 1024d, -1d);
            }
        }

        var staleFacts = await DarlingSqlLimitsReader.ReadAsync(ds, IdOf(stale), stale, AsOf, HoursBack, cancellationToken: ct);
        Assert.True(staleFacts.Edition?.ObjectiveOlderThanFiles);
        var staleResult = SqlLimitsEngine.Evaluate(staleFacts.ToRequest(1, true, null)!);
        Assert.False(Assert.Single(staleResult.Findings, f => f.Kind == SqlLimitKind.DatabaseSize).Crossed);
        Assert.Contains(staleResult.Assumptions, a => a.Key == "database_size_objective_unverified");

        var freshFacts = await DarlingSqlLimitsReader.ReadAsync(ds, IdOf(fresh), fresh, AsOf, HoursBack, cancellationToken: ct);
        Assert.False(freshFacts.Edition?.ObjectiveOlderThanFiles);
        var freshResult = SqlLimitsEngine.Evaluate(freshFacts.ToRequest(1, true, null)!);
        Assert.True(Assert.Single(freshResult.Findings, f => f.Kind == SqlLimitKind.DatabaseSize).Crossed);
        Assert.DoesNotContain(freshResult.Assumptions, a => a.Key == "database_size_objective_unverified");
    });

    private const string StampedFileInsert = "INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_type_desc, file_name, total_size_mb, max_size_mb, service_objective) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)";

    [Fact]
    public Task AnOlderObjectiveIsStaleOnlyWhenItsDatabasesNewestFilesDoNotConfirmIt() => WithStoreAsync(async (ds, ct) =>
    {
        /* #10895: server_properties is read daily and the files hourly, so the objective row (GP_S_Gen5_40, read in app 3 h before as_of)
           is older than app's files (1 h before) on most reads. The files carry app's own objective from their run (V343). Confirmed: the
           files name GP_S_Gen5_40, so the objective is not stale, and a need of 96 over its 80 vCores is a crossing. Spelled: the same
           objective in another case with spaces. Rescaled: the files name GP_Gen5_40, so app was scaled after the read. Unstamped: the
           files carry no objective (a build before V343), and Mixed: one of two files carries none, so the files settle nothing and the
           older objective row is stale, as by time alone. */
        var shapes = new (string Server, string?[] FileObjectives, bool Stale)[]
        {
            ("sqllimits-objective-confirmed", new string?[] { "GP_S_Gen5_40" }, false),
            ("sqllimits-objective-spelled", new string?[] { " gp_s_gen5_40 " }, false),
            ("sqllimits-objective-rescaled", new string?[] { "GP_Gen5_40" }, true),
            ("sqllimits-objective-unstamped", new string?[] { null }, true),
            ("sqllimits-objective-mixed", new string?[] { "GP_S_Gen5_40", null }, true),
        };
        await using (var c = await ds.OpenConnectionAsync(ct))
        {
            foreach (var (server, objectives, _) in shapes)
            {
                await DarlingMcpTestData.RegisterServerAsync(c, IdOf(server), server, ct);
                await DarlingMcpTestData.ExecAsync(c, ct,
                    "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, service_objective, engine_edition, cpu_count, vcore_count, database_name) VALUES ($1, $2, $3, $4, 'Azure SQL Database (General Purpose)', 'GP_S_Gen5_40', 5, 40, 40, 'app')",
                    CollectionIdGenerator.Next(), At(TimeSpan.FromHours(3)), IdOf(server), server);
                for (var i = 0; i < objectives.Length; i++)
                {
                    var file = $"app_data{i}";
                    if (objectives[i] is { } stamped)
                    {
                        await DarlingMcpTestData.ExecAsync(c, ct, StampedFileInsert,
                            CollectionIdGenerator.Next(), At(TimeSpan.FromHours(1)), IdOf(server), server, "app", i + 1, "ROWS", file, 1024d, -1d, stamped);
                    }
                    else
                    {
                        await DarlingMcpTestData.ExecAsync(c, ct, FileInsert,
                            CollectionIdGenerator.Next(), At(TimeSpan.FromHours(1)), IdOf(server), server, "app", i + 1, "ROWS", file, 1024d, -1d);
                    }
                }
            }
        }

        foreach (var (server, _, stale) in shapes)
        {
            var facts = await DarlingSqlLimitsReader.ReadAsync(ds, IdOf(server), server, AsOf, HoursBack, cancellationToken: ct);
            Assert.Equal((DateTime?)AsOf.AddHours(-3), facts.PropertiesCollectedAtUtc);
            Assert.Equal((DateTime?)AsOf.AddHours(-1), facts.FilesCollectedAtUtc);
            Assert.Equal((bool?)stale, facts.Edition?.ObjectiveOlderThanFiles);

            var cores = Assert.Single(SqlLimitsEngine.Evaluate(facts.ToRequest(1, true, 96)!).Findings,
                f => f.Kind == SqlLimitKind.EditionCores && f.Subject == SqlLimitsEngine.CoresNeededSubject);
            Assert.Equal(!stale, cores.Crossed);
            Assert.Equal(stale, cores.UseUnknown);
        }
    });

    [Fact]
    public Task ASizeOverTheCapOfAnObjectiveItsFilesConfirmIsACrossing() => WithStoreAsync(async (ds, ct) =>
    {
        /* #10895: AppDb's files total 3.5 TB against BC_DC_16's 3 TB, collected 1 h before as_of, after the objective row (3 h before).
           Their rows carry BC_DC_16 but no MaxSizeInBytes, so AppDb is checked against the objective's row. The files confirm the
           objective, so the size is a crossing. With files that name BC_DC_32 the database was scaled up since, and the size is judged
           against BC_DC_32's 4 TB (#10906): under it, a verdict. */
        var shapes = new (string Server, string FileObjective, bool Crossed, double Cap)[]
        {
            ("sqllimits-size-confirmed", "BC_DC_16", true, 3 * 1024d * 1024d),
            ("sqllimits-size-rescaled", "BC_DC_32", false, 4 * 1024d * 1024d),
        };
        await using (var c = await ds.OpenConnectionAsync(ct))
        {
            foreach (var (server, objective, _, _) in shapes)
            {
                await DarlingMcpTestData.RegisterServerAsync(c, IdOf(server), server, ct);
                await DarlingMcpTestData.ExecAsync(c, ct,
                    "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, service_objective, engine_edition, cpu_count, vcore_count, database_name) VALUES ($1, $2, $3, $4, 'Azure SQL Database (Business Critical)', 'BC_DC_16', 5, 16, 16, 'AppDb')",
                    CollectionIdGenerator.Next(), At(TimeSpan.FromHours(3)), IdOf(server), server);
                await DarlingMcpTestData.ExecAsync(c, ct, StampedFileInsert,
                    CollectionIdGenerator.Next(), At(TimeSpan.FromHours(1)), IdOf(server), server, "AppDb", 1, "ROWS", "AppDb_data", 3.5 * 1024d * 1024d, -1d, objective);
            }
        }

        foreach (var (server, _, crossed, cap) in shapes)
        {
            var facts = await DarlingSqlLimitsReader.ReadAsync(ds, IdOf(server), server, AsOf, HoursBack, cancellationToken: ct);
            Assert.Equal((bool?)!crossed, facts.Edition?.ObjectiveOlderThanFiles);
            var result = SqlLimitsEngine.Evaluate(facts.ToRequest(1, true, null)!);
            var size = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize);
            Assert.Equal("AppDb", size.Subject);
            Assert.Equal(crossed, size.Crossed);
            Assert.False(size.Unverified, server);
            Assert.Equal(cap, size.Limit.Value);
            Assert.DoesNotContain(result.Assumptions, a => a.Key == "database_size_objective_unverified");
        }
    });

    [Fact]
    public Task ASizeOfADatabaseScaledAfterItsObjectiveWasReadIsJudgedAgainstTheObjectiveItsFilesName() => WithStoreAsync(async (ds, ct) =>
    {
        /* #10906: the objective row is read in app 3 h before as_of and app's files 1 h before, stamped with app's own objective and no
           MaxSizeInBytes, so app is checked against a tier row. GP_Gen5_40 allows 4 TB and GP_Gen5_4 1 TB. Scaled down: the files name
           GP_Gen5_4, so 900 GB is the share of 1 TB and 1.5 TB (under the old 4 TB) is a crossing of it. Scaled up: the objective row says
           GP_Gen5_4 and the files GP_Gen5_40, so 900 GB is the share of 4 TB. Unstamped (no objective on the row), mixed (one row stamped,
           one not), split (two objectives) and unknown (an objective the reference table has no row for) files name no objective to judge
           by, so 900 GB under the old cap gives no verdict, the size kept. */
        const double Gb = 1024d;
        const double Tb = 1024d * 1024d;
        var shapes = new (string Server, string Objective, (string? Objective, double SizeMb)[] Files, bool Crossed, bool Unverified, double Cap)[]
        {
            ("sqllimits-scaled-down-under", "GP_Gen5_40", new (string?, double)[] { ("GP_Gen5_4", 900 * Gb) }, false, false, 1 * Tb),
            ("sqllimits-scaled-down-over", "GP_Gen5_40", new (string?, double)[] { ("GP_Gen5_4", 1.5 * Tb) }, true, false, 1 * Tb),
            ("sqllimits-scaled-up", "GP_Gen5_4", new (string?, double)[] { ("GP_Gen5_40", 900 * Gb) }, false, false, 4 * Tb),
            ("sqllimits-scaled-unstamped", "GP_Gen5_40", new (string?, double)[] { (null, 900 * Gb) }, false, true, 4 * Tb),
            ("sqllimits-scaled-mixed", "GP_Gen5_40", new (string?, double)[] { ("GP_Gen5_4", 450 * Gb), (null, 450 * Gb) }, false, true, 4 * Tb),
            ("sqllimits-scaled-split", "GP_Gen5_40", new (string?, double)[] { ("GP_Gen5_4", 450 * Gb), ("GP_Gen5_8", 450 * Gb) }, false, true, 4 * Tb),
            ("sqllimits-scaled-unknown", "GP_Gen5_40", new (string?, double)[] { ("GP_Fsv2_8", 900 * Gb) }, false, true, 4 * Tb),
        };
        await using (var c = await ds.OpenConnectionAsync(ct))
        {
            foreach (var (server, objective, files, _, _, _) in shapes)
            {
                await DarlingMcpTestData.RegisterServerAsync(c, IdOf(server), server, ct);
                await DarlingMcpTestData.ExecAsync(c, ct,
                    "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, service_objective, engine_edition, cpu_count, vcore_count, database_name) VALUES ($1, $2, $3, $4, 'Azure SQL Database (General Purpose)', $5, 5, 8, 8, 'app')",
                    CollectionIdGenerator.Next(), At(TimeSpan.FromHours(3)), IdOf(server), server, objective);
                for (var i = 0; i < files.Length; i++)
                {
                    var file = $"app_data{i}";
                    if (files[i].Objective is { } stamped)
                    {
                        await DarlingMcpTestData.ExecAsync(c, ct, StampedFileInsert,
                            CollectionIdGenerator.Next(), At(TimeSpan.FromHours(1)), IdOf(server), server, "app", i + 1, "ROWS", file, files[i].SizeMb, -1d, stamped);
                    }
                    else
                    {
                        await DarlingMcpTestData.ExecAsync(c, ct, FileInsert,
                            CollectionIdGenerator.Next(), At(TimeSpan.FromHours(1)), IdOf(server), server, "app", i + 1, "ROWS", file, files[i].SizeMb, -1d);
                    }
                }
            }
        }

        foreach (var (server, _, files, crossed, unverified, cap) in shapes)
        {
            var facts = await DarlingSqlLimitsReader.ReadAsync(ds, IdOf(server), server, AsOf, HoursBack, cancellationToken: ct);
            Assert.True(facts.Edition?.ObjectiveOlderThanFiles, server);
            var result = SqlLimitsEngine.Evaluate(facts.ToRequest(1, true, null)!);
            var size = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize);
            Assert.Equal("app", size.Subject);
            Assert.True(crossed == size.Crossed, server);
            Assert.True(unverified == size.Unverified, server);
            Assert.False(size.UseUnknown, server);
            Assert.Equal(files.Sum(f => f.SizeMb), size.Used);
            Assert.True(cap == size.Limit.Value, $"{server}: {size.Limit.Value}");
            Assert.Equal(unverified ? 1 : 0, result.Assumptions.Count(a => a.Key == "database_size_objective_unverified"));
        }
    });

    [Fact]
    public Task FilesCollectedBeforeTheDatabaseNowUnderTheirNameWasCreated_ClaimNoSizeCrossing() => WithStoreAsync(async (ds, ct) =>
    {
        /* #10651: AppDb's files total 3.5 TB against BC_DC_16's 3 TB on four Azure SQL Database servers, each with a database_protection row
           30 minutes before as_of carrying the create date of the database now named AppDb. Replaced: files 3 h, created 2 h, objective 1 h
           before as_of, so the files are a dropped AppDb's. Same: created 3 h, files 2 h, objective 1 h, so the crossing stands. At the
           files: created at the files' own time, which is not after them. Scaled: created 3 h, objective 2 h, files 1 h, the objective read
           before its files (#10624's rule). */
        var shapes = new (string Server, int CreatedAgo, int FilesAgo, int ObjectiveAgo, double SizeMb)[]
        {
            ("sqllimits-azure-replaced", 2, 3, 1, 3.5 * 1024d * 1024d),
            ("sqllimits-azure-same", 3, 2, 1, 3.5 * 1024d * 1024d),
            ("sqllimits-azure-created-at-files", 2, 2, 1, 3.5 * 1024d * 1024d),
            ("sqllimits-azure-scaled", 3, 1, 2, 3.5 * 1024d * 1024d),
            // Replaced, with the predecessor's files at 1 TB, under the cap.
            ("sqllimits-azure-replaced-under", 2, 3, 1, 1024d * 1024d),
        };
        await using (var c = await ds.OpenConnectionAsync(ct))
        {
            foreach (var (server, createdAgo, filesAgo, objectiveAgo, sizeMb) in shapes)
            {
                await DarlingMcpTestData.RegisterServerAsync(c, IdOf(server), server, ct);
                await DarlingMcpTestData.ExecAsync(c, ct,
                    "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, service_objective, engine_edition, cpu_count, vcore_count, database_name) VALUES ($1, $2, $3, $4, 'Azure SQL Database (Business Critical)', 'BC_DC_16', 5, 16, 16, 'AppDb')",
                    CollectionIdGenerator.Next(), At(TimeSpan.FromHours(objectiveAgo)), IdOf(server), server);
                await DarlingMcpTestData.ExecAsync(c, ct, FileInsert,
                    CollectionIdGenerator.Next(), At(TimeSpan.FromHours(filesAgo)), IdOf(server), server, "AppDb", 1, "ROWS", "AppDb_data", sizeMb, -1d);
                await DarlingMcpTestData.ExecAsync(c, ct,
                    "INSERT INTO database_protection (collection_id, collection_time, server_id, server_name, database_name, create_date) VALUES ($1, $2, $3, $4, 'AppDb', $5)",
                    CollectionIdGenerator.Next(), At(TimeSpan.FromMinutes(30)), IdOf(server), server, At(TimeSpan.FromHours(createdAgo)));
            }
        }

        async Task<(SqlLimitsStoreFacts Facts, SqlLimitsResult Result)> ReadAsync(string server)
        {
            var facts = await DarlingSqlLimitsReader.ReadAsync(ds, IdOf(server), server, AsOf, HoursBack, cancellationToken: ct);
            return (facts, SqlLimitsEngine.Evaluate(facts.ToRequest(1, true, null)!));
        }

        // Over the cap and under it, the predecessor's files claim no size and no verdict.
        foreach (var server in new[] { shapes[0].Server, shapes[4].Server })
        {
            var replaced = await ReadAsync(server);
            Assert.True(replaced.Facts.Edition?.FilesPredateDatabase, server);
            var replacedSize = Assert.Single(replaced.Result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize);
            Assert.False(replacedSize.Crossed, server);
            Assert.True(replacedSize.UseUnknown, server);
            Assert.Equal(0d, replacedSize.Used);
            Assert.Equal(
                "The data files of AppDb were collected before the database now under that name was created, so they may be a dropped database's, and no size of the database and no crossing of the size cap of its service objective BC_DC_16 is claimed.",
                Assert.Single(replaced.Result.Assumptions, a => a.Key == "database_size_objective_unverified").Sentence);
        }

        foreach (var server in new[] { shapes[1].Server, shapes[2].Server })
        {
            var kept = await ReadAsync(server);
            Assert.False(kept.Facts.Edition?.FilesPredateDatabase, server);
            Assert.False(kept.Facts.Edition?.ObjectiveOlderThanFiles, server);
            Assert.True(Assert.Single(kept.Result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize).Crossed, server);
            Assert.DoesNotContain(kept.Result.Assumptions, a => a.Key == "database_size_objective_unverified");
        }

        var scaled = await ReadAsync(shapes[3].Server);
        Assert.False(scaled.Facts.Edition?.FilesPredateDatabase);
        Assert.True(scaled.Facts.Edition?.ObjectiveOlderThanFiles);
        Assert.False(Assert.Single(scaled.Result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize).Crossed);
        Assert.StartsWith("The data files of AppDb were sized after the service objective BC_DC_16 was read",
            Assert.Single(scaled.Result.Assumptions, a => a.Key == "database_size_objective_unverified").Sentence, StringComparison.Ordinal);
    });

    [Fact]
    public Task AnObjectiveReadBeforeTheDatabaseNowUnderItsNameWasCreated_IsNeverCreditedToThatDatabase() => WithStoreAsync(async (ds, ct) =>
    {
        /* #10878: AppDb is dropped and created again 2 h before as_of. Its newest objective row was read 3 h before (the dropped database's)
           and its files 1 h before (the new database's), so the files do not predate the database and the objective is older than them.
           BC_DC_16 (its own row, 3.5 TB of files over its 3 TB cap), GP_Gen5_128 (the family's top) and GP_Gen5_40 (below the top) each
           against the family row for the last two. The control server reads the objective after the create date (created 3 h, objective
           2 h, files 1 h), so the database had that objective. */
        var shapes = new (string Server, string Tier, string Objective, int Vcores, int CreatedAgo, int ObjectiveAgo, double SizeMb)[]
        {
            ("sqllimits-objective-predates-bc", "Business Critical", "BC_DC_16", 16, 2, 3, 3.5 * 1024d * 1024d),
            ("sqllimits-objective-predates-top", "General Purpose", "GP_Gen5_128", 128, 2, 3, 1024d * 1024d),
            ("sqllimits-objective-predates-below", "General Purpose", "GP_Gen5_40", 40, 2, 3, 1024d * 1024d),
            ("sqllimits-objective-after-created", "General Purpose", "GP_Gen5_40", 40, 3, 2, 1024d * 1024d),
        };
        await using (var c = await ds.OpenConnectionAsync(ct))
        {
            foreach (var (server, tier, objective, vcores, createdAgo, objectiveAgo, sizeMb) in shapes)
            {
                await DarlingMcpTestData.RegisterServerAsync(c, IdOf(server), server, ct);
                await DarlingMcpTestData.ExecAsync(c, ct,
                    "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, service_objective, engine_edition, cpu_count, vcore_count, database_name) VALUES ($1, $2, $3, $4, $5, $6, 5, $7, $7, 'AppDb')",
                    CollectionIdGenerator.Next(), At(TimeSpan.FromHours(objectiveAgo)), IdOf(server), server, $"Azure SQL Database ({tier})", objective, vcores);
                await DarlingMcpTestData.ExecAsync(c, ct, FileInsert,
                    CollectionIdGenerator.Next(), At(TimeSpan.FromHours(1)), IdOf(server), server, "AppDb", 1, "ROWS", "AppDb_data", sizeMb, -1d);
                await DarlingMcpTestData.ExecAsync(c, ct,
                    "INSERT INTO database_protection (collection_id, collection_time, server_id, server_name, database_name, create_date) VALUES ($1, $2, $3, $4, 'AppDb', $5)",
                    CollectionIdGenerator.Next(), At(TimeSpan.FromMinutes(30)), IdOf(server), server, At(TimeSpan.FromHours(createdAgo)));
            }
        }

        async Task<(SqlLimitsStoreFacts Facts, string ScaleUp, SqlLimitsResult Result)> ReadAsync(string server)
        {
            var facts = await DarlingSqlLimitsReader.ReadAsync(ds, IdOf(server), server, AsOf, HoursBack, cancellationToken: ct);
            var result = SqlLimitsEngine.Evaluate(facts.ToRequest(1, true, null)!);
            return (facts, Assert.Single(result.Assumptions, a => a.Key == "azure_tier_scale_up").Sentence, result);
        }

        // The trigger the issue names: the files are newer than the create date, and the objective is older than the files.
        foreach (var (server, _, _, _, _, _, _) in shapes)
        {
            var read = await ReadAsync(server);
            Assert.False(read.Facts.Edition?.FilesPredateDatabase, server);
            Assert.True(read.Facts.Edition?.ObjectiveOlderThanFiles, server);
        }

        var bc = await ReadAsync(shapes[0].Server);
        Assert.DoesNotContain("the database had", bc.ScaleUp, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("The service objective BC_DC_16 was read before the database now under that name was created, so it may be a dropped database's.",
            bc.ScaleUp, StringComparison.Ordinal);
        Assert.Equal(
            "The data files of AppDb were sized after the service objective BC_DC_16 was read, which was before the database now under that name was created, so the objective may be a dropped database's, and the size is not checked against the size cap of the service objective BC_DC_16.",
            Assert.Single(bc.Result.Assumptions, a => a.Key == "database_size_objective_unverified").Sentence);

        var top = await ReadAsync(shapes[1].Server);
        Assert.StartsWith(
            "The service objective GP_Gen5_128 was read before the database now under that name was created, so it may be a dropped database's. It had the 128 vCores that are the most ",
            top.ScaleUp, StringComparison.Ordinal);
        Assert.EndsWith(", so the vCore and data size limits were the limits it had then.", top.ScaleUp, StringComparison.Ordinal);

        var below = await ReadAsync(shapes[2].Server);
        Assert.DoesNotContain("the database had", below.ScaleUp, StringComparison.OrdinalIgnoreCase);
        Assert.EndsWith(
            ", which the service objective GP_Gen5_40 allowed too. The service objective GP_Gen5_40 was read before the database now under that name was created, so it may be a dropped database's.",
            below.ScaleUp, StringComparison.Ordinal);

        var control = await ReadAsync(shapes[3].Server);
        Assert.Contains("not the vCores of the service objective GP_Gen5_40 the database had when it was read, ", control.ScaleUp, StringComparison.Ordinal);
        Assert.DoesNotContain("dropped database", control.ScaleUp, StringComparison.Ordinal);
    });

    [Fact]
    public Task AnObjectiveReadBeforeTheDatabaseWasCreated_WithNoFileRowsInReach_IsNeverCreditedToThatDatabase() => WithStoreAsync(async (ds, ct) =>
    {
        /* #10878 round 2: AppDb was created 2 h before as_of and its objective row read 3 h before, with no file rows in reach (a collection
           gap, or rows aged out). The create-date comparison needs only the objective row's time, so the objective still predates the
           database, and no files predate it because there are none. */
        const string server = "sqllimits-objective-predates-no-files";
        await using (var c = await ds.OpenConnectionAsync(ct))
        {
            await DarlingMcpTestData.RegisterServerAsync(c, IdOf(server), server, ct);
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, service_objective, engine_edition, cpu_count, vcore_count, database_name) VALUES ($1, $2, $3, $4, $5, $6, 5, $7, $7, 'AppDb')",
                CollectionIdGenerator.Next(), At(TimeSpan.FromHours(3)), IdOf(server), server, "Azure SQL Database (General Purpose)", "GP_Gen5_128", 128);
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO database_protection (collection_id, collection_time, server_id, server_name, database_name, create_date) VALUES ($1, $2, $3, $4, 'AppDb', $5)",
                CollectionIdGenerator.Next(), At(TimeSpan.FromMinutes(30)), IdOf(server), server, At(TimeSpan.FromHours(2)));
        }

        var facts = await DarlingSqlLimitsReader.ReadAsync(ds, IdOf(server), server, AsOf, HoursBack, cancellationToken: ct);
        Assert.True(facts.Edition?.ObjectivePredatesDatabase);
        Assert.False(facts.Edition?.FilesPredateDatabase);
        Assert.False(facts.Edition?.ObjectiveOlderThanFiles);
        var scaleUp = Assert.Single(SqlLimitsEngine.Evaluate(facts.ToRequest(1, true, null)!).Assumptions, a => a.Key == "azure_tier_scale_up").Sentence;
        Assert.DoesNotContain("has today", scaleUp, StringComparison.Ordinal);
        Assert.StartsWith(
            "The service objective GP_Gen5_128 was read before the database now under that name was created, so it may be a dropped database's. It had the 128 vCores",
            scaleUp, StringComparison.Ordinal);
    });

    [Fact]
    public Task FilesThatNameAnotherObjective_SayTheDatabaseWasScaled_WithTheSameGuidOnBothReads_WhateverTheCreateDate() => WithStoreAsync(async (ds, ct) =>
    {
        /* #10935: AppDb's objective row reads GP_Gen5_40 3 h before as_of and its newest files, 1 h before, name GP_Gen5_4 (900 GB of
           GP_Gen5_4's 1 TB). The release's Azure check saw a cross-tier scale move create_date and keep logical_database_guid, so the same
           guid on both reads says it was scaled with a create date before both reads, at the objective read, between them, after both
           (the scale the Azure check made), from a protection row collected before the files, or with no create date at all, and sets
           neither predates flag. With no guid on either read the create date decides nothing about the scale: the sentences give the
           hedge, and a create date between the reads (2 h) or after the files (45 min) sets the predates flags as before, which only take
           claims away. Two different guids never say scaled, and the predates flags follow the create date there too. Each protection row
           is (collected, created) in minutes before as_of. */
        var shapes = new (string Server, (int CollectedAgo, int? CreatedAgo)[] Rows, Guid? Objective, Guid? Files, bool Scaled, bool FilesPredate, bool ObjectivePredates)[]
        {
            ("sqllimits-scaled-created-before", new (int, int?)[] { (30, 240) }, AppDbGuid, AppDbGuid, true, false, false),
            ("sqllimits-scaled-created-at-read", new (int, int?)[] { (30, 180) }, AppDbGuid, AppDbGuid, true, false, false),
            ("sqllimits-scaled-row-before-files", new (int, int?)[] { (120, 240) }, AppDbGuid, AppDbGuid, true, false, false),
            ("sqllimits-scaled-row-after-files-no-date", new (int, int?)[] { (120, 240), (30, null) }, AppDbGuid, AppDbGuid, true, false, false),
            ("sqllimits-scaled-no-create-date", Array.Empty<(int, int?)>(), AppDbGuid, AppDbGuid, true, false, false),
            ("sqllimits-scaled-created-between", new (int, int?)[] { (30, 120) }, AppDbGuid, AppDbGuid, true, false, false),
            ("sqllimits-scaled-created-after-both", new (int, int?)[] { (30, 45) }, AppDbGuid, AppDbGuid, true, false, false),
            ("sqllimits-noguid-created-before", new (int, int?)[] { (30, 240) }, null, null, false, false, false),
            ("sqllimits-noguid-row-again-after-files", new (int, int?)[] { (120, 240), (30, 240) }, null, null, false, false, false),
            ("sqllimits-noguid-no-create-date", Array.Empty<(int, int?)>(), null, null, false, false, false),
            ("sqllimits-noguid-created-between", new (int, int?)[] { (30, 120) }, null, null, false, false, true),
            ("sqllimits-noguid-created-after-files", new (int, int?)[] { (30, 45) }, null, null, false, true, true),
            ("sqllimits-objective-noguid-created-before", new (int, int?)[] { (30, 240) }, null, AppDbGuid, false, false, false),
            ("sqllimits-otherguid-created-before", new (int, int?)[] { (30, 240) }, AppDbGuid, OtherDbGuid, false, false, false),
            ("sqllimits-otherguid-created-after-files", new (int, int?)[] { (30, 45) }, OtherDbGuid, AppDbGuid, false, true, true),
        };
        await using (var c = await ds.OpenConnectionAsync(ct))
        {
            foreach (var (server, rows, objectiveGuid, filesGuid, _, _, _) in shapes)
            {
                await DarlingMcpTestData.RegisterServerAsync(c, IdOf(server), server, ct);
                await DarlingMcpTestData.ExecAsync(c, ct, GuidPropertiesInsert,
                    CollectionIdGenerator.Next(), At(TimeSpan.FromHours(3)), IdOf(server), server, (object?)objectiveGuid ?? DBNull.Value);
                await DarlingMcpTestData.ExecAsync(c, ct, GuidFileInsert,
                    CollectionIdGenerator.Next(), At(TimeSpan.FromHours(1)), IdOf(server), server, "AppDb", 1, "ROWS", "AppDb_data", 900d * 1024d, -1d, "GP_Gen5_4", (object?)filesGuid ?? DBNull.Value, DBNull.Value);
                foreach (var (collectedAgo, createdAgo) in rows)
                {
                    if (createdAgo is { } minutes)
                    {
                        await DarlingMcpTestData.ExecAsync(c, ct,
                            "INSERT INTO database_protection (collection_id, collection_time, server_id, server_name, database_name, create_date) VALUES ($1, $2, $3, $4, 'AppDb', $5)",
                            CollectionIdGenerator.Next(), At(TimeSpan.FromMinutes(collectedAgo)), IdOf(server), server, At(TimeSpan.FromMinutes(minutes)));
                    }
                    else
                    {
                        await DarlingMcpTestData.ExecAsync(c, ct,
                            "INSERT INTO database_protection (collection_id, collection_time, server_id, server_name, database_name, create_date) VALUES ($1, $2, $3, $4, 'AppDb', NULL)",
                            CollectionIdGenerator.Next(), At(TimeSpan.FromMinutes(collectedAgo)), IdOf(server), server);
                    }
                }
            }
        }

        foreach (var (server, _, _, _, isScaled, filesPredate, objectivePredates) in shapes)
        {
            var facts = await DarlingSqlLimitsReader.ReadAsync(ds, IdOf(server), server, AsOf, HoursBack, cancellationToken: ct);
            Assert.True(facts.Edition?.ObjectiveOlderThanFiles, server);
            Assert.Equal("GP_Gen5_4", facts.Edition?.FilesObjective);
            Assert.True(isScaled == facts.Edition?.SameDatabaseGuidOnBothReads, $"{server} scaled");
            Assert.True(filesPredate == facts.Edition?.FilesPredateDatabase, $"{server} files predate");
            Assert.True(objectivePredates == facts.Edition?.ObjectivePredatesDatabase, $"{server} objective predates");
        }

        async Task<(string Size, string ScaleUp)> SentencesAsync(string server)
        {
            var facts = await DarlingSqlLimitsReader.ReadAsync(ds, IdOf(server), server, AsOf, HoursBack, cancellationToken: ct);
            var result = SqlLimitsEngine.Evaluate(facts.ToRequest(1, true, null)!);
            return (Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize).Sentence,
                Assert.Single(result.Assumptions, a => a.Key == "azure_tier_scale_up").Sentence);
        }

        // Store to engine, every shape, whole sentences.
        const string size = "The data files of AppDb total 921,600 MB of the 1,048,576 MB the service objective GP_Gen5_4 allows, the objective the files name: ";
        const string scaleUp = "The vCore limit is the most Azure SQL Database General Purpose standard-series (Gen5) allows on scale-up, not the vCores of the service objective GP_Gen5_40";
        const string dropped = " The service objective GP_Gen5_40 was read before the database now under that name was created, so it may be a dropped database's.";
        var scaled = (Size: size + "the server properties read the service objective GP_Gen5_40, so the two reads saw different objectives for one database, which was scaled between them.",
            ScaleUp: scaleUp + " the database had when it was read. The database's newest files name another service objective, so the two reads saw different objectives for one database, which was scaled between them.");
        var hedged = (Size: size + "the service objective GP_Gen5_40 was read before they were sized, so the database was scaled since, or the reads may describe different databases under that name.",
            ScaleUp: scaleUp + " the database had when it was read. The database's files were sized after that read and name another service objective, so it was scaled since, or the reads may describe different databases under that name.");
        foreach (var (server, _, _, _, isScaled, filesPredate, objectivePredates) in shapes)
        {
            var expected = (filesPredate, objectivePredates) switch
            {
                (false, true) => (Size: "The data files of AppDb total 921,600 MB, and 4,194,304 MB is the most this tier, Azure SQL Database General Purpose standard-series (Gen5), allows on scale-up.",
                    ScaleUp: scaleUp + ", and the data size limit is the most it allows, which the service objective GP_Gen5_40 allowed too." + dropped),
                (true, _) => (Size: "The data files of AppDb were collected before the database now under that name was created, so its size is not known.",
                    ScaleUp: scaleUp + "." + dropped),
                _ => isScaled ? scaled : hedged,
            };
            var actual = await SentencesAsync(server);
            Assert.True(expected.Size == actual.Size, $"{server} size: {actual.Size}");
            Assert.True(expected.ScaleUp == actual.ScaleUp, $"{server} scale-up: {actual.ScaleUp}");
        }
    });

    private static readonly Guid AppDbGuid = new("0f5c8a52-4b7e-4c1d-9a3e-2d6b1f0c7e11");
    private static readonly Guid OtherDbGuid = new("7a1e3b90-c2d4-4f68-8e5a-91b0d3c6f222");

    private const string GuidPropertiesInsert = "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, service_objective, engine_edition, cpu_count, vcore_count, database_name, database_guid) VALUES ($1, $2, $3, $4, 'Azure SQL Database (General Purpose)', 'GP_Gen5_40', 5, 40, 40, 'AppDb', $5)";

    private const string GuidFileInsert = "INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_type_desc, file_name, total_size_mb, max_size_mb, service_objective, database_guid, max_size_bytes) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)";

    [Fact]
    public void SameDatabase_IsTrueOnlyForTwoEqualGuids_WhateverTheCreateDate_AndSingleGuidNeedsOneGuidOnEveryRow()
    {
        /* #10935: every combination of the two reads' guids against every place a create date can fall: none, before both reads, at the
           objective read, between the objective read (3 h before as_of) and the files (1 h), at the files, and after both (the cross-tier
           scale of the release's Azure check moved create_date there). Equal guids say scaled at every create date and set no predates
           flag. Different guids and a guid missing on either read never say scaled, and the create date alone sets the predates flags. */
        var objectiveAt = AsOf.AddHours(-3);
        var filesAt = AsOf.AddHours(-1);
        var createDates = new (string Where, DateTime? At, bool FilesPredate, bool ObjectivePredates)[]
        {
            ("none", null, false, false),
            ("before both", AsOf.AddHours(-4), false, false),
            ("at the objective read", objectiveAt, false, false),
            ("between", AsOf.AddHours(-2), false, true),
            ("at the files", filesAt, false, true),
            ("after both", AsOf.AddMinutes(-45), true, true),
        };
        foreach (var (objective, files, same) in new (Guid?, Guid?, bool)[]
        {
            (AppDbGuid, AppDbGuid, true),
            (AppDbGuid, OtherDbGuid, false),
            (OtherDbGuid, AppDbGuid, false),
            (null, AppDbGuid, false),
            (AppDbGuid, null, false),
            (null, null, false),
        })
        {
            Assert.True(same == DarlingSqlLimitsReader.SameDatabase(objective, files), $"{objective} {files}");
            foreach (var (where, createdAt, filesPredate, objectivePredates) in createDates)
            {
                var label = $"{objective} {files}, created {where}";
                var read = DarlingSqlLimitsReader.ReadsAgainstDatabase(objective, files, createdAt, filesAt, objectiveAt);
                Assert.True(same == read.SameDatabase, $"{label}: scaled");
                Assert.True((!same && filesPredate) == read.FilesPredate, $"{label}: files predate");
                Assert.True((!same && objectivePredates) == read.ObjectivePredates, $"{label}: objective predates");
            }

            // With no file rows in reach (no files read time) only the objective is compared, and no guid on the files means no match.
            var noFiles = DarlingSqlLimitsReader.ReadsAgainstDatabase(objective, null, AsOf.AddHours(-2), null, objectiveAt);
            Assert.Equal((false, false, true), noFiles);
        }

        Assert.Equal(AppDbGuid, DarlingSqlLimitsReader.SingleGuid(new Guid?[] { AppDbGuid, AppDbGuid }));
        Assert.Null(DarlingSqlLimitsReader.SingleGuid(new Guid?[] { AppDbGuid, OtherDbGuid }));
        Assert.Null(DarlingSqlLimitsReader.SingleGuid(new Guid?[] { AppDbGuid, null }));
        Assert.Null(DarlingSqlLimitsReader.SingleGuid(new Guid?[] { null, AppDbGuid }));
        Assert.Null(DarlingSqlLimitsReader.SingleGuid(Array.Empty<Guid?>()));

        // #10991: only a newer properties read with another guid, both present, says the files may be another database's.
        var sized = AsOf.AddHours(-2);
        var newer = AsOf.AddHours(-1);
        Assert.True(DarlingSqlLimitsReader.FilesOfAnotherDatabase(OtherDbGuid, AppDbGuid, newer, sized));
        Assert.False(DarlingSqlLimitsReader.FilesOfAnotherDatabase(AppDbGuid, AppDbGuid, newer, sized));
        Assert.False(DarlingSqlLimitsReader.FilesOfAnotherDatabase(OtherDbGuid, AppDbGuid, sized, sized));
        Assert.False(DarlingSqlLimitsReader.FilesOfAnotherDatabase(OtherDbGuid, AppDbGuid, AsOf.AddHours(-3), sized));
        Assert.False(DarlingSqlLimitsReader.FilesOfAnotherDatabase(null, AppDbGuid, newer, sized));
        Assert.False(DarlingSqlLimitsReader.FilesOfAnotherDatabase(OtherDbGuid, null, newer, sized));
        Assert.False(DarlingSqlLimitsReader.FilesOfAnotherDatabase(OtherDbGuid, AppDbGuid, newer, null));
    }

    [Fact]
    public Task FilesThatNameAnotherObjective_SayTheDatabaseWasScaled_OnlyWhenBothReadsCarryTheSameDatabaseGuid() => WithStoreAsync(async (ds, ct) =>
    {
        /* #10935: AppDb's objective row reads GP_Gen5_40 3 h before as_of and its newest files, 1 h before, name GP_Gen5_4 (900 GB of GP_Gen5_4's
           1 TB, in two files of 450 GB). Every server has a create date 4 h before as_of from a protection row collected 30 min before, before
           both reads, so no predates flag is set and only the guids differ. The same guid on both reads says the database was scaled. A database renamed into the
           name (the files carry its guid), the run-start case (a properties run that started first read a replacement while the files read the
           old database), a guid missing on either read or on both, and files whose rows carry two guids all give the hedge, in both sentences.
           Every shape runs twice: with no max size on the files (the size is judged against GP_Gen5_4's row) and with a positive one, the
           database's own MaxSizeInBytes and objective pair, the usual Azure collection since V343. The scale-up sentence is the same on both. */
        var guidShapes = new (string Server, Guid? Objective, Guid? FirstFile, Guid? SecondFile, bool Scaled)[]
        {
            ("sqllimits-guid-same", AppDbGuid, AppDbGuid, AppDbGuid, true),
            ("sqllimits-guid-renamed-into-name", AppDbGuid, OtherDbGuid, OtherDbGuid, false),
            ("sqllimits-guid-run-start", OtherDbGuid, AppDbGuid, AppDbGuid, false),
            ("sqllimits-guid-objective-null", null, AppDbGuid, AppDbGuid, false),
            ("sqllimits-guid-files-null", AppDbGuid, null, null, false),
            ("sqllimits-guid-both-null", null, null, null, false),
            ("sqllimits-guid-files-mixed", AppDbGuid, AppDbGuid, OtherDbGuid, false),
            ("sqllimits-guid-one-file-null", AppDbGuid, AppDbGuid, null, false),
        };
        var shapes = guidShapes.Select(g => (g.Server, g.Objective, g.FirstFile, g.SecondFile, g.Scaled, OwnPair: false))
            .Concat(guidShapes.Select(g => (Server: g.Server + "-own", g.Objective, g.FirstFile, g.SecondFile, g.Scaled, OwnPair: true)))
            .ToArray();
        await using (var c = await ds.OpenConnectionAsync(ct))
        {
            foreach (var (server, objective, firstFile, secondFile, _, ownPair) in shapes)
            {
                object maxBytes = ownPair ? 1024L * 1024L * 1024L * 1024L : DBNull.Value;
                await DarlingMcpTestData.RegisterServerAsync(c, IdOf(server), server, ct);
                await DarlingMcpTestData.ExecAsync(c, ct, GuidPropertiesInsert,
                    CollectionIdGenerator.Next(), At(TimeSpan.FromHours(3)), IdOf(server), server, (object?)objective ?? DBNull.Value);
                await DarlingMcpTestData.ExecAsync(c, ct, GuidFileInsert,
                    CollectionIdGenerator.Next(), At(TimeSpan.FromHours(1)), IdOf(server), server, "AppDb", 1, "ROWS", "AppDb_data", 450d * 1024d, -1d, "GP_Gen5_4", (object?)firstFile ?? DBNull.Value, maxBytes);
                await DarlingMcpTestData.ExecAsync(c, ct, GuidFileInsert,
                    CollectionIdGenerator.Next(), At(TimeSpan.FromHours(1)), IdOf(server), server, "AppDb", 3, "ROWS", "AppDb_data2", 450d * 1024d, -1d, "GP_Gen5_4", (object?)secondFile ?? DBNull.Value, maxBytes);
                await DarlingMcpTestData.ExecAsync(c, ct,
                    "INSERT INTO database_protection (collection_id, collection_time, server_id, server_name, database_name, create_date) VALUES ($1, $2, $3, $4, 'AppDb', $5)",
                    CollectionIdGenerator.Next(), At(TimeSpan.FromMinutes(30)), IdOf(server), server, At(TimeSpan.FromHours(4)));
            }
        }

        // The fragments the guid rule turns on, not whole sentences: the two reads saw different objectives for one database, in no
        // order (#10991), or the hedge.
        const string scaled = "so the two reads saw different objectives for one database, which was scaled between them.";
        const string hedge = "was scaled since, or the reads may describe different databases under that name.";
        foreach (var (server, objective, _, _, isScaled, ownPair) in shapes)
        {
            var facts = await DarlingSqlLimitsReader.ReadAsync(ds, IdOf(server), server, AsOf, HoursBack, cancellationToken: ct);
            Assert.True(facts.Edition?.ObjectiveOlderThanFiles, server);
            Assert.False(facts.Edition?.FilesPredateDatabase, server);
            Assert.False(facts.Edition?.ObjectivePredatesDatabase, server);
            Assert.Equal(objective, facts.Edition?.ObjectiveDatabaseGuid);
            Assert.True(isScaled == facts.Edition?.SameDatabaseGuidOnBothReads, server);

            var result = SqlLimitsEngine.Evaluate(facts.ToRequest(1, true, null)!);
            var actual = (Size: Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize).Sentence,
                ScaleUp: Assert.Single(result.Assumptions, a => a.Key == "azure_tier_scale_up").Sentence);
            var (says, never) = isScaled ? (scaled, hedge) : (hedge, scaled);
            if (ownPair)
            {
                Assert.True(actual.Size.Contains("of its MaxSizeInBytes of 1,048,576 MB", StringComparison.Ordinal), $"{server} size: {actual.Size}");
                Assert.False(actual.Size.Contains("scaled", StringComparison.Ordinal), $"{server} size: {actual.Size}");
            }
            else
            {
                Assert.True(actual.Size.Contains("the service objective GP_Gen5_4 allows, the objective the files name", StringComparison.Ordinal), $"{server} size: {actual.Size}");
                Assert.True(actual.Size.EndsWith(says, StringComparison.Ordinal), $"{server} size: {actual.Size}");
                Assert.False(actual.Size.Contains(never, StringComparison.Ordinal), $"{server} size: {actual.Size}");
            }

            Assert.True(actual.ScaleUp.Contains("not the vCores of the service objective GP_Gen5_40 the database had when it was read.", StringComparison.Ordinal), $"{server} scale-up: {actual.ScaleUp}");
            Assert.True(actual.ScaleUp.EndsWith(says, StringComparison.Ordinal), $"{server} scale-up: {actual.ScaleUp}");
            Assert.False(actual.ScaleUp.Contains(never, StringComparison.Ordinal), $"{server} scale-up: {actual.ScaleUp}");
        }
    });

    [Fact]
    public Task ANewerPropertiesReadWithAnotherGuid_WithholdsTheOlderFilesSizeVerdict() => WithStoreAsync(async (ds, ct) =>
    {
        /* #10991: AppDb's objective row reads GP_Gen5_40 with AppDb's guid 3 h before as_of, and its newest files, 2 h before, carry the same
           guid and total 6,000 GB, over every GP_Gen5_40 cap. Then another database takes the name (renamed into it, so its create date, 4 h
           before as_of, is older than both reads) and the next properties row, 1 h before as_of, carries its guid, with no file collection
           since. The properties read is the newest row, so the reader sees that row's guid against the files' guid: the files may be the
           replaced database's, so neither the database size nor a file claims a size or a crossing for the name. With AppDb's guid on the
           newer row too, the crossing stands. Each shape runs with no max size on the files and with the database's own MaxSizeInBytes
           and objective pair. */
        var guidShapes = new (string Server, Guid NewerGuid, bool Replaced)[]
        {
            ("sqllimits-name-taken", OtherDbGuid, true),
            ("sqllimits-name-kept", AppDbGuid, false),
        };
        var shapes = guidShapes.Select(g => (g.Server, g.NewerGuid, g.Replaced, OwnPair: false))
            .Concat(guidShapes.Select(g => (Server: g.Server + "-own", g.NewerGuid, g.Replaced, OwnPair: true)))
            .ToArray();
        await using (var c = await ds.OpenConnectionAsync(ct))
        {
            foreach (var (server, newerGuid, _, ownPair) in shapes)
            {
                object maxBytes = ownPair ? 4L * 1024L * 1024L * 1024L * 1024L : DBNull.Value;
                await DarlingMcpTestData.RegisterServerAsync(c, IdOf(server), server, ct);
                await DarlingMcpTestData.ExecAsync(c, ct, GuidPropertiesInsert,
                    CollectionIdGenerator.Next(), At(TimeSpan.FromHours(3)), IdOf(server), server, AppDbGuid);
                await DarlingMcpTestData.ExecAsync(c, ct, GuidFileInsert,
                    CollectionIdGenerator.Next(), At(TimeSpan.FromHours(2)), IdOf(server), server, "AppDb", 1, "ROWS", "AppDb_data", 3000d * 1024d, -1d, "GP_Gen5_40", AppDbGuid, maxBytes);
                await DarlingMcpTestData.ExecAsync(c, ct, GuidFileInsert,
                    CollectionIdGenerator.Next(), At(TimeSpan.FromHours(2)), IdOf(server), server, "AppDb", 3, "ROWS", "AppDb_data2", 3000d * 1024d, -1d, "GP_Gen5_40", AppDbGuid, maxBytes);
                await DarlingMcpTestData.ExecAsync(c, ct, GuidPropertiesInsert,
                    CollectionIdGenerator.Next(), At(TimeSpan.FromHours(1)), IdOf(server), server, newerGuid);
                await DarlingMcpTestData.ExecAsync(c, ct,
                    "INSERT INTO database_protection (collection_id, collection_time, server_id, server_name, database_name, create_date) VALUES ($1, $2, $3, $4, 'AppDb', $5)",
                    CollectionIdGenerator.Next(), At(TimeSpan.FromMinutes(30)), IdOf(server), server, At(TimeSpan.FromHours(4)));
            }
        }

        const string otherGuid = "carry another database guid than a server properties row of that name with a later collection time, so they may be another database's";
        foreach (var (server, newerGuid, replaced, ownPair) in shapes)
        {
            var facts = await DarlingSqlLimitsReader.ReadAsync(ds, IdOf(server), server, AsOf, HoursBack, cancellationToken: ct);
            Assert.Equal(newerGuid, facts.Edition?.ObjectiveDatabaseGuid);
            Assert.Equal(AppDbGuid, facts.Edition?.FilesDatabaseGuid);
            Assert.False(facts.Edition?.ObjectiveOlderThanFiles, server);
            Assert.False(facts.Edition?.FilesPredateDatabase, server);
            Assert.True(replaced == facts.Edition?.FilesOfAnotherDatabase, server);

            var result = SqlLimitsEngine.Evaluate(facts.ToRequest(1, true, null)!);
            var size = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize);
            Assert.True(replaced != size.Crossed, $"{server} size: {size.Sentence}");
            Assert.True(replaced == size.UseUnknown, $"{server} size: {size.Sentence}");
            Assert.DoesNotContain(result.Findings, f => f.Crossed && replaced);
            if (replaced)
            {
                Assert.Equal("The data files of AppDb " + otherGuid + ", and its size is not known.", size.Sentence);
                var note = Assert.Single(result.Assumptions, a => a.Key == "database_size_objective_unverified").Sentence;
                Assert.True(note.StartsWith("The data files of AppDb " + otherGuid + ", and no size of the database and no crossing of ", StringComparison.Ordinal), $"{server} note: {note}");
            }
            else
            {
                Assert.True(ownPair == size.Sentence.Contains("MaxSizeInBytes", StringComparison.Ordinal), $"{server} size: {size.Sentence}");
                Assert.DoesNotContain(result.Assumptions, a => a.Key == "database_size_objective_unverified");
            }
        }
    });

    [Fact]
    public Task AnAzureDatabaseCountsItsVcores_AManagedInstanceIsNotCheckedYet_APostgresTargetIsNotCollected_AndAServerWithNoPropertiesIsUnavailable() => WithStoreAsync(async (ds, ct) =>
    {
        var azure = await DarlingSqlLimitsReader.ReadAsync(ds, IdOf(AzureServerName), AzureServerName, AsOf, HoursBack, cancellationToken: ct);
        Assert.Equal(DarlingSqlLimitsReader.StatusOk, azure.Status);
        Assert.Equal(new SqlServerEditionInfo(PerfCastPlatform.AzureSqlDatabase, null, "General Purpose", 5, "GP_S_Gen5_2"), azure.Edition);
        Assert.Equal((int?)2, azure.CpuCount);
        var azureRow = SqlLimitsEngine.Evaluate(azure.ToRequest(1, true, 2)!).EditionRow;
        Assert.Equal("GP_S_Gen5_2", azureRow?.ServiceObjectivePrefix);
        Assert.Equal((int?)80, azureRow?.MaxCores);

        var dtu = await DarlingSqlLimitsReader.ReadAsync(ds, IdOf(DtuServerName), DtuServerName, AsOf, HoursBack, cancellationToken: ct);
        Assert.Equal(DarlingSqlLimitsReader.StatusOk, dtu.Status);
        Assert.Null(dtu.CpuCount);
        Assert.Equal("Standard", dtu.Edition?.Edition);
        var dtuResult = SqlLimitsEngine.Evaluate(dtu.ToRequest(1, true, null)!);
        Assert.Null(dtuResult.EditionRow);
        Assert.Contains(dtuResult.Assumptions, a => a.Key == "service_objective_not_vcore" && a.Sentence.Contains("S3", StringComparison.Ordinal));

        var mi = await DarlingSqlLimitsReader.ReadAsync(ds, IdOf(ManagedInstanceServerName), ManagedInstanceServerName, AsOf, HoursBack, cancellationToken: ct);
        Assert.Equal(DarlingSqlLimitsReader.StatusOk, mi.Status);
        Assert.Equal(new SqlServerEditionInfo(PerfCastPlatform.AzureSqlManagedInstance, null, null, 8, null), mi.Edition);
        var miResult = SqlLimitsEngine.Evaluate(mi.ToRequest(2, true, 96)!);
        Assert.Null(miResult.EditionRow);
        Assert.Contains(miResult.Assumptions, a => a.Key == "managed_instance_tier_not_recorded");
        Assert.DoesNotContain(miResult.Findings, f => f.Kind is SqlLimitKind.DatabaseSize or SqlLimitKind.EditionCores
            or SqlLimitKind.EditionSockets or SqlLimitKind.EditionMemory or SqlLimitKind.DatabasesPerInstance);

        var pg = await DarlingSqlLimitsReader.ReadAsync(ds, IdOf(PostgresServerName), PostgresServerName, AsOf, HoursBack, cancellationToken: ct);
        Assert.Equal(DarlingSqlLimitsReader.StatusNotCollected, pg.Status);
        Assert.StartsWith($"{PostgresServerName} runs {MonitoredEngineKind.DescribeEngineKind("postgres")}.", pg.Reason, StringComparison.Ordinal);
        Assert.Contains("permanent engine capability gap", pg.Reason, StringComparison.Ordinal);
        Assert.Null(pg.Edition);
        Assert.Null(pg.ToRequest(1.6, true, 30));

        var fresh = await DarlingSqlLimitsReader.ReadAsync(ds, IdOf(NoPropertiesServerName), NoPropertiesServerName, AsOf, HoursBack, cancellationToken: ct);
        Assert.Equal(DarlingSqlLimitsReader.StatusUnavailable, fresh.Status);
        Assert.Contains("server properties", fresh.Reason, StringComparison.Ordinal);
        Assert.Null(fresh.ToRequest(1.6, true, 30));
    });

    [Fact]
    public void EngineEditionsMapToThePlatformsMicrosoftDocuments()
    {
        Assert.Equal(PerfCastPlatform.SqlServer, DarlingSqlLimitsReader.PlatformOf(2));
        Assert.Equal(PerfCastPlatform.SqlServer, DarlingSqlLimitsReader.PlatformOf(3));
        Assert.Equal(PerfCastPlatform.SqlServer, DarlingSqlLimitsReader.PlatformOf(4));
        Assert.Equal(PerfCastPlatform.AzureSqlDatabase, DarlingSqlLimitsReader.PlatformOf(5));
        Assert.Equal(PerfCastPlatform.AzureSqlManagedInstance, DarlingSqlLimitsReader.PlatformOf(8));
        foreach (var other in new[] { 1, 6, 9, 11, 12 })
            Assert.Null(DarlingSqlLimitsReader.PlatformOf(other));
        Assert.StartsWith("https://learn.microsoft.com/", DarlingSqlLimitsReader.EngineEditionSourceUrl, StringComparison.Ordinal);
        Assert.Equal(new DateOnly(2026, 12, 6), DarlingSqlLimitsReader.EngineEditionCheckedOn);
    }

    [Fact]
    public void EditionTextAndVersionAreTakenAsTheReferenceMatchesThem()
    {
        Assert.Equal((int?)16, DarlingSqlLimitsReader.MajorVersionOf("16.0.4135.4"));
        Assert.Null(DarlingSqlLimitsReader.MajorVersionOf(null));
        Assert.Null(DarlingSqlLimitsReader.MajorVersionOf("unknown"));

        Assert.Equal("General Purpose", DarlingSqlLimitsReader.EditionTextFor(PerfCastPlatform.AzureSqlDatabase, "Azure SQL Database (General Purpose)"));
        Assert.Equal("Hyperscale", DarlingSqlLimitsReader.EditionTextFor(PerfCastPlatform.AzureSqlDatabase, "Azure SQL Database (Hyperscale)"));
        Assert.Null(DarlingSqlLimitsReader.EditionTextFor(PerfCastPlatform.AzureSqlDatabase, "Azure SQL Database"));
        Assert.Null(DarlingSqlLimitsReader.EditionTextFor(PerfCastPlatform.AzureSqlManagedInstance, "SQL Azure"));
        Assert.Equal("Developer Edition (64-bit)", DarlingSqlLimitsReader.EditionTextFor(PerfCastPlatform.SqlServer, " Developer Edition (64-bit) "));

        /* Each Azure SQL Database tier text and service objective finds its hardware row. */
        foreach (var (tier, objective, prefix) in new[]
        {
            ("General Purpose", "GP_Gen5_8", "GP_Gen5_8"),
            ("General Purpose", "GP_Gen5_32", "GP_Gen5_"),
            ("General Purpose", "GP_S_Gen5_2", "GP_S_Gen5_2"),
            ("General Purpose", "GP_S_Gen5_40", "GP_S_"),
            ("General Purpose", "GP_DC_4", "GP_DC_4"),
            ("General Purpose", "GP_DC_8", "GP_DC_"),
            ("Business Critical", "BC_Gen5_16", "BC_Gen5_16"),
            ("Business Critical", "BC_Gen5_80", "BC_Gen5_"),
            ("Business Critical", "BC_DC_8", "BC_DC_8"),
            ("Business Critical", "BC_DC_32", "BC_DC_"),
            ("Hyperscale", "HS_Gen5_8", "HS_Gen5_"),
            ("Hyperscale", "HS_S_Gen5_4", "HS_S_"),
            ("Hyperscale", "HS_PRMS_32", "HS_PRMS_"),
            ("Hyperscale", "HS_MOPRMS_16", "HS_MOPRMS_"),
            ("Hyperscale", "HS_DC_2", "HS_DC_"),
        })
            Assert.Equal(prefix, PlatformLimitReference.Find(PerfCastPlatform.AzureSqlDatabase, null, tier, 5, objective)?.ServiceObjectivePrefix);
    }

    [Fact]
    public void TheIdentityDateIsTheScanTimePlusTheDaysLeftAtTheScannedRate()
    {
        /* 100,000,000 values in 4 days is 25,000,000 a day, and 147,483,647 left below the int maximum is 5.899 days. */
        var fact = new IdentityColumnFact("Sales", "dbo", "Orders", "Id", "int", 10,
            2_000_000_000, 1, 1, null, new DateTime(2026, 11, 30, 10, 0, 0, DateTimeKind.Utc),
            1_900_000_000, new DateTime(2026, 11, 26, 10, 0, 0, DateTimeKind.Utc));

        var link = Assert.Single(DarlingSqlLimitsReader.LinkIdentity(new IdentityCapacityRead([fact], [])));

        var expected = new DateTime(2026, 12, 6, 7, 35, 3, 484, DateTimeKind.Utc);
        Assert.InRange(link.ProjectedExhaustionUtc!.Value, expected.AddSeconds(-1), expected.AddSeconds(1));
        Assert.False(link.AtLimit);
        Assert.Equal(new DateTime(2026, 11, 30, 10, 0, 0, DateTimeKind.Utc), link.CapturedAtUtc);
    }

    [Fact]
    public void AsOfIsReadAsUtcWhateverItsKind()
    {
        var utc = new DateTime(2026, 11, 30, 12, 0, 0, DateTimeKind.Utc);
        Assert.Equal(new DateTime(2026, 11, 30, 12, 0, 0, DateTimeKind.Unspecified), DarlingSqlLimitsReader.StoreInstant(utc));
        Assert.Equal(DateTimeKind.Unspecified, DarlingSqlLimitsReader.StoreInstant(utc).Kind);
        Assert.Equal(new DateTime(2026, 11, 30, 12, 0, 0), DarlingSqlLimitsReader.StoreInstant(new DateTime(2026, 11, 30, 12, 0, 0, DateTimeKind.Unspecified)));

        /* A local time is the same instant as its UTC time, whatever zone the test box runs in. */
        var local = utc.ToLocalTime();
        Assert.Equal(DateTimeKind.Local, local.Kind);
        Assert.Equal(new DateTime(2026, 11, 30, 12, 0, 0, DateTimeKind.Unspecified), DarlingSqlLimitsReader.StoreInstant(local));
    }
}
