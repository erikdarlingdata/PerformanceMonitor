/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>Which stored tables the autovacuum read returns, in which order, and with which first count.</summary>
/* #1776 own-store: the test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class PgAutovacuumRowsLiveTests
{
    private const int ServerId = 14673;
    private const int OtherServerId = 14674;

    [Fact]
    public async Task TheRead_ReturnsEachTableOfOneServerOnce_WithItsFirstAndLastCountInTheWindow()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live autovacuum read.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var start = new DateTime(2026, 7, 18, 12, 0, 0, DateTimeKind.Utc);
        var end = start.AddHours(1);

        Task Add(int minute, string database, string schema, string table, long dead, long threshold = 10,
            long? inserts = 0, long insertThreshold = -1, int server = ServerId) =>
            StoreRowSeed.InsertAsync(connection, "pg_autovacuum_stats", server, "pm14673-" + server, start.AddMinutes(minute), ct,
                ("database_name", database), ("schema_name", schema), ("table_name", table), ("dead_tuples", dead),
                ("vacuum_threshold", threshold), ("inserts_since_vacuum", inserts), ("insert_vacuum_threshold", insertThreshold),
                ("autovacuum_disabled", false));

        await Add(-1, "db1", "public", "t", 1);
        await Add(0, "db1", "public", "t", 5);
        await Add(30, "db1", "public", "t", 50);
        await Add(60, "db1", "public", "t", 100);
        await Add(61, "db1", "public", "t", 999);

        /* The same names in another database, another schema and another table. */
        await Add(30, "db2", "public", "t", 80);
        await Add(30, "db1", "other", "t", 70);
        await Add(30, "db1", "public", "u", 60);
        await Add(20, "db1", "public", "u", 996, server: OtherServerId);
        await Add(40, "db1", "public", "u", 997, server: OtherServerId);

        /* No threshold to divide by: one ranks at zero, and one has no ratio at all. */
        await Add(30, "db1", "public", "zero", 500, threshold: 0);
        await Add(30, "db1", "public", "unknown", 600, threshold: 0, inserts: null, insertThreshold: 10);

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        async Task<string[]> Read(int limit) =>
            (await DarlingPgAutovacuumReader.GetPgAutovacuumAsync(postgres, ServerId, start, end, limit, cancellationToken: ct))
            .Select(r => $"{r.DatabaseName}.{r.SchemaName}.{r.TableName} {r.FirstDeadTuples}@{(r.FirstSeenAt - start).TotalMinutes} {r.DeadTuples}@{(r.MeasuredAt - start).TotalMinutes}")
            .ToArray();

        string[] expected =
        [
            "db1.public.t 5@0 100@60",
            "db2.public.t 80@30 80@30",
            "db1.other.t 70@30 70@30",
            "db1.public.u 60@30 60@30",
            "db1.public.zero 500@30 500@30",
            "db1.public.unknown 600@30 600@30",
        ];
        Assert.Equal(expected, await Read(50));
        Assert.Equal(expected.Take(2), await Read(2));
    }
}
