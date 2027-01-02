/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The relations the buffer collector names (#14673). A table stands in for the pg_buffercache view, so the owner of each
/// buffer is exact. The filenodes are the server's own.
/// </summary>
[Collection("live-postgres")]
public sealed class PgBufferUsageRowsLiveTests
{
    [Fact]
    public async Task ABuffer_IsNamedByItsFilenode_OnlyInTheConnectedDatabase_AndIsCountedEitherWay()
    {
        var live = RequireLivePostgres();
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(live, ct, plainPostgres: true);
        await using var connection = await OpenAsync(scratch, ct);

        /* VACUUM FULL gives the table a filenode that is not its oid. pg_class is mapped: its relfilenode is 0.
           The buffers of template1 carry the filenode of the rewritten table. */
        await ExecuteAsync(connection, "CREATE TABLE public.rewritten (id int); CREATE TABLE public.below_floor (id int)", ct);
        await ExecuteAsync(connection, "VACUUM FULL public.rewritten", ct);
        await ExecuteAsync(connection, """
            CREATE TABLE public.pg_buffercache (reldatabase oid, relfilenode oid, isdirty boolean, usagecount smallint);
            INSERT INTO public.pg_buffercache
            SELECT d.oid, pg_relation_filenode('public.rewritten'), g <= 3, 2 FROM pg_database AS d, generate_series(1, 10) AS g WHERE d.datname = current_database()
            UNION ALL
            SELECT d.oid, pg_relation_filenode('pg_class'), false, NULL FROM pg_database AS d, generate_series(1, 12) AS g WHERE d.datname = current_database()
            UNION ALL
            SELECT d.oid, pg_relation_filenode('public.below_floor'), false, 1 FROM pg_database AS d, generate_series(1, 7) AS g WHERE d.datname = current_database()
            UNION ALL
            SELECT d.oid, pg_relation_filenode('public.rewritten'), false, 1 FROM pg_database AS d, generate_series(1, 9) AS g WHERE d.datname = 'template1'
            UNION ALL
            SELECT 0, 1, false, 5 FROM generate_series(1, 8) AS g
            UNION ALL
            SELECT NULL, NULL, false, NULL FROM generate_series(1, 20) AS g;
            """, ct);

        var rows = await CollectAsync(connection, connection.PostgreSqlVersion.Major, ct);

        Assert.Equal(
            [
                new(connection.Database, "pg_class", "r", 12, 0, null, 66, 46),
                new(connection.Database, "rewritten", "r", 10, 3, 2, 66, 46),
                new("template1", null, null, 9, 0, 1, 66, 46),
                new(null, null, null, 8, 0, 5, 66, 46),
            ],
            rows);
    }

    private static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        return connection;
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<List<PgBufferUsageCollector.Row>> CollectAsync(NpgsqlConnection connection, int major, CancellationToken ct)
    {
        var context = new CollectorContext
        {
            ServerId = 1,
            ServerName = "live-store-as-target",
            CollectionTime = DateTime.UtcNow,
            Deltas = new CollectorDeltaCalculator(),
            Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = major },
            ExcludedDatabases = Array.Empty<string>(),
            CurrentDatabaseName = connection.Database,
            PgExtensionSchemas = new Dictionary<string, string>(StringComparer.Ordinal) { ["pg_buffercache"] = "public" },
        };
        await using var command = new NpgsqlCommand(PgBufferUsageCollector.Instance.BuildQuery(context).Text, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await PgBufferUsageCollector.Instance.ReadAsync(reader, context, ct);
    }

    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a Postgres connection string to run this test.");
        return connectionString!;
    }
}
