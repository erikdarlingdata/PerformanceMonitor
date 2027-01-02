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
using PerformanceMonitor.Collectors;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The rows the I/O statistics collector returns (#14673). A table of the same name ahead of pg_catalog on the search path
/// stands in for pg_stat_io. It has the columns of every version, so each version's statement runs on any server.
/// </summary>
[Collection("live-postgres")]
public sealed class PgIoStatsRowsLiveTests
{
    [Fact]
    public async Task EveryRow_IsReturned_UnknownNamesIncluded_WithMissingCountersNull_AndTheResetInUtc()
    {
        var live = RequireLivePostgres();
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(live, ct, plainPostgres: true);
        await using var connection = await OpenAsync(scratch, ct);
        await ExecuteAsync(connection, """
            CREATE SCHEMA stand_in;
            CREATE TABLE stand_in.pg_stat_io
            (
                backend_type text, object text, context text, reads bigint, read_time float8, writes bigint, write_time float8,
                writebacks bigint, writeback_time float8, extends bigint, extend_time float8, op_bytes bigint, hits bigint,
                evictions bigint, reuses bigint, fsyncs bigint, fsync_time float8, stats_reset timestamptz,
                read_bytes numeric, write_bytes numeric, extend_bytes numeric
            );
            INSERT INTO stand_in.pg_stat_io (backend_type, object, context) VALUES ('a new process', 'a new object', 'a new context');
            INSERT INTO stand_in.pg_stat_io
            VALUES ('client backend', 'relation', 'normal', 1, 2, 3, 4, 5, 6, 7, 8, 8192, 10, 11, 12, 13, 14, '2026-03-04 01:00:00+00', 15, 16, 17);
            SET search_path = stand_in, pg_catalog;
            SET TimeZone = 'Asia/Tokyo';
            """, ct);

        var unknown = new PgIoStatsCollector.Row("a new process", "a new object", "a new context",
            null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null);
        var from18 = new PgIoStatsCollector.Row("client backend", "relation", "normal",
            1, 2, 3, 4, 5, 6, 7, 8, null, 10, 11, 12, 13, 14, new DateTime(2026, 3, 4, 1, 0, 0), 15, 16, 17);
        var below18 = from18 with { OpBytes = 8192, ReadBytes = null, WriteBytes = null, ExtendBytes = null };

        foreach (var (major, known) in new[] { (16, below18), (17, below18), (18, from18) })
        {
            var rows = await CollectAsync(connection, major, ct);
            Assert.Equal(new[] { unknown, known }, rows);

            /* The store's column takes no value of kind Utc. */
            Assert.Equal(DateTimeKind.Unspecified, rows[1].StatsReset!.Value.Kind);
        }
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

    private static async Task<List<PgIoStatsCollector.Row>> CollectAsync(NpgsqlConnection connection, int major, CancellationToken ct)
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
        };
        await using var command = new NpgsqlCommand(PgIoStatsCollector.Instance.BuildQuery(context).Text, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await PgIoStatsCollector.Instance.ReadAsync(reader, context, ct);
    }

    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a Postgres connection string to run this test.");
        return connectionString!;
    }
}
