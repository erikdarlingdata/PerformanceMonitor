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

/// <summary>The rows the column statistics collector returns (#14673), from a throwaway database.</summary>
[Collection("live-postgres")]
public sealed class PgColumnStatsRowsLiveTests
{
    [Fact]
    public async Task ATable_IsReturned_FromTheSizeFloorUp()
    {
        var live = RequireLivePostgres();
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(live, ct, plainPostgres: true);
        await using var connection = await OpenAsync(scratch, ct);
        foreach (var (table, pages) in new[]
        {
            ("below_floor", PgColumnStatsCollector.MinimumRelPages - 1),
            ("at_floor", PgColumnStatsCollector.MinimumRelPages),
        })
        {
            await ExecuteAsync(connection, $"""
                CREATE TABLE public.{table} WITH (autovacuum_enabled = false) AS SELECT g AS id FROM generate_series(1, 10) AS g;
                ANALYZE public.{table};
                UPDATE pg_class SET relpages = {pages} WHERE oid = 'public.{table}'::regclass;
                """, ct);
        }

        var rows = await CollectAsync(connection, connection.PostgreSqlVersion.Major, ct);

        Assert.Equal(["at_floor.id"], rows.Where(r => r.SchemaName == "public").Select(r => $"{r.TableName}.{r.ColumnName}"));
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

    private static async Task<List<PgColumnStatsCollector.Row>> CollectAsync(NpgsqlConnection connection, int major, CancellationToken ct)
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
        await using var command = new NpgsqlCommand(PgColumnStatsCollector.Instance.BuildQuery(context).Text, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await PgColumnStatsCollector.Instance.ReadAsync(reader, context, ct);
    }

    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a Postgres connection string to run this test.");
        return connectionString!;
    }
}
