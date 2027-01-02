/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Collectors;
using Xunit;
using static Darling.Tests.PgCollectorRows;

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

        var rows = await CollectAsync(PgColumnStatsCollector.Instance, connection, connection.PostgreSqlVersion.Major, ct);

        Assert.Equal(["at_floor.id"], rows.Where(r => r.SchemaName == "public").Select(r => $"{r.TableName}.{r.ColumnName}"));
    }
}
