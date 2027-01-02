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
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using Xunit;
using static Darling.Tests.PgCollectorRows;

namespace Darling.Tests;

/// <summary>The rows the kernel statistics collector returns (#14673). A function with the name and columns of pg_stat_kcache() gives it exact source rows.</summary>
/* #1776 own-store: every test makes its own database through ScratchPostgres and drops it. */
[Collection("live-postgres")]
public sealed class PgKernelStatsCollectorRowsLiveTests
{
    private const string SourceSql = """
        CREATE TABLE public.kcache_rows (
            queryid bigint, top boolean, userid oid, dbid oid,
            plan_user_time double precision, plan_system_time double precision,
            exec_user_time double precision, exec_system_time double precision,
            exec_reads bigint, exec_writes bigint, exec_minflts bigint, exec_majflts bigint,
            stats_since timestamptz);
        CREATE FUNCTION public.pg_stat_kcache() RETURNS SETOF public.kcache_rows LANGUAGE sql AS 'SELECT * FROM public.kcache_rows';
        INSERT INTO public.kcache_rows
        SELECT v.queryid, v.top, v.userid, d.oid, 0, 0, v.cpu_user, v.cpu_system, v.bytes, v.bytes, 0, 0, '2026-08-25 12:00:00+00'
        FROM (VALUES
            (1, true,  10, 1.0, 0.0, 9000000),
            (2, true,  10, 2.0, 0.0, 10),
            (2, true,  11, 2.0, 0.0, 10),
            (3, true,  10, 0.5, 5.0, 0),
            (1, false, 10, 100.0, 100.0, 7),
            (4, false, 10, 100.0, 100.0, 7)) AS v (queryid, top, userid, cpu_user, cpu_system, bytes)
        CROSS JOIN pg_catalog.pg_database AS d
        WHERE d.datname = pg_catalog.current_database()
        """;

    /// <summary>Nested statements are inside their caller's figures, so they are left out. The most CPU, user and system together, comes first.</summary>
    [Fact]
    public async Task OnlyTopLevelStatementsCount_AndTheMostCpuComesFirst()
    {
        var live = RequireLivePostgres();
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(live, ct, plainPostgres: true);
        await using var connection = await OpenAsync(scratch, ct);
        await ExecuteAsync(connection, SourceSql, ct);
        var context = new CollectorContext
        {
            ServerId = 1,
            ServerName = "live-store-as-target",
            CollectionTime = DateTime.UtcNow,
            Deltas = new CollectorDeltaCalculator(),
            Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = connection.PostgreSqlVersion.Major },
            PgExtensionSchemas = new Dictionary<string, string> { ["pg_stat_kcache"] = "public" },
        };

        await using var command = new NpgsqlCommand(PgKernelStatsCollector.Instance.BuildQuery(context).Text, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = await PgKernelStatsCollector.Instance.ReadAsync(reader, context, ct);

        Assert.Equal(
            new[] { (3L, 500.0, 5000.0, 0L), (2L, 4000.0, 0.0, 20L), (1L, 1000.0, 0.0, 9000000L) },
            rows.Select(r => (r.QueryId, r.ExecUserTimeMs, r.ExecSystemTimeMs, r.ExecReadBytes)));
    }
}
