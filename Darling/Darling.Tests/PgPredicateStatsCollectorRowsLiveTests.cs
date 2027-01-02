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

/// <summary>The rows the predicate stats collector returns (#14673), from a stand-in pg_qualstats() function.</summary>
/* #1776 own-store: the test makes its own database through ScratchPostgres. */
[Collection("live-postgres")]
public sealed class PgPredicateStatsCollectorRowsLiveTests
{
    [Fact]
    public async Task ThePredicatesThatFilterTheMostRows_ComeFirstAndSurviveTheCap()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = await OpenAsync(scratch, ct);

        /* Queries 1 to 501 filter more rows the higher their id and are sampled less. 901 and 902 filter the same, and 902
           evaluated more. 901 has two entries, so its rank comes from their sum. 999 belongs to another database. */
        await ExecuteAsync(connection, """
            CREATE SCHEMA stand_in;
            CREATE TABLE public.filtered (id integer);
            CREATE FUNCTION stand_in.pg_qualstats() RETURNS TABLE (dbid oid, lrelid oid, lattnum smallint, opno oid, queryid bigint,
                occurences bigint, execution_count bigint, nbfiltered bigint, max_err_estimate_ratio double precision)
            LANGUAGE sql AS $$
                SELECT CASE WHEN q.id = 999 THEN 0::oid ELSE d.oid END, 'public.filtered'::regclass::oid, 1::smallint, 96::oid, q.id,
                    q.samples, q.evaluated, q.filtered, 1::double precision
                FROM pg_catalog.pg_database AS d
                CROSS JOIN (
                    SELECT g::bigint, 10000 - g::bigint, 5000::bigint, g::bigint FROM generate_series(1, 501) AS g
                    UNION ALL
                    VALUES (901::bigint, 1::bigint, 1000::bigint, 400::bigint), (901, 1, 1000, 400), (902, 1, 3000, 800), (999, 1, 9000, 9000)
                ) AS q (id, samples, evaluated, filtered)
                WHERE d.datname = current_database() $$;
            """, ct);

        var context = new CollectorContext
        {
            ServerId = 1,
            ServerName = "live-store-as-target",
            CollectionTime = DateTime.UtcNow,
            Deltas = new CollectorDeltaCalculator(),
            Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = connection.PostgreSqlVersion.Major },
            ExcludedDatabases = Array.Empty<string>(),
            CurrentDatabaseName = connection.Database,
            PgExtensionSchemas = new Dictionary<string, string> { ["pg_qualstats"] = "stand_in" },
        };
        await using var command = new NpgsqlCommand(PgPredicateStatsCollector.Instance.BuildQuery(context).Text, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = await PgPredicateStatsCollector.Instance.ReadAsync(reader, context, ct);

        Assert.Equal(new long[] { 902, 901 }.Concat(Enumerable.Range(4, 498).Reverse().Select(i => (long)i)), rows.Select(r => r.QueryId));
        Assert.Equal((800L, 2000L, 2L), (rows[1].RowsFiltered, rows[1].RowsEvaluated, rows[1].SampleCount));
    }
}
