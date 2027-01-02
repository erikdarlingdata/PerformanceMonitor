/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Collectors;
using Xunit;
using static Darling.Tests.PgCollectorRows;

namespace Darling.Tests;

/// <summary>Which columns of <c>pg_stat_statements</c> the collector reads for each version of the extension (#6206).</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class PgStatementStatsCollectorRowsLiveTests
{
    private const string OldTimes = "11 12 13 14, wal   ";
    private const string NewTimes = "21 22 23 24, wal 31 32 33";

    /* The stand-in holds both sets of time columns with different values, so a read of the wrong one shows. */
    [Theory]
    [InlineData(12, null, OldTimes, true)]
    [InlineData(16, "1.7", OldTimes, true)]
    [InlineData(13, null, NewTimes, true)]
    [InlineData(17, "1.8", NewTimes, true)]
    [InlineData(14, null, NewTimes, false)]
    [InlineData(12, "1.9", NewTimes, false)]
    public async Task TheRead_TakesTheColumnsOfTheExtensionVersion_AndOfTheMajorOnlyWhenThatIsUnknown(
        int major, string? extensionVersion, string figures, bool nestedReadsAsTopLevel)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = await OpenAsync(scratch, ct);
        await ExecuteAsync(connection, """
            CREATE SCHEMA pm_pgss;
            CREATE TABLE pm_pgss.entries (
                queryid bigint, dbid oid, userid oid, toplevel boolean, calls bigint, rows bigint,
                total_time double precision, min_time double precision, max_time double precision, mean_time double precision,
                total_exec_time double precision, min_exec_time double precision, max_exec_time double precision, mean_exec_time double precision,
                stddev_exec_time double precision, wal_records bigint, wal_fpi bigint, wal_bytes numeric,
                shared_blks_hit bigint DEFAULT 0, shared_blks_read bigint DEFAULT 0, shared_blks_dirtied bigint DEFAULT 0, shared_blks_written bigint DEFAULT 0,
                temp_blks_read bigint DEFAULT 0, temp_blks_written bigint DEFAULT 0,
                blk_read_time double precision DEFAULT 0, blk_write_time double precision DEFAULT 0);
            INSERT INTO pm_pgss.entries VALUES
                (101, 1, 10, true, 5, 5, 11, 12, 13, 14, 21, 22, 23, 24, 1, 31, 32, 33),
                (102, 1, 10, false, 5, 5, 11, 12, 13, 14, 21, 22, 23, 24, 1, 31, 32, 33);
            CREATE FUNCTION pm_pgss.pg_stat_statements(showtext boolean) RETURNS SETOF pm_pgss.entries
                LANGUAGE sql AS 'SELECT * FROM pm_pgss.entries';
            """, ct);

        var context = new CollectorContext
        {
            ServerId = 1,
            ServerName = "live-store-as-target",
            CollectionTime = LiveClock.Now(),
            Deltas = new CollectorDeltaCalculator(),
            Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = major, PostgresVersionNum = major * 10000 },
            PgExtensionSchemas = new Dictionary<string, string> { ["pg_stat_statements"] = "pm_pgss" },
            PgExtensionVersions = extensionVersion is null ? null : new Dictionary<string, string> { ["pg_stat_statements"] = extensionVersion },
        };
        await using var command = LiveTailQuery.Command(PgStatementStatsCollector.Instance.BuildQuery(context), connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = await PgStatementStatsCollector.Instance.ReadAsync(reader, context, ct);

        Assert.Equal(
            [$"101 top {figures}", $"102 {(nestedReadsAsTopLevel ? "top" : "nested")} {figures}"],
            rows.OrderBy(r => r.QueryId).Select(r =>
                $"{r.QueryId} {(r.TopLevel ? "top" : "nested")} {r.TotalExecTimeMs} {r.MinExecTimeMs} {r.MaxExecTimeMs} {r.MeanExecTimeMs}, wal {r.WalRecords} {r.WalFpi} {r.WalBytes}"));
    }
}
